"""SignalPulseService: the orchestration layer behind the FastAPI control plane."""

import hashlib
import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping

from pydantic import ValidationError

from signalpulse import __service_name__, __version__
from signalpulse.battlecard import build_battlecard
from signalpulse.cadence_sync import CadenceSync
from signalpulse.context_intel import ContextIntelWorker
from signalpulse.events import APPROVED_SEND, EventBus, OutboundDispatcher
from signalpulse.m2_store import M2Store
from signalpulse.models import (
    BookingInfo,
    DealAction,
    DealDraftPackage,
    DealState,
    DealStatus,
    InboundReplyEvent,
    SystemConfig,
    new_id,
)
from signalpulse.objection_council import HallucinationGuard, ObjectionAndAngleCouncil, word_count
from signalpulse.relay_bridge import RelayBridge, RelayBridgeWorker
from signalpulse.signing import verify_hex, verify_signature
from signalpulse.storage import (
    EVENT_COUNCIL_RUNNING,
    EVENT_FAILED,
    EVENT_INTEL_READY,
    EVENT_INTEL_RUNNING,
    EVENT_RECEIVED,
    InvalidTransition,
    Storage,
)
from signalpulse.telegram_copilot import TelegramConfig, TelegramCoPilotBot
from signalpulse.workers import CadenceWatchdogWorker, DealCouncilWorker, WorkerSupervisor

DEFAULT_SECRET = "signalpulse-dev-secret"


class ServiceError(Exception):
    """A request-level failure carrying the HTTP status the API should return."""

    def __init__(self, status_code: int, detail: Any):
        super().__init__(str(detail))
        self.status_code = status_code
        self.detail = detail


def _truthy(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes", "on"}


@dataclass
class Settings:
    db_path: str = "signalpulse_ledger.db"
    webhook_secret: str = DEFAULT_SECRET
    inbound_secret: str = ""
    calendar_secret: str = ""
    deliver_webhooks: bool = False
    live_enrich: bool = False
    redis_url: str = ""

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None, **overrides: Any) -> "Settings":
        env = os.environ if env is None else env
        values: dict[str, Any] = {
            "db_path": env.get("SIGNALPULSE_DB", "signalpulse_ledger.db"),
            "webhook_secret": env.get("SIGNALPULSE_WEBHOOK_SECRET", DEFAULT_SECRET),
            "inbound_secret": env.get("SIGNALPULSE_INBOUND_SECRET", ""),
            "calendar_secret": env.get("SIGNALPULSE_CALENDAR_SECRET", ""),
            "deliver_webhooks": _truthy(env.get("SIGNALPULSE_DELIVER_WEBHOOKS")),
            "live_enrich": _truthy(env.get("SIGNALPULSE_LIVE_ENRICH")),
            "redis_url": env.get("REDIS_URL", ""),
        }
        values.update({k: v for k, v in overrides.items() if v is not None})
        return cls(**values)


def delete_db_files(db_path: str) -> None:
    for suffix in ("", "-wal", "-shm"):
        try:
            Path(db_path + suffix).unlink()
        except FileNotFoundError:
            pass


def normalize_booking(payload: dict[str, Any]) -> BookingInfo | None:
    """Normalize Cal.com (BOOKING_CREATED) and Calendly (invitee.created) webhooks.

    Returns None for recognised-but-unsupported triggers (e.g. cancellations).
    """
    trigger = str(payload.get("triggerEvent") or payload.get("event") or "").strip()
    if trigger and trigger not in {"BOOKING_CREATED", "invitee.created"}:
        return None
    data = payload.get("payload") if isinstance(payload.get("payload"), dict) else payload
    email = name = start = end = uid = title = ""
    source = "cal.com"
    if trigger == "invitee.created" or "scheduled_event" in data:
        source = "calendly"
        sched = data.get("scheduled_event") or {}
        email, name = str(data.get("email", "")), str(data.get("name", ""))
        start, end = str(sched.get("start_time", "")), str(sched.get("end_time", ""))
        title = str(sched.get("name", ""))
        uid = str(data.get("uri") or sched.get("uri") or "")
    else:
        attendees = data.get("attendees") or []
        first = attendees[0] if attendees and isinstance(attendees[0], dict) else {}
        email, name = str(first.get("email", "")), str(first.get("name", ""))
        start, end = str(data.get("startTime", "")), str(data.get("endTime", ""))
        title = str(data.get("title", ""))
        uid = str(data.get("uid") or data.get("bookingId") or "")
    if not email or "@" not in email:
        raise ServiceError(422, "booking payload has no attendee email")
    if not uid:
        uid = "synthetic:" + hashlib.sha256(f"{email}|{start}".encode()).hexdigest()[:24]
    return BookingInfo(email=email, name=name, start_time=start or None, end_time=end or None,
                       uid=uid, title=title, source=source)


class SignalPulseService:
    def __init__(
        self,
        settings: Settings | None = None,
        council: ObjectionAndAngleCouncil | None = None,
        bus: EventBus | None = None,
        http_post: Callable[[str, dict[str, str], bytes, float], int] | None = None,
        fetcher: Callable[[str], str | None] | None = None,
        worker_interval: float = 0.5,
        base_backoff: float = 1.0,
        telegram_config: TelegramConfig | None = None,
        telegram_client: Any | None = None,
        redis_client: Any | None = None,
        bridge_kwargs: dict[str, Any] | None = None,
    ):
        self.settings = settings or Settings.from_env()
        self.storage = Storage(self.settings.db_path)
        self.bus = bus or EventBus(self.settings.redis_url or None)
        self.council = council or ObjectionAndAngleCouncil()
        self.dispatcher = OutboundDispatcher(
            self.storage, self.bus, self.settings.webhook_secret, self.settings.deliver_webhooks, http_post
        )
        self.cadence = CadenceSync(self.storage, self.bus, self.dispatcher)
        kw = {"interval": worker_interval, "base_backoff": base_backoff}
        self.intel = ContextIntelWorker(self.storage, self.bus, self.settings.live_enrich, fetcher, **kw)
        self.council_worker = DealCouncilWorker(self.storage, self.bus, self.council, self.cadence, **kw)
        self.watchdog = CadenceWatchdogWorker(self.storage, self.bus, self.cadence, self.dispatcher, **kw)
        # ---- Milestone 2: RelayGuard bridge + Telegram co-pilot (both additive) ----
        self.m2 = M2Store(self.storage)
        self.bridge = RelayBridge(
            self, redis_client=redis_client, redis_url=self.settings.redis_url, **(bridge_kwargs or {})
        )
        self.bridge_worker = RelayBridgeWorker(self.bridge, self.storage, self.bus, **kw)
        self.telegram = TelegramCoPilotBot(
            self, telegram_config or TelegramConfig.from_env(), client=telegram_client, **kw
        )
        workers = [self.intel, self.council_worker, self.watchdog, self.bridge_worker]
        if self.telegram.enabled:  # skipped cleanly (no thread, no network) without token + admin id
            workers.append(self.telegram)
        self.supervisor = WorkerSupervisor(workers, self.storage, self.bus)
        self.workers_started = False

    @classmethod
    def create(cls, db_path: str | None = None, fresh: bool = False, **kwargs: Any) -> "SignalPulseService":
        settings = kwargs.pop("settings", None) or Settings.from_env(db_path=db_path)
        if fresh:
            delete_db_files(settings.db_path)
        return cls(settings=settings, **kwargs)

    # ------------------------------------------------------------------ lifecycle
    def start_workers(self) -> None:
        self.supervisor.start()
        self.workers_started = True
        self.bus.publish("system.started", {"mode": self.council.mode})

    def stop_workers(self) -> None:
        if self.workers_started:
            self.supervisor.stop()
            self.workers_started = False

    def close(self) -> None:
        self.stop_workers()
        self.storage.close()

    # ------------------------------------------------------------------ security
    def verify_inbound_signature(self, raw: bytes, headers: Mapping[str, str]) -> None:
        secret = self.settings.inbound_secret
        if not secret:
            return
        sig = headers.get("x-relayguard-signature") or headers.get("x-signalpulse-signature")
        if not verify_signature(secret, raw, sig):
            raise ServiceError(401, "invalid or missing webhook signature")

    def verify_calendar_signature(self, raw: bytes, headers: Mapping[str, str]) -> None:
        secret = self.settings.calendar_secret
        if not secret:
            return
        cal = headers.get("x-cal-signature-256")
        calendly = headers.get("calendly-webhook-signature")
        if cal and verify_hex(secret, raw, cal):
            return
        if calendly and verify_signature(secret, raw, calendly):
            return
        raise ServiceError(401, "invalid or missing calendar webhook signature")

    # ------------------------------------------------------------------ config
    def get_config(self) -> SystemConfig:
        return self.storage.get_config()

    def update_config(self, patch: dict[str, Any]) -> SystemConfig:
        current = self.storage.get_config()
        unknown = set(patch) - set(current.model_dump())
        if unknown:
            raise ServiceError(422, f"unknown config keys: {sorted(unknown)}")
        merged = {**current.model_dump(mode="json"), **patch}
        try:
            new = SystemConfig(**merged)
        except ValidationError as exc:
            raise ServiceError(422, json.loads(exc.json()) if hasattr(exc, "json") else str(exc)) from exc
        self.storage.save_config(new)
        self.bus.publish("config.updated", {"keys": sorted(patch), "global_pause": new.global_pause})
        return new

    # ------------------------------------------------------------------ reply pipeline
    def handle_reply_triaged(self, event: InboundReplyEvent) -> dict[str, Any]:
        """Ingest (idempotent) + instant kill-switch + intel + council. Returns an API-ready outcome."""
        result, kill_ms = self.cadence.on_reply(event)
        base = {
            "event_id": result.event_id,
            "lead_id": event.lead_id,
            "cadence_state": result.cadence_state,
            "kill_switch_ms": round(kill_ms, 3),
        }
        if result.duplicate:
            pkg = self.storage.get_deal_by_event(result.event_id)
            return {**base, "status": "duplicate", "duplicate": True, "referrals": [],
                    "deal": pkg.model_dump(mode="json") if pkg else None}
        referrals = self.cadence.queue_referrals(event)
        ref_out = [r["payload"] for r in referrals]
        if self.storage.get_config().global_pause:
            return {**base, "status": "queued_global_pause", "duplicate": False, "referrals": ref_out, "deal": None}
        pkg = self.process_event(event.event_id)
        return {**base, "status": "processed" if pkg else "processing", "duplicate": False,
                "referrals": ref_out, "deal": pkg.model_dump(mode="json") if pkg else None}

    def process_event(self, event_id: str, wait_s: float = 5.0) -> DealDraftPackage | None:
        """Run intel + council inline; if a background worker already claimed the event, wait for its package."""
        if self.storage.claim_event(event_id, EVENT_RECEIVED, EVENT_INTEL_RUNNING):
            self.intel.process_event(event_id)
        if self.storage.claim_event(event_id, EVENT_INTEL_READY, EVENT_COUNCIL_RUNNING):
            self.council_worker.process_event(event_id)
        deadline = time.monotonic() + wait_s
        while True:
            pkg = self.storage.get_deal_by_event(event_id)
            if pkg is not None:
                return pkg
            row = self.storage.get_event(event_id)
            if row is None or row["status"] == EVENT_FAILED or time.monotonic() >= deadline:
                return None
            time.sleep(0.05)

    # ------------------------------------------------------------------ deal actions
    def apply_action(
        self, deal_id: str, action: DealAction | str, body: str | None = None, override_guard: bool = False
    ) -> dict[str, Any]:
        try:
            action = DealAction(action)
        except ValueError as exc:
            raise ServiceError(422, f"unknown action {action}") from exc
        pkg = self.storage.get_deal(deal_id)
        if pkg is None:
            raise ServiceError(404, f"deal {deal_id} not found")
        if pkg.status != DealStatus.PENDING_APPROVAL:
            raise ServiceError(409, f"deal already {pkg.status.value}")
        config = self.storage.get_config()
        event = self.storage.get_event_model(pkg.event_id)
        if event is None:
            raise ServiceError(404, "source event missing")

        if action == DealAction.mute:
            pkg.status, pkg.last_action = DealStatus.MUTED, "mute"
            if not self.storage.transition_deal_status(deal_id, DealStatus.PENDING_APPROVAL.value, pkg):
                raise ServiceError(409, "deal was actioned concurrently")
            try:
                self.cadence.mute(pkg.lead_id, "operator_mute")
            except InvalidTransition:
                pass
            self.bus.publish("deal.actioned", {"deal_id": deal_id, "action": "mute", "status": pkg.status.value})
            return {"deal": pkg.model_dump(mode="json"), "emitted": None}

        if config.global_pause:
            raise ServiceError(423, "global pause is active; outbound sends are blocked")

        guard = HallucinationGuard(config)
        if action in (DealAction.approve_a, DealAction.approve_b):
            if not pkg.hallucination_check_passed:
                raise ServiceError(409, "draft failed the hallucination guard; use custom_edit")
            use_a = action == DealAction.approve_a
            text = pkg.draft_a_direct if use_a else pkg.draft_b_consultative
            status = DealStatus.APPROVED_A if use_a else DealStatus.APPROVED_B
        elif action == DealAction.custom_edit:
            text = (body or "").strip()
            if not text:
                raise ServiceError(422, "custom_edit requires a non-empty body")
            violations = guard.verify(text, event, pkg.dossier, tuple(pkg.referred_emails))
            if violations and not override_guard:
                raise ServiceError(422, {"message": "edit rejected by hallucination guard", "violations": violations})
            status = DealStatus.CUSTOM_EDITED
        else:  # inject_booking
            text = self._with_booking(pkg, event, config, guard)
            status = DealStatus.CUSTOM_EDITED

        pkg.approved_body, pkg.status, pkg.last_action = text, status, action.value
        if not self.storage.transition_deal_status(deal_id, DealStatus.PENDING_APPROVAL.value, pkg):
            raise ServiceError(409, "deal was actioned concurrently")

        subject = event.subject.strip() or "your reply"
        if not subject.lower().startswith("re:"):
            subject = f"Re: {subject}"
        payload = {
            "event_type": APPROVED_SEND,
            "deal_id": deal_id,
            "source_event_id": event.event_id,
            "lead_id": event.lead_id,
            "lead_email": event.lead_email,
            "inbox_id": event.inbox_id,
            "in_reply_to_message_id": event.message_id,
            "subject": subject,
            "body": text,
            "deal_state": pkg.deal_state.value,
            "action": action.value,
            "provider_used": pkg.provider_used,
        }
        emitted = self.dispatcher.emit(APPROVED_SEND, payload, f"approved_send:{deal_id}")
        if self.dispatcher.deliver_enabled:
            emitted["delivery_status"] = self.dispatcher.deliver(emitted["outbox_id"], config.relayguard_webhook_url)
        self.bus.publish("deal.actioned", {"deal_id": deal_id, "action": action.value, "status": status.value})
        return {"deal": pkg.model_dump(mode="json"), "emitted": emitted}

    def regenerate_deal(self, deal_id: str) -> DealDraftPackage:
        """Re-run the council for a still-pending deal and replace both drafts (Telegram \U0001F504 Regenerate)."""
        pkg = self.storage.get_deal(deal_id)
        if pkg is None:
            raise ServiceError(404, f"deal {deal_id} not found")
        if pkg.status != DealStatus.PENDING_APPROVAL:
            raise ServiceError(409, f"deal already {pkg.status.value}")
        if pkg.deal_state == DealState.UNSUBSCRIBE:
            raise ServiceError(409, "cannot regenerate drafts for an unsubscribe reply")
        event = self.storage.get_event_model(pkg.event_id)
        if event is None:
            raise ServiceError(404, "source event missing")
        config = self.storage.get_config()
        prior = sum(1 for line in pkg.council_log if line.startswith("regen:"))
        decision = None
        for attempt in range(prior + 1, prior + 7):
            probe = event.model_copy(update={"event_id": f"{event.event_id}~r{attempt}"})
            decision = self.council.deliberate(probe, pkg.dossier, config)
            if decision.draft_a != pkg.draft_a_direct or decision.draft_b != pkg.draft_b_consultative:
                break
        changed = decision.draft_a != pkg.draft_a_direct or decision.draft_b != pkg.draft_b_consultative
        pkg.draft_a_direct, pkg.draft_b_consultative = decision.draft_a, decision.draft_b
        pkg.hallucination_check_passed, pkg.guard_violations = decision.guard_passed, decision.violations
        pkg.provider_used = decision.provider_used
        pkg.council_log = [*pkg.council_log, f"regen:{prior + 1}:{decision.provider_used}:{'changed' if changed else 'unchanged'}"]
        if not self.storage.transition_deal_status(deal_id, DealStatus.PENDING_APPROVAL.value, pkg):
            raise ServiceError(409, "deal was actioned concurrently")
        self.bus.publish("deal.regenerated", {"deal_id": deal_id, "regen": prior + 1, "changed": changed})
        return pkg

    @staticmethod
    def _with_booking(pkg: DealDraftPackage, event: InboundReplyEvent, config: SystemConfig, guard: HallucinationGuard) -> str:
        if pkg.deal_state == DealState.UNSUBSCRIBE:
            raise ServiceError(409, "cannot inject a booking link into an unsubscribe reply")
        url = config.booking_url
        candidate = pkg.draft_a_direct.strip() if pkg.hallucination_check_passed else ""
        if candidate and url not in candidate:
            candidate = f"{candidate}\n\nBook 15 minutes here: {url}"
        if (
            not candidate
            or word_count(candidate) >= config.max_draft_words
            or guard.verify(candidate, event, pkg.dossier, tuple(pkg.referred_emails))
        ):
            candidate = (
                f"Hi {event.first_name}, happy to walk you through it live. "
                f"Grab 15 minutes here: {url}\n\nBest,\n{config.sender_name}"
            )
        return candidate

    # ------------------------------------------------------------------ calendar webhook
    def handle_calendar_booking(self, payload: dict[str, Any]) -> dict[str, Any]:
        booking = normalize_booking(payload)
        if booking is None:
            return {"status": "ignored", "reason": "unsupported_trigger"}
        config = self.storage.get_config()
        row = self.storage.find_cadence_by_email(booking.email)
        lead_id = row["lead_id"] if row else f"email:{booking.email}"
        company_domain = (row or {}).get("company_domain") or booking.email.split("@")[1]
        pkg = self.storage.latest_deal_for_lead(lead_id, booking.email)
        event = self.storage.get_event_model(pkg.event_id) if pkg else None

        cadence_state: str | None
        try:
            cadence_state = self.cadence.mark_booked(lead_id, booking.email, company_domain)
        except InvalidTransition:
            cadence_state = self.cadence.get_state(lead_id)

        if pkg is not None:
            dossier = pkg.dossier
        else:
            probe = InboundReplyEvent(
                lead_id=lead_id, lead_name=booking.name, lead_email=booking.email, company_domain=company_domain,
                message_id=booking.uid, reply_text="(booked directly)",
            )
            dossier = self.intel.build_dossier(probe)
        markdown = build_battlecard(booking, dossier, pkg, event, config)
        brief, created = self.storage.save_brief(
            new_id("brief"), booking.uid, lead_id, booking.email, pkg.deal_id if pkg else None,
            markdown, booking.model_dump_json(),
        )
        if created:
            self.bus.publish("call.booked", {"lead_id": lead_id, "brief_id": brief["brief_id"], "email": booking.email})
        return {
            "status": "booked",
            "duplicate": not created,
            "lead_id": lead_id,
            "cadence_state": cadence_state,
            "brief_id": brief["brief_id"],
            "matched_deal_id": pkg.deal_id if pkg else None,
            "battlecard_markdown": brief["content_md"],
        }

    # ------------------------------------------------------------------ views
    def health(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "service": __service_name__,
            "version": __version__,
            "council_mode": self.council.mode,
            "journal_mode": self.storage.journal_mode,
            "global_pause": self.storage.get_config().global_pause,
            "workers_running": self.workers_started,
            "bus": self.bus.stats(),
            "ledger": self.storage.stats(),
        }

    def bridge_status(self) -> dict[str, Any]:
        return self.bridge.status()

    def telegram_status(self) -> dict[str, Any]:
        return self.telegram.status_view()

    def workers_view(self) -> list[dict[str, Any]]:
        stored = {h.worker_name: h for h in self.storage.list_heartbeats()}
        for h in self.supervisor.snapshot():
            stored.setdefault(h.worker_name, h)
        return [h.model_dump(mode="json") for h in sorted(stored.values(), key=lambda x: x.worker_name)]
