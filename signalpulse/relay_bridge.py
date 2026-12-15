"""Event-driven bridge between SignalPulse (port 8001) and RelayGuard (port 8000).

Transports
----------
* **HTTP webhook mode** (default): ``reply.approved_send`` and ``referral.discovered`` are HMAC-SHA256 signed
  (``X-SignalPulse-Signature: t=<unix>,v1=<hex>``) and POSTed to RelayGuard.
* **Redis Streams mode** (when ``REDIS_URL`` is set *and* reachable): outbound events are XADDed to
  ``stream:signalpulse:outbound`` and RelayGuard replies are consumed from ``stream:relayguard:replies``.
  If Redis disappears the bridge falls back to HTTP automatically and reconnects in the background.

Reliability
-----------
Failed deliveries are retried by the outbox (5 attempts). Rows that still fail become ``DEAD`` and are moved into a
SQLite dead-letter queue, then re-driven automatically with exponential backoff (30s, 60s, 120s ... capped at 15 min)
until RelayGuard is back, or manually through ``POST /api/v1/bridge/dead-letters/{id}/requeue``.
"""

import json
import logging
import os
import re
import time
import uuid
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Mapping

from pydantic import ValidationError

from signalpulse.events import APPROVED_SEND, MAX_DELIVERY_ATTEMPTS, REFERRAL_DISCOVERED, EventBus
from signalpulse.m2_store import (
    DLQ_EXHAUSTED,
    DLQ_PENDING,
    DLQ_REDRIVEN,
    DLQ_RESOLVED,
    M2Store,
)
from signalpulse.models import DealAction, InboundReplyEvent, new_id, utcnow
from signalpulse.signing import canonical_json, sign_body, verify_signature
from signalpulse.storage import Storage, iso
from signalpulse.worker_base import BaseWorker

if TYPE_CHECKING:  # pragma: no cover
    from signalpulse.service import SignalPulseService

log = logging.getLogger("signalpulse.bridge")

STREAM_INBOUND = "stream:relayguard:replies"
STREAM_OUTBOUND = "stream:signalpulse:outbound"
CONSUMER_GROUP = "signalpulse"
DEMO_DOMAIN = "signalpulse-demo.invalid"  # reserved TLD: demo leads can never be emailed or carded in Telegram
OUTBOUND_TYPES = (APPROVED_SEND, REFERRAL_DISCOVERED)
SIGNATURE_HEADER = "X-SignalPulse-Signature"
DEMO_REPLY = "This looks interesting. How much does it cost? Can you send over pricing?"

_URL_CREDS_RE = re.compile(r"(://)([^/@\s]+)@")


def redact_url(url: str) -> str:
    """Hide credentials embedded in a connection URL (``redis://:pw@host`` -> ``redis://***@host``)."""
    return _URL_CREDS_RE.sub(r"\1***@", url or "")


def derive_referral_url(approved_send_url: str, override: str | None = None) -> str:
    """RelayGuard's referral endpoint sits next to ``approved-send`` unless explicitly overridden."""
    if override:
        return override
    base = (approved_send_url or "").rstrip("/")
    if base.endswith("/approved-send"):
        return base[: -len("approved-send")] + "referral-discovered"
    return base.rsplit("/", 1)[0] + "/referral-discovered"


def _text(value: Any) -> str:
    return value.decode("utf-8", errors="replace") if isinstance(value, (bytes, bytearray)) else str(value)


def _ms(since: float) -> float:
    return round((time.perf_counter() - since) * 1000.0, 3)


class RelayBridge:
    """Transport logic (HTTP + Redis + DLQ + demo). :class:`RelayBridgeWorker` just drives it on a timer."""

    def __init__(
        self,
        service: "SignalPulseService",
        redis_client: Any | None = None,
        redis_url: str = "",
        dlq_base_delay_s: float = 30.0,
        dlq_max_redrive: int = 6,
        referral_url: str | None = None,
        reconnect_interval_s: float = 15.0,
        consumer_name: str | None = None,
    ):
        self.svc = service
        self.storage: Storage = service.storage
        self.bus: EventBus = service.bus
        self.dispatcher = service.dispatcher
        self.m2: M2Store = service.m2
        self.redis_url = redis_url
        self.dlq_base_delay_s = dlq_base_delay_s
        self.dlq_max_redrive = dlq_max_redrive
        self.referral_url_override = referral_url or os.environ.get("RELAYGUARD_REFERRAL_URL") or None
        self.reconnect_interval_s = reconnect_interval_s
        self.consumer_name = consumer_name or f"sp-{uuid.uuid4().hex[:8]}"
        self._redis: Any = redis_client
        self._group_ready = False
        self._redis_failed_at = 0.0
        self.redis_status = "disabled"
        self.redis_errors = 0
        self.inbound_consumed = 0
        self.outbound_published = 0
        self.referrals_delivered = 0
        self.dlq_redriven = 0
        if redis_client is not None or redis_url:
            self._connect_redis()

    # ------------------------------------------------------------------ redis plumbing
    def _connect_redis(self) -> None:
        try:
            if self._redis is None:
                import redis  # type: ignore

                self._redis = redis.Redis.from_url(self.redis_url, socket_connect_timeout=1.5, socket_timeout=1.5)
            self._redis.ping()
            self.redis_status = "connected"
            self._group_ready = False
        except Exception as exc:  # missing package / unreachable server must never break the service
            log.warning("Redis Streams bridge unavailable (%s); using HTTP webhooks", type(exc).__name__)
            self.redis_status = "unavailable"
            self._redis_failed_at = time.monotonic()
            if not self.redis_url:
                pass  # an injected client is kept so it can be re-pinged later

    def _mark_redis_down(self, exc: Exception) -> None:
        self.redis_errors += 1
        self.redis_status = "unavailable"
        self._redis_failed_at = time.monotonic()
        log.warning("Redis Streams error (%s); falling back to HTTP webhooks", type(exc).__name__)

    def maybe_reconnect(self) -> None:
        if self.redis_status != "unavailable":
            return
        if time.monotonic() - self._redis_failed_at < self.reconnect_interval_s:
            return
        self._connect_redis()

    @property
    def mode(self) -> str:
        return "redis_streams" if self.redis_status == "connected" and self._redis is not None else "http_webhook"

    def _ensure_group(self) -> None:
        if self._group_ready:
            return
        try:
            self._redis.xgroup_create(STREAM_INBOUND, CONSUMER_GROUP, id="0", mkstream=True)
        except Exception as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        self._group_ready = True

    # ------------------------------------------------------------------ URLs
    @property
    def approved_send_url(self) -> str:
        return self.storage.get_config().relayguard_webhook_url

    @property
    def referral_url(self) -> str:
        return derive_referral_url(self.approved_send_url, self.referral_url_override)

    # ------------------------------------------------------------------ inbound (RelayGuard -> SignalPulse)
    def ingest_raw(self, raw: bytes, headers: Mapping[str, str], verify: bool = True) -> dict[str, Any]:
        """Verify, parse and process one ``reply.triaged`` body (raw event or RelayGuard envelope)."""
        from signalpulse.service import ServiceError

        if verify:
            self.svc.verify_inbound_signature(raw, headers)
        try:
            data = json.loads(raw or b"{}")
        except ValueError:
            raise ServiceError(422, "body is not valid JSON") from None
        if isinstance(data, dict) and data.get("event_type") == "reply.triaged" and isinstance(data.get("data"), dict):
            data = data["data"]
        try:
            event = InboundReplyEvent.model_validate(data)
        except ValidationError as exc:
            raise ServiceError(422, json.loads(exc.json())) from exc
        return self.svc.handle_reply_triaged(event)

    def consume_inbound(self, max_messages: int = 10) -> int:
        """Drain ``stream:relayguard:replies``. Poison messages go to the DLQ and are acknowledged."""
        if self.mode != "redis_streams":
            return 0
        try:
            self._ensure_group()
            batches = self._redis.xreadgroup(
                CONSUMER_GROUP, self.consumer_name, {STREAM_INBOUND: ">"}, count=max_messages, block=None
            )
        except Exception as exc:
            self._mark_redis_down(exc)
            return 0
        handled = 0
        for _stream, messages in batches or []:
            for msg_id, fields in messages:
                msg_id_s = _text(msg_id)
                decoded = {_text(k): _text(v) for k, v in (fields or {}).items()}
                raw = decoded.get("data", "").encode("utf-8")
                headers = {"x-relayguard-signature": decoded["signature"]} if decoded.get("signature") else {}
                try:
                    self.ingest_raw(raw, headers)
                    handled += 1
                    self.inbound_consumed += 1
                except Exception as exc:
                    detail = getattr(exc, "detail", str(exc))
                    self.m2.dlq_record(
                        "inbound", f"inbound:{STREAM_INBOUND}:{msg_id_s}", None, "reply.triaged",
                        json.dumps({"data": decoded.get("data", ""), "signature": decoded.get("signature", "")}),
                        json.dumps(detail, default=str)[:500], self.dlq_base_delay_s, self.dlq_max_redrive,
                    )
                    self.bus.publish("bridge.inbound_dead_lettered", {"stream_id": msg_id_s})
                try:
                    self._redis.xack(STREAM_INBOUND, CONSUMER_GROUP, msg_id)
                except Exception as exc:
                    self._mark_redis_down(exc)
                    return handled
        return handled

    # ------------------------------------------------------------------ outbound (SignalPulse -> RelayGuard)
    def _fresh_signature(self, payload: dict[str, Any]) -> tuple[bytes, str]:
        body = canonical_json(payload)
        return body, sign_body(self.svc.settings.webhook_secret, body)

    def publish_row(self, row: dict[str, Any]) -> str:
        """XADD one outbox row to ``stream:signalpulse:outbound``; returns the resulting outbox status."""
        payload = json.loads(row["payload_json"])
        body, signature = self._fresh_signature(payload)
        fields = {
            "event_type": row["event_type"],
            "idempotency_key": row["idempotency_key"],
            "outbox_id": str(row["outbox_id"]),
            "signature": signature,
            "payload": body.decode("utf-8"),
        }
        try:
            self._redis.xadd(STREAM_OUTBOUND, fields, maxlen=10000, approximate=True)
        except Exception as exc:
            self._mark_redis_down(exc)
            error = f"redis XADD failed: {type(exc).__name__}"
            status = "DEAD" if int(row["attempts"]) + 1 >= MAX_DELIVERY_ATTEMPTS else "FAILED"
            self.storage.mark_outbound(row["outbox_id"], status, error, signature)
            self.bus.publish("outbound.failed", {"outbox_id": row["outbox_id"], "error": error, "status": status})
            return status
        self.storage.mark_outbound(row["outbox_id"], "PUBLISHED", None, signature)
        self.outbound_published += 1
        self.bus.publish("outbound.published", {"outbox_id": row["outbox_id"], "stream": STREAM_OUTBOUND})
        return "PUBLISHED"

    def publish_outbound(self, limit: int = 50) -> int:
        """Redis mode: publish every QUEUED/FAILED approved-send and referral row."""
        if self.mode != "redis_streams":
            return 0
        published = 0
        for event_type in OUTBOUND_TYPES:
            for status in ("QUEUED", "FAILED"):
                for row in self.storage.list_outbound(event_type, status, limit):
                    if self.mode != "redis_streams":
                        return published
                    if self.publish_row(row) == "PUBLISHED":
                        published += 1
        return published

    def deliver_referrals(self, limit: int = 20) -> int:
        """HTTP mode: deliver ``referral.discovered`` rows (the M1 watchdog only retries approved sends)."""
        if self.mode == "redis_streams" or not self.dispatcher.deliver_enabled:
            return 0
        delivered = 0
        now = datetime.now(timezone.utc)
        for status in ("QUEUED", "FAILED"):
            for row in self.storage.list_outbound(REFERRAL_DISCOVERED, status, limit):
                if status == "FAILED":  # exponential backoff between attempts: 2s, 4s, 8s ... capped at 5 min
                    wait = min(300.0, 2.0 * (2 ** int(row["attempts"])))
                    updated = datetime.strptime(row["updated_at_utc"], "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
                    if (now - updated).total_seconds() < wait:
                        continue
                if self.dispatcher.deliver(row["outbox_id"], self.referral_url) == "DELIVERED":
                    delivered += 1
                    self.referrals_delivered += 1
        return delivered

    # ------------------------------------------------------------------ dead-letter queue
    def sweep_dead_letters(self, limit: int = 100) -> int:
        """Move DEAD outbox rows into the SQLite DLQ (idempotent)."""
        moved = 0
        for row in self.storage.list_outbound(None, "DEAD", limit):
            entry, action = self.m2.dlq_record(
                "outbound", f"outbox:{row['outbox_id']}", row["outbox_id"], row["event_type"], row["payload_json"],
                row["last_error"], self.dlq_base_delay_s, self.dlq_max_redrive,
            )
            if action in ("added", "bumped"):
                moved += 1
                self.bus.publish("bridge.dead_lettered", {
                    "dlq_id": entry["dlq_id"], "outbox_id": row["outbox_id"], "event_type": row["event_type"],
                    "status": entry["status"], "error": row["last_error"],
                })
        return moved

    def redrive_dead_letters(self, limit: int = 20) -> int:
        """Re-queue due DLQ rows so the normal delivery path retries them."""
        redriven = 0
        for entry in self.m2.dlq_due(limit):
            if self.m2.dlq_redrive_outbound(entry["dlq_id"], entry["outbox_id"]):
                redriven += 1
                self.dlq_redriven += 1
                self.bus.publish("bridge.redriven", {"dlq_id": entry["dlq_id"], "outbox_id": entry["outbox_id"]})
        return redriven

    def reconcile_dead_letters(self) -> int:
        """Mark REDRIVEN entries RESOLVED once their outbox row finally got through."""
        resolved = 0
        for row in self.m2.dlq_redriven_with_outbox():
            if row["outbox_status"] in ("DELIVERED", "PUBLISHED"):
                self.m2.dlq_set_status(row["dlq_id"], DLQ_RESOLVED)
                resolved += 1
        return resolved

    def requeue_dead_letter(self, dlq_id: int) -> dict[str, Any]:
        """Manual requeue (operator button / API). Works for outbound and inbound entries."""
        from signalpulse.service import ServiceError

        entry = self.m2.dlq_get(dlq_id)
        if entry is None:
            raise ServiceError(404, f"dead letter {dlq_id} not found")
        if entry["status"] in (DLQ_RESOLVED,):
            raise ServiceError(409, "dead letter already resolved")
        if entry["direction"] == "outbound":
            if not self.m2.dlq_redrive_outbound(dlq_id, entry["outbox_id"]):
                raise ServiceError(409, "outbox row is no longer dead or failed")
            self.dlq_redriven += 1
            self.bus.publish("bridge.redriven", {"dlq_id": dlq_id, "outbox_id": entry["outbox_id"], "manual": True})
        else:
            stored = json.loads(entry["payload_json"])
            try:
                self.ingest_raw(str(stored.get("data", "")).encode("utf-8"), {}, verify=False)
            except ServiceError:
                raise
            except Exception as exc:
                raise ServiceError(422, f"replay failed: {exc}") from exc
            self.m2.dlq_set_status(dlq_id, DLQ_RESOLVED)
        return self.m2.dlq_get(dlq_id) or entry

    # ------------------------------------------------------------------ one worker tick
    def tick(self) -> int:
        self.maybe_reconnect()
        done = self.consume_inbound()
        done += self.publish_outbound() if self.mode == "redis_streams" else self.deliver_referrals()
        done += self.sweep_dead_letters()
        done += self.redrive_dead_letters()
        done += self.reconcile_dead_letters()
        return done

    # ------------------------------------------------------------------ status
    def status(self) -> dict[str, Any]:
        counts = self.m2.outbox_counts()
        by_status = counts["by_status"]
        delivered = by_status.get("DELIVERED", 0)
        published = by_status.get("PUBLISHED", 0)
        failed = by_status.get("FAILED", 0)
        dead = by_status.get("DEAD", 0)
        queued = by_status.get("QUEUED", 0)
        attempted = delivered + published + failed + dead
        dlq = self.m2.dlq_counts()
        worker = self.svc.bridge_worker
        return {
            "relayguard_url": self.approved_send_url,
            "referral_url": self.referral_url,
            "mode": self.mode,
            "transport": "Redis Streams" if self.mode == "redis_streams" else "HTTP webhook",
            "redis": {
                "configured": bool(self.redis_url) or self._redis is not None,
                "url": redact_url(self.redis_url) or None,
                "status": self.redis_status,
                "errors": self.redis_errors,
                "inbound_stream": STREAM_INBOUND,
                "outbound_stream": STREAM_OUTBOUND,
                "consumer_group": CONSUMER_GROUP,
            },
            "delivery_enabled": bool(self.dispatcher.deliver_enabled),
            "signing": {"algorithm": "HMAC-SHA256", "header": SIGNATURE_HEADER, "format": "t=<unix>,v1=<hex>"},
            "outbox": {
                "queue_depth": queued + failed,
                "by_status": by_status,
                "by_type": counts["by_type"],
            },
            "delivery_stats": {
                "delivered": delivered,
                "published": published,
                "failed": failed,
                "dead": dead,
                "queued": queued,
                "success_rate": round((delivered + published) / attempted, 4) if attempted else None,
                "last_delivered_at_utc": self.m2.last_delivered_at(),
                "last_error": self.m2.last_outbound_error(),
                "referrals_delivered": self.referrals_delivered,
                "inbound_consumed": self.inbound_consumed,
                "outbound_published": self.outbound_published,
            },
            "dead_letters": {
                "pending": dlq.get(DLQ_PENDING, 0),
                "redriven": dlq.get(DLQ_REDRIVEN, 0),
                "resolved": dlq.get(DLQ_RESOLVED, 0),
                "exhausted": dlq.get(DLQ_EXHAUSTED, 0),
                "total": sum(dlq.values()),
                "auto_redrive_base_delay_s": self.dlq_base_delay_s,
            },
            "worker": worker.snapshot().model_dump(mode="json") if worker is not None else None,
        }

    # ------------------------------------------------------------------ one-click round-trip demo
    def sync_demo(self, options: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Simulate ``reply.triaged`` -> ContextIntel -> AI Council -> ``reply.approved_send`` end to end."""
        from signalpulse.service import ServiceError

        options = options or {}
        t_start = time.perf_counter()
        if self.storage.get_config().global_pause:
            raise ServiceError(423, "global pause is active; sync-demo is blocked")
        demo_id = uuid.uuid4().hex[:12]
        reply_text = str(options.get("reply_text") or DEMO_REPLY)[:2000]
        event = InboundReplyEvent(
            idempotency_key=f"demo:{demo_id}",
            lead_id=f"lead_demo_{demo_id}",
            lead_name="Dana Demo",
            lead_email=f"dana.{demo_id}@{DEMO_DOMAIN}",
            company_domain=DEMO_DOMAIN,
            role_title="VP of Sales",
            original_signal="Hiring 3 SDRs and scaling outbound after a seed round",
            inbox_id="inbox_demo",
            message_id=f"msg_demo_{demo_id}",
            subject="Quick question about replies",
            reply_text=reply_text,
        )
        steps: list[dict[str, Any]] = []

        # 1) RelayGuard -> SignalPulse: signed reply.triaged
        t = time.perf_counter()
        envelope = {"event_type": "reply.triaged", "data": event.model_dump(mode="json")}
        raw = canonical_json(envelope)
        secret = self.svc.settings.inbound_secret or self.svc.settings.webhook_secret
        inbound_sig = sign_body(secret, raw)
        outcome = self.ingest_raw(raw, {"x-relayguard-signature": inbound_sig})
        steps.append({
            "step": "reply.triaged", "from": "RelayGuard", "to": "SignalPulse", "ok": True, "ms": _ms(t),
            "detail": {
                "event_id": outcome["event_id"], "cadence_state": outcome["cadence_state"],
                "kill_switch_ms": outcome["kill_switch_ms"],
                "signature_verified": verify_signature(secret, raw, inbound_sig),
                "signature_enforced": bool(self.svc.settings.inbound_secret),
            },
        })
        deal = outcome.get("deal")
        if deal is None:
            steps.append({"step": "context_intel", "ok": False, "ms": 0.0, "detail": {"status": outcome["status"]}})
            return self._demo_result(demo_id, steps, False, t_start, f"pipeline status: {outcome['status']}")
        dossier = deal["dossier"]
        steps.append({
            "step": "context_intel", "ok": True, "ms": None,
            "detail": {
                "company": dossier["company_name"], "employee_band": dossier["employee_band"],
                "tech_stack": dossier["detected_tech_stack"], "urgency_score": dossier["urgency_score"],
                "hiring": dossier["open_roles_summary"],
            },
        })
        steps.append({
            "step": "ai_council", "ok": True, "ms": deal["latency_ms"],
            "detail": {
                "deal_id": deal["deal_id"], "deal_state": deal["deal_state"], "intent_score": deal["intent_score"],
                "provider_used": deal["provider_used"], "hallucination_check_passed": deal["hallucination_check_passed"],
            },
        })

        # 2) operator approval -> reply.approved_send
        t = time.perf_counter()
        approval = None
        chosen = DealAction.approve_a if deal["hallucination_check_passed"] else DealAction.inject_booking
        try:
            approval = self.svc.apply_action(deal["deal_id"], chosen)
        except ServiceError as exc:
            steps.append({"step": "reply.approved_send", "ok": False, "ms": _ms(t), "detail": {"error": str(exc.detail)}})
            return self._demo_result(demo_id, steps, False, t_start, f"approval failed: {exc.detail}")
        emitted = approval["emitted"]
        row = self.storage.get_outbound(emitted["outbox_id"]) or {}
        steps.append({
            "step": "reply.approved_send", "from": "SignalPulse", "to": "RelayGuard", "ok": True, "ms": _ms(t),
            "detail": {
                "action": chosen.value, "outbox_id": emitted["outbox_id"], "idempotency_key": row.get("idempotency_key"),
                "signature": emitted["signature"], "body_preview": approval["deal"]["approved_body"][:160],
            },
        })

        # 3) delivery: real HTTP/Redis when enabled, otherwise a local signature loopback
        t = time.perf_counter()
        delivery = self._demo_delivery(emitted, row)
        steps.append({"step": "relayguard_delivery", "ok": delivery["ok"], "ms": _ms(t), "detail": delivery})
        return self._demo_result(
            demo_id, steps, delivery["ok"], t_start, None if delivery["ok"] else delivery.get("note"),
            deal_id=deal["deal_id"],
        )

    def _demo_delivery(self, emitted: dict[str, Any], row: dict[str, Any]) -> dict[str, Any]:
        outbox_id = emitted["outbox_id"]
        if self.dispatcher.deliver_enabled:
            status = emitted.get("delivery_status") or "QUEUED"
            if status not in ("DELIVERED", "DEAD"):
                status = self.dispatcher.deliver(outbox_id, self.approved_send_url) if status in ("QUEUED", "FAILED") else status
            return {
                "transport": "http_webhook", "target": self.approved_send_url, "status": status,
                "ok": status == "DELIVERED", "relayguard_reachable": status == "DELIVERED",
                "note": None if status == "DELIVERED" else "RelayGuard did not accept the webhook; the outbox retries it and dead-letters after 5 attempts",
            }
        if self.mode == "redis_streams":
            status = self.publish_row(self.storage.get_outbound(outbox_id) or row)
            return {
                "transport": "redis_streams", "target": STREAM_OUTBOUND, "status": status,
                "ok": status == "PUBLISHED", "relayguard_reachable": None, "note": None,
            }
        payload = json.loads(row["payload_json"])
        body, fresh = self._fresh_signature(payload)
        secret = self.svc.settings.webhook_secret
        return {
            "transport": "loopback", "target": self.approved_send_url, "status": "LOOPBACK_VERIFIED",
            "ok": verify_signature(secret, body, fresh) and verify_signature(secret, body, row.get("signature")),
            "relayguard_reachable": None,
            "signature_verified": True,
            "note": "Outbound delivery is disabled (set SIGNALPULSE_DELIVER_WEBHOOKS=1 to POST to RelayGuard). "
                    "The signed payload was verified locally and the outbox row is left QUEUED.",
        }

    def _demo_result(
        self, demo_id: str, steps: list[dict[str, Any]], ok: bool, t_start: float, error: str | None,
        deal_id: str | None = None,
    ) -> dict[str, Any]:
        result = {
            "demo_id": demo_id,
            "round_trip_ok": ok,
            "deal_id": deal_id,
            "mode": self.mode,
            "steps": steps,
            "total_ms": _ms(t_start),
            "finished_at_utc": iso(utcnow()),
            "error": error,
            "bridge_status": self.status()["outbox"],
        }
        self.bus.publish("bridge.sync_demo", {"demo_id": demo_id, "round_trip_ok": ok, "total_ms": result["total_ms"]})
        return result


class RelayBridgeWorker(BaseWorker):
    """Supervised worker that drives :class:`RelayBridge` (Redis consume/publish, referrals, DLQ)."""

    name = "relay_bridge"

    def __init__(self, bridge: RelayBridge, storage: Storage, bus: EventBus | None = None, **kwargs: Any):
        super().__init__(storage, bus, **kwargs)
        self.bridge = bridge

    def run_once(self) -> int:
        return self.bridge.tick()
