"""Worker pool: ContextIntelWorker, DealCouncilWorker, CadenceWatchdogWorker + WorkerSupervisor."""

import logging
import threading

from signalpulse.cadence_sync import CadenceSync
from signalpulse.context_intel import ContextIntelWorker
from signalpulse.events import EventBus, OutboundDispatcher
from signalpulse.models import (
    CadenceState,
    DealDraftPackage,
    DealState,
    DealStatus,
    WorkerHeartbeat,
)
from signalpulse.objection_council import ObjectionAndAngleCouncil
from signalpulse.relay_bridge import RelayBridgeWorker
from signalpulse.storage import (
    EVENT_COUNCIL_RUNNING,
    EVENT_FAILED,
    EVENT_INTEL_READY,
    EVENT_PACKAGED,
    MAX_EVENT_ATTEMPTS,
    Storage,
)
from signalpulse.telegram_copilot import TelegramCoPilotBot
from signalpulse.worker_base import BaseWorker

log = logging.getLogger("signalpulse.supervisor")

__all__ = [
    "BaseWorker", "ContextIntelWorker", "DealCouncilWorker", "CadenceWatchdogWorker", "WorkerSupervisor",
    "RelayBridgeWorker", "TelegramCoPilotBot",
]


class DealCouncilWorker(BaseWorker):
    """INTEL_READY events -> AI council -> DealDraftPackage (PENDING_APPROVAL or AUTO_STOPPED)."""

    name = "deal_council"

    def __init__(self, storage: Storage, bus: EventBus | None, council: ObjectionAndAngleCouncil,
                 cadence: CadenceSync, batch_size: int = 10, **kwargs):
        super().__init__(storage, bus, **kwargs)
        self.council = council
        self.cadence = cadence
        self.batch_size = batch_size

    def process_event(self, event_id: str) -> DealDraftPackage | None:
        """Handle an event already claimed as COUNCIL_RUNNING."""
        event = self.storage.get_event_model(event_id)
        dossier = self.storage.get_event_dossier(event_id)
        if event is None or dossier is None:
            self.storage.set_event_status(event_id, EVENT_FAILED, "missing event or dossier")
            return None
        try:
            config = self.storage.get_config()
            decision = self.council.deliberate(event, dossier, config)
            stopped = decision.deal_state == DealState.UNSUBSCRIBE
            pkg = DealDraftPackage(
                event_id=event_id,
                lead_id=event.lead_id,
                lead_email=event.lead_email,
                deal_state=decision.deal_state,
                intent_score=decision.intent_score,
                dossier=dossier,
                draft_a_direct=decision.draft_a,
                draft_b_consultative=decision.draft_b,
                hallucination_check_passed=decision.guard_passed,
                guard_violations=decision.violations,
                council_log=decision.log,
                referred_emails=[r.email for r in decision.referrals],
                status=DealStatus.AUTO_STOPPED if stopped else DealStatus.PENDING_APPROVAL,
                provider_used=decision.provider_used,
                latency_ms=decision.latency_ms,
            )
            pkg, created = self.storage.save_deal_package(pkg)
            self.storage.set_event_status(event_id, EVENT_PACKAGED)
            if created and stopped:
                try:
                    self.cadence.mute(event.lead_id, "unsubscribe_request")
                except ValueError:
                    pass
        except Exception as exc:
            row = self.storage.get_event(event_id) or {}
            exhausted = int(row.get("attempts", 0)) >= MAX_EVENT_ATTEMPTS
            self.storage.set_event_status(event_id, EVENT_FAILED if exhausted else EVENT_INTEL_READY, str(exc))
            raise
        if created and self.bus is not None:
            self.bus.publish("deal.drafted", {
                "deal_id": pkg.deal_id, "event_id": event_id, "lead_id": pkg.lead_id,
                "deal_state": pkg.deal_state.value, "intent_score": pkg.intent_score,
                "provider_used": pkg.provider_used, "status": pkg.status.value,
                "hallucination_check_passed": pkg.hallucination_check_passed,
            })
        return pkg

    def run_once(self) -> int:
        if self.storage.get_config().global_pause:
            return 0
        done = 0
        for _ in range(self.batch_size):
            row = self.storage.claim_next_event(EVENT_INTEL_READY, EVENT_COUNCIL_RUNNING)
            if row is None:
                break
            if self.process_event(row["event_id"]) is not None:
                done += 1
        return done


class CadenceWatchdogWorker(BaseWorker):
    """Safety net: re-pauses any replied lead still ACTIVE, frees crashed claims, retries webhook delivery."""

    name = "cadence_watchdog"

    def __init__(self, storage: Storage, bus: EventBus | None, cadence: CadenceSync,
                 dispatcher: OutboundDispatcher | None = None, stale_claim_s: float = 60.0, **kwargs):
        super().__init__(storage, bus, **kwargs)
        self.cadence = cadence
        self.dispatcher = dispatcher
        self.stale_claim_s = stale_claim_s

    def run_once(self) -> int:
        fixed = 0
        for row in self.storage.find_unpaused_leads_with_replies():
            self.storage.set_cadence_state(
                row["lead_id"], CadenceState.PAUSED_IN_CONVO, "watchdog_reconcile",
                row["lead_email"], row["company_domain"], row["event_id"],
            )
            if self.bus is not None:
                self.bus.publish("cadence.paused", {"lead_id": row["lead_id"], "source": "watchdog"})
            fixed += 1
        fixed += self.storage.release_stale_claims(self.stale_claim_s)
        if self.dispatcher is not None and self.dispatcher.deliver_enabled:
            fixed += self.dispatcher.deliver_pending(self.storage.get_config().relayguard_webhook_url)
        return fixed


class WorkerSupervisor:
    """Starts workers and revives any thread that dies; per-worker backoff lives in BaseWorker.step()."""

    def __init__(self, workers: list[BaseWorker], storage: Storage, bus: EventBus | None = None,
                 check_interval: float = 1.0):
        self.workers = workers
        self.storage = storage
        self.bus = bus
        self.check_interval = check_interval
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._stop.clear()
        for w in self.workers:
            w.start()
        if self._thread is None or not self._thread.is_alive():
            self._thread = threading.Thread(target=self._watch, name="signalpulse-supervisor", daemon=True)
            self._thread.start()

    def _watch(self) -> None:
        while not self._stop.wait(self.check_interval):
            self.revive_dead()

    def revive_dead(self) -> int:
        revived = 0
        for w in self.workers:
            if not w.stopped and not w.is_alive():
                w.restart_count += 1
                log.warning("worker %s died; restarting (restart #%d)", w.name, w.restart_count)
                w.start()
                if self.bus is not None:
                    self.bus.publish("worker.restarted", {"worker": w.name, "restart_count": w.restart_count})
                revived += 1
        return revived

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        for w in self.workers:
            w.stop(timeout)
        if self._thread is not None:
            self._thread.join(timeout)

    def snapshot(self) -> list[WorkerHeartbeat]:
        return [w.snapshot() for w in self.workers]

    def worker(self, name: str) -> BaseWorker | None:
        return next((w for w in self.workers if w.name == name), None)
