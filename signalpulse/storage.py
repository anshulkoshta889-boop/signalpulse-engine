"""Thread-safe SQLite WAL ledger (``signalpulse_ledger.db``)."""

import json
import sqlite3
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from signalpulse.models import (
    CadenceState,
    CompanyDossier,
    DealDraftPackage,
    InboundReplyEvent,
    SystemConfig,
    WorkerHeartbeat,
)

MAX_EVENT_ATTEMPTS = 5

EVENT_RECEIVED = "RECEIVED"
EVENT_INTEL_RUNNING = "INTEL_RUNNING"
EVENT_INTEL_READY = "INTEL_READY"
EVENT_COUNCIL_RUNNING = "COUNCIL_RUNNING"
EVENT_PACKAGED = "PACKAGED"
EVENT_FAILED = "FAILED"

SCHEMA = """
CREATE TABLE IF NOT EXISTS inbound_events (
    event_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    lead_id TEXT NOT NULL,
    lead_email TEXT NOT NULL,
    company_domain TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    dossier_json TEXT,
    status TEXT NOT NULL DEFAULT 'RECEIVED',
    attempts INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    received_at_utc TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_status ON inbound_events(status, created_at_utc);
CREATE INDEX IF NOT EXISTS idx_events_lead ON inbound_events(lead_id);
CREATE INDEX IF NOT EXISTS idx_events_email ON inbound_events(lead_email);

CREATE TABLE IF NOT EXISTS deal_packages (
    deal_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    lead_id TEXT NOT NULL,
    lead_email TEXT NOT NULL,
    deal_state TEXT NOT NULL,
    intent_score REAL NOT NULL,
    status TEXT NOT NULL,
    provider_used TEXT NOT NULL,
    package_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_deals_status ON deal_packages(status, created_at_utc);
CREATE INDEX IF NOT EXISTS idx_deals_lead ON deal_packages(lead_id);
CREATE INDEX IF NOT EXISTS idx_deals_email ON deal_packages(lead_email);

CREATE TABLE IF NOT EXISTS lead_cadence_state (
    lead_id TEXT PRIMARY KEY,
    lead_email TEXT NOT NULL DEFAULT '',
    company_domain TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    last_event_id TEXT,
    paused_at_utc TEXT,
    updated_at_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cadence_email ON lead_cadence_state(lead_email);

CREATE TABLE IF NOT EXISTS call_briefs (
    brief_id TEXT PRIMARY KEY,
    booking_uid TEXT NOT NULL UNIQUE,
    lead_id TEXT NOT NULL,
    lead_email TEXT NOT NULL,
    deal_id TEXT,
    content_md TEXT NOT NULL,
    booking_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS worker_health (
    worker_name TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    last_heartbeat_utc TEXT NOT NULL,
    processed_count INTEGER NOT NULL DEFAULT 0,
    crash_count INTEGER NOT NULL DEFAULT 0,
    restart_count INTEGER NOT NULL DEFAULT 0,
    backoff_seconds REAL NOT NULL DEFAULT 0,
    last_error TEXT
);

CREATE TABLE IF NOT EXISTS outbound_events (
    outbox_id INTEGER PRIMARY KEY AUTOINCREMENT,
    idempotency_key TEXT NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    signature TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'QUEUED',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    delivered_at_utc TEXT
);
CREATE INDEX IF NOT EXISTS idx_outbox_status ON outbound_events(status, event_type);

CREATE TABLE IF NOT EXISTS system_config (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    config_json TEXT NOT NULL
);
"""

ALLOWED_TRANSITIONS: dict[str | None, set[str]] = {
    None: {s.value for s in CadenceState},
    CadenceState.ACTIVE_SEQUENCE.value: {s.value for s in CadenceState},
    CadenceState.PAUSED_IN_CONVO.value: {s.value for s in CadenceState},
    CadenceState.BOOKED.value: {CadenceState.BOOKED.value, CadenceState.MUTED.value},
    CadenceState.MUTED.value: {CadenceState.MUTED.value},
}


class InvalidTransition(ValueError):
    """Raised when a cadence state change is not permitted."""


def iso_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@dataclass
class IngestResult:
    duplicate: bool
    event_id: str
    previous_state: str | None
    cadence_state: str | None
    paused_by_this_event: bool


class Storage:
    """One guarded connection; every public method is safe to call from any thread."""

    def __init__(self, db_path: str | Path = "signalpulse_ledger.db"):
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None, timeout=30)
        self._conn.row_factory = sqlite3.Row
        self.journal_mode = str(self._conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]).lower()
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=30000")
        self._conn.executescript(SCHEMA)

    # ------------------------------------------------------------------ plumbing
    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    def _one(self, sql: str, params: tuple = ()) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(sql, params).fetchone()

    def _all(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(sql, params).fetchall()

    def _exec(self, sql: str, params: tuple = ()) -> int:
        with self._lock:
            return self._conn.execute(sql, params).rowcount

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass

    # ------------------------------------------------------------------ inbound events + kill switch
    def ingest_reply(self, event: InboundReplyEvent, reason: str = "reply_received") -> IngestResult:
        """Atomically dedupe, persist the event and flip the lead to PAUSED_IN_CONVO."""
        now = iso_now()
        with self.transaction() as conn:
            dup = conn.execute(
                "SELECT event_id FROM inbound_events WHERE idempotency_key=? OR event_id=?",
                (event.dedupe_key, event.event_id),
            ).fetchone()
            row = conn.execute("SELECT state FROM lead_cadence_state WHERE lead_id=?", (event.lead_id,)).fetchone()
            prev = row["state"] if row else None
            if dup:
                return IngestResult(True, dup["event_id"], prev, prev, False)
            conn.execute(
                "INSERT INTO inbound_events (event_id, idempotency_key, lead_id, lead_email, company_domain, "
                "payload_json, status, received_at_utc, created_at_utc, updated_at_utc) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                (
                    event.event_id, event.dedupe_key, event.lead_id, event.lead_email, event.company_domain,
                    event.model_dump_json(), EVENT_RECEIVED, iso(event.received_at_utc), now, now,
                ),
            )
            if prev in (None, CadenceState.ACTIVE_SEQUENCE.value):
                new_state, paused = CadenceState.PAUSED_IN_CONVO.value, True
            else:
                new_state, paused = prev, False
            conn.execute(
                "INSERT INTO lead_cadence_state (lead_id, lead_email, company_domain, state, reason, last_event_id, "
                "paused_at_utc, updated_at_utc) VALUES (?,?,?,?,?,?,?,?) "
                "ON CONFLICT(lead_id) DO UPDATE SET lead_email=excluded.lead_email, "
                "company_domain=excluded.company_domain, state=excluded.state, "
                "reason=CASE WHEN excluded.state != lead_cadence_state.state THEN excluded.reason "
                "ELSE lead_cadence_state.reason END, last_event_id=excluded.last_event_id, "
                "paused_at_utc=CASE WHEN ? THEN excluded.paused_at_utc ELSE lead_cadence_state.paused_at_utc END, "
                "updated_at_utc=excluded.updated_at_utc",
                (
                    event.lead_id, event.lead_email, event.company_domain, new_state, reason, event.event_id,
                    now if paused else None, now, 1 if paused else 0,
                ),
            )
            return IngestResult(False, event.event_id, prev, new_state, paused)

    def get_event(self, event_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM inbound_events WHERE event_id=?", (event_id,))
        return dict(row) if row else None

    def get_event_model(self, event_id: str) -> InboundReplyEvent | None:
        row = self.get_event(event_id)
        return InboundReplyEvent.model_validate_json(row["payload_json"]) if row else None

    def get_event_by_key(self, key: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM inbound_events WHERE idempotency_key=?", (key,))
        return dict(row) if row else None

    def list_events(self, status: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        if status:
            rows = self._all("SELECT * FROM inbound_events WHERE status=? ORDER BY created_at_utc LIMIT ?", (status, limit))
        else:
            rows = self._all("SELECT * FROM inbound_events ORDER BY created_at_utc LIMIT ?", (limit,))
        return [dict(r) for r in rows]

    def count_events(self, status: str | None = None) -> int:
        if status:
            return int(self._one("SELECT COUNT(*) c FROM inbound_events WHERE status=?", (status,))["c"])
        return int(self._one("SELECT COUNT(*) c FROM inbound_events")["c"])

    def claim_event(self, event_id: str, from_status: str, to_status: str) -> bool:
        """Atomic compare-and-set; exactly one caller wins."""
        n = self._exec(
            "UPDATE inbound_events SET status=?, attempts=attempts+1, updated_at_utc=? WHERE event_id=? AND status=?",
            (to_status, iso_now(), event_id, from_status),
        )
        return n == 1

    def claim_next_event(self, from_status: str, to_status: str) -> dict[str, Any] | None:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM inbound_events WHERE status=? ORDER BY created_at_utc, rowid LIMIT 1", (from_status,)
            ).fetchone()
            if not row:
                return None
            conn.execute(
                "UPDATE inbound_events SET status=?, attempts=attempts+1, updated_at_utc=? WHERE event_id=? AND status=?",
                (to_status, iso_now(), row["event_id"], from_status),
            )
            out = dict(row)
            out["status"] = to_status
            out["attempts"] = int(row["attempts"]) + 1
            return out

    def set_event_status(self, event_id: str, status: str, error: str | None = None) -> None:
        self._exec(
            "UPDATE inbound_events SET status=?, error=?, updated_at_utc=? WHERE event_id=?",
            (status, error, iso_now(), event_id),
        )

    def set_event_dossier(self, event_id: str, dossier: CompanyDossier) -> None:
        self._exec(
            "UPDATE inbound_events SET dossier_json=?, updated_at_utc=? WHERE event_id=?",
            (dossier.model_dump_json(), iso_now(), event_id),
        )

    def get_event_dossier(self, event_id: str) -> CompanyDossier | None:
        row = self._one("SELECT dossier_json FROM inbound_events WHERE event_id=?", (event_id,))
        if not row or not row["dossier_json"]:
            return None
        return CompanyDossier.model_validate_json(row["dossier_json"])

    def release_stale_claims(self, max_age_s: float = 60.0) -> int:
        """Return events stuck in a *_RUNNING state (crashed worker) to the previous queue."""
        cutoff = iso(datetime.now(timezone.utc) - timedelta(seconds=max_age_s))
        with self.transaction() as conn:
            a = conn.execute(
                "UPDATE inbound_events SET status=?, updated_at_utc=? WHERE status=? AND updated_at_utc < ? AND attempts < ?",
                (EVENT_RECEIVED, iso_now(), EVENT_INTEL_RUNNING, cutoff, MAX_EVENT_ATTEMPTS),
            ).rowcount
            b = conn.execute(
                "UPDATE inbound_events SET status=?, updated_at_utc=? WHERE status=? AND updated_at_utc < ? AND attempts < ?",
                (EVENT_INTEL_READY, iso_now(), EVENT_COUNCIL_RUNNING, cutoff, MAX_EVENT_ATTEMPTS),
            ).rowcount
            c = conn.execute(
                "UPDATE inbound_events SET status=?, error=?, updated_at_utc=? WHERE status IN (?,?) AND attempts >= ? "
                "AND updated_at_utc < ?",
                (EVENT_FAILED, "max attempts exceeded", iso_now(), EVENT_INTEL_RUNNING, EVENT_COUNCIL_RUNNING,
                 MAX_EVENT_ATTEMPTS, cutoff),
            ).rowcount
        return int(a + b + c)

    # ------------------------------------------------------------------ deal packages
    def save_deal_package(self, pkg: DealDraftPackage) -> tuple[DealDraftPackage, bool]:
        """Insert a package; returns ``(package, created)``. One package per event."""
        with self.transaction() as conn:
            existing = conn.execute("SELECT package_json FROM deal_packages WHERE event_id=?", (pkg.event_id,)).fetchone()
            if existing:
                return DealDraftPackage.model_validate_json(existing["package_json"]), False
            conn.execute(
                "INSERT INTO deal_packages (deal_id, event_id, lead_id, lead_email, deal_state, intent_score, status, "
                "provider_used, package_json, created_at_utc, updated_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (
                    pkg.deal_id, pkg.event_id, pkg.lead_id, pkg.lead_email, pkg.deal_state.value, pkg.intent_score,
                    pkg.status.value, pkg.provider_used, pkg.model_dump_json(),
                    iso(pkg.created_at_utc), iso(pkg.updated_at_utc),
                ),
            )
        return pkg, True

    def update_deal_package(self, pkg: DealDraftPackage) -> None:
        from signalpulse.models import utcnow

        pkg.updated_at_utc = utcnow()
        self._exec(
            "UPDATE deal_packages SET status=?, intent_score=?, provider_used=?, package_json=?, updated_at_utc=? "
            "WHERE deal_id=?",
            (pkg.status.value, pkg.intent_score, pkg.provider_used, pkg.model_dump_json(),
             iso(pkg.updated_at_utc), pkg.deal_id),
        )

    def transition_deal_status(self, deal_id: str, from_status: str, pkg: DealDraftPackage) -> bool:
        """Persist ``pkg`` only if the stored status is still ``from_status`` (guards double-actions)."""
        from signalpulse.models import utcnow

        pkg.updated_at_utc = utcnow()
        n = self._exec(
            "UPDATE deal_packages SET status=?, package_json=?, updated_at_utc=? WHERE deal_id=? AND status=?",
            (pkg.status.value, pkg.model_dump_json(), iso(pkg.updated_at_utc), deal_id, from_status),
        )
        return n == 1

    def get_deal(self, deal_id: str) -> DealDraftPackage | None:
        row = self._one("SELECT package_json FROM deal_packages WHERE deal_id=?", (deal_id,))
        return DealDraftPackage.model_validate_json(row["package_json"]) if row else None

    def get_deal_by_event(self, event_id: str) -> DealDraftPackage | None:
        row = self._one("SELECT package_json FROM deal_packages WHERE event_id=?", (event_id,))
        return DealDraftPackage.model_validate_json(row["package_json"]) if row else None

    def list_deals(self, status: str | None = None, limit: int = 200) -> list[DealDraftPackage]:
        if status:
            rows = self._all(
                "SELECT package_json FROM deal_packages WHERE status=? ORDER BY created_at_utc DESC, rowid DESC LIMIT ?",
                (status, limit),
            )
        else:
            rows = self._all(
                "SELECT package_json FROM deal_packages ORDER BY created_at_utc DESC, rowid DESC LIMIT ?", (limit,)
            )
        return [DealDraftPackage.model_validate_json(r["package_json"]) for r in rows]

    def latest_deal_for_lead(self, lead_id: str | None = None, email: str | None = None) -> DealDraftPackage | None:
        row = None
        if lead_id:
            row = self._one(
                "SELECT package_json FROM deal_packages WHERE lead_id=? ORDER BY created_at_utc DESC, rowid DESC LIMIT 1",
                (lead_id,),
            )
        if row is None and email:
            row = self._one(
                "SELECT package_json FROM deal_packages WHERE lead_email=? ORDER BY created_at_utc DESC, rowid DESC LIMIT 1",
                (email.lower(),),
            )
        return DealDraftPackage.model_validate_json(row["package_json"]) if row else None

    # ------------------------------------------------------------------ lead cadence state
    def get_cadence(self, lead_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM lead_cadence_state WHERE lead_id=?", (lead_id,))
        return dict(row) if row else None

    def find_cadence_by_email(self, email: str) -> dict[str, Any] | None:
        row = self._one(
            "SELECT * FROM lead_cadence_state WHERE lead_email=? ORDER BY updated_at_utc DESC LIMIT 1", (email.lower(),)
        )
        return dict(row) if row else None

    def list_cadence(self, state: str | None = None, limit: int = 500) -> list[dict[str, Any]]:
        if state:
            rows = self._all(
                "SELECT * FROM lead_cadence_state WHERE state=? ORDER BY updated_at_utc DESC LIMIT ?", (state, limit)
            )
        else:
            rows = self._all("SELECT * FROM lead_cadence_state ORDER BY updated_at_utc DESC LIMIT ?", (limit,))
        return [dict(r) for r in rows]

    def set_cadence_state(
        self,
        lead_id: str,
        new_state: CadenceState | str,
        reason: str = "",
        lead_email: str = "",
        company_domain: str = "",
        event_id: str | None = None,
    ) -> str:
        """Validated state change; returns the resulting state."""
        target = new_state.value if isinstance(new_state, CadenceState) else str(new_state)
        if target not in {s.value for s in CadenceState}:
            raise InvalidTransition(f"unknown cadence state {target}")
        now = iso_now()
        with self.transaction() as conn:
            row = conn.execute("SELECT * FROM lead_cadence_state WHERE lead_id=?", (lead_id,)).fetchone()
            prev = row["state"] if row else None
            if target not in ALLOWED_TRANSITIONS[prev]:
                raise InvalidTransition(f"{prev} -> {target} is not allowed")
            paused_at = now if target == CadenceState.PAUSED_IN_CONVO.value else (row["paused_at_utc"] if row else None)
            if row is None:
                conn.execute(
                    "INSERT INTO lead_cadence_state (lead_id, lead_email, company_domain, state, reason, last_event_id, "
                    "paused_at_utc, updated_at_utc) VALUES (?,?,?,?,?,?,?,?)",
                    (lead_id, lead_email.lower(), company_domain, target, reason, event_id, paused_at, now),
                )
            else:
                conn.execute(
                    "UPDATE lead_cadence_state SET state=?, reason=?, lead_email=?, company_domain=?, "
                    "last_event_id=COALESCE(?, last_event_id), paused_at_utc=?, updated_at_utc=? WHERE lead_id=?",
                    (target, reason, lead_email.lower() or row["lead_email"], company_domain or row["company_domain"],
                     event_id, paused_at, now, lead_id),
                )
        return target

    def find_unpaused_leads_with_replies(self, limit: int = 100) -> list[dict[str, Any]]:
        rows = self._all(
            "SELECT DISTINCT c.lead_id, c.lead_email, c.company_domain, e.event_id FROM lead_cadence_state c "
            "JOIN inbound_events e ON e.lead_id = c.lead_id WHERE c.state=? LIMIT ?",
            (CadenceState.ACTIVE_SEQUENCE.value, limit),
        )
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------ call briefs
    def save_brief(
        self, brief_id: str, booking_uid: str, lead_id: str, lead_email: str, deal_id: str | None,
        content_md: str, booking_json: str,
    ) -> tuple[dict[str, Any], bool]:
        with self.transaction() as conn:
            existing = conn.execute("SELECT * FROM call_briefs WHERE booking_uid=?", (booking_uid,)).fetchone()
            if existing:
                return dict(existing), False
            conn.execute(
                "INSERT INTO call_briefs (brief_id, booking_uid, lead_id, lead_email, deal_id, content_md, booking_json, "
                "created_at_utc) VALUES (?,?,?,?,?,?,?,?)",
                (brief_id, booking_uid, lead_id, lead_email.lower(), deal_id, content_md, booking_json, iso_now()),
            )
            row = conn.execute("SELECT * FROM call_briefs WHERE brief_id=?", (brief_id,)).fetchone()
        return dict(row), True

    def get_brief(self, brief_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM call_briefs WHERE brief_id=?", (brief_id,))
        return dict(row) if row else None

    def list_briefs(self, limit: int = 100) -> list[dict[str, Any]]:
        rows = self._all("SELECT * FROM call_briefs ORDER BY created_at_utc DESC LIMIT ?", (limit,))
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------ worker health
    def upsert_heartbeat(self, hb: WorkerHeartbeat) -> None:
        self._exec(
            "INSERT INTO worker_health (worker_name, status, last_heartbeat_utc, processed_count, crash_count, "
            "restart_count, backoff_seconds, last_error) VALUES (?,?,?,?,?,?,?,?) "
            "ON CONFLICT(worker_name) DO UPDATE SET status=excluded.status, last_heartbeat_utc=excluded.last_heartbeat_utc, "
            "processed_count=excluded.processed_count, crash_count=excluded.crash_count, "
            "restart_count=excluded.restart_count, backoff_seconds=excluded.backoff_seconds, "
            "last_error=excluded.last_error",
            (hb.worker_name, hb.status, iso(hb.last_heartbeat_utc), hb.processed_count, hb.crash_count,
             hb.restart_count, hb.backoff_seconds, hb.last_error),
        )

    def list_heartbeats(self) -> list[WorkerHeartbeat]:
        rows = self._all("SELECT * FROM worker_health ORDER BY worker_name")
        return [WorkerHeartbeat(**dict(r)) for r in rows]

    # ------------------------------------------------------------------ outbound events (outbox)
    def enqueue_outbound(
        self, event_type: str, payload: dict[str, Any], idempotency_key: str, signature: str = ""
    ) -> tuple[dict[str, Any], bool]:
        now = iso_now()
        with self.transaction() as conn:
            existing = conn.execute("SELECT * FROM outbound_events WHERE idempotency_key=?", (idempotency_key,)).fetchone()
            if existing:
                return dict(existing), False
            conn.execute(
                "INSERT INTO outbound_events (idempotency_key, event_type, payload_json, signature, status, attempts, "
                "created_at_utc, updated_at_utc) VALUES (?,?,?,?,?,?,?,?)",
                (idempotency_key, event_type, json.dumps(payload, sort_keys=True), signature, "QUEUED", 0, now, now),
            )
            row = conn.execute("SELECT * FROM outbound_events WHERE idempotency_key=?", (idempotency_key,)).fetchone()
        return dict(row), True

    def get_outbound(self, outbox_id: int) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM outbound_events WHERE outbox_id=?", (outbox_id,))
        return dict(row) if row else None

    def list_outbound(self, event_type: str | None = None, status: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        sql, params = "SELECT * FROM outbound_events WHERE 1=1", []
        if event_type:
            sql += " AND event_type=?"
            params.append(event_type)
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY outbox_id LIMIT ?"
        params.append(limit)
        return [dict(r) for r in self._all(sql, tuple(params))]

    def mark_outbound(self, outbox_id: int, status: str, error: str | None = None, signature: str | None = None) -> None:
        now = iso_now()
        self._exec(
            "UPDATE outbound_events SET status=?, last_error=?, attempts=attempts+1, updated_at_utc=?, "
            "signature=COALESCE(?, signature), delivered_at_utc=CASE WHEN ?='DELIVERED' THEN ? ELSE delivered_at_utc END "
            "WHERE outbox_id=?",
            (status, error, now, signature, status, now, outbox_id),
        )

    # ------------------------------------------------------------------ system config
    def get_config(self) -> SystemConfig:
        row = self._one("SELECT config_json FROM system_config WHERE id=1")
        if not row:
            return SystemConfig()
        return SystemConfig(**json.loads(row["config_json"]))

    def save_config(self, config: SystemConfig) -> SystemConfig:
        self._exec(
            "INSERT INTO system_config (id, config_json) VALUES (1, ?) "
            "ON CONFLICT(id) DO UPDATE SET config_json=excluded.config_json",
            (json.dumps(config.model_dump(mode="json")),),
        )
        return config

    # ------------------------------------------------------------------ stats
    def stats(self) -> dict[str, Any]:
        def by(table: str, col: str) -> dict[str, int]:
            return {r[col]: int(r["c"]) for r in self._all(f"SELECT {col}, COUNT(*) c FROM {table} GROUP BY {col}")}

        return {
            "inbound_events": by("inbound_events", "status"),
            "deal_packages": by("deal_packages", "status"),
            "lead_cadence_state": by("lead_cadence_state", "state"),
            "outbound_events": by("outbound_events", "status"),
            "call_briefs": int(self._one("SELECT COUNT(*) c FROM call_briefs")["c"]),
        }
