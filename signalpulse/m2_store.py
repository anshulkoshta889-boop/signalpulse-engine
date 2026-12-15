"""Milestone 2 ledger extension (Telegram co-pilot state + RelayGuard bridge dead-letter queue).

Everything here lives in *new* tables created with ``CREATE TABLE IF NOT EXISTS`` inside the same SQLite WAL
database the Milestone 1 :class:`~signalpulse.storage.Storage` already owns. No Milestone 1 table, column,
method or schema is touched, so existing ledgers upgrade in place.
"""

from datetime import datetime, timedelta, timezone
from typing import Any

from signalpulse.storage import Storage, iso, iso_now

SCHEMA = """
CREATE TABLE IF NOT EXISTS telegram_cards (
    deal_id TEXT PRIMARY KEY,
    chat_id TEXT NOT NULL,
    message_id INTEGER,
    status TEXT NOT NULL DEFAULT 'SENDING',
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS telegram_kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS telegram_pending_edits (
    chat_id TEXT PRIMARY KEY,
    deal_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    prompt_message_id INTEGER,
    draft_body TEXT,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS bridge_dead_letters (
    dlq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    direction TEXT NOT NULL,
    source_key TEXT NOT NULL UNIQUE,
    outbox_id INTEGER,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    last_error TEXT,
    dlq_attempts INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'PENDING',
    next_retry_at_utc TEXT,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dlq_status ON bridge_dead_letters(status, next_retry_at_utc);
"""

CARD_SENDING = "SENDING"
CARD_SENT = "SENT"
CARD_FAILED = "FAILED"
CARD_CLOSED = "CLOSED"

DLQ_PENDING = "PENDING"
DLQ_REDRIVEN = "REDRIVEN"
DLQ_RESOLVED = "RESOLVED"
DLQ_EXHAUSTED = "EXHAUSTED"

EDIT_AWAITING_TEXT = "AWAITING_TEXT"
EDIT_AWAITING_CONFIRM = "AWAITING_CONFIRM"


class M2Store:
    """Thin, thread-safe helper over the shared :class:`Storage` connection."""

    def __init__(self, storage: Storage):
        self.storage = storage
        with storage._lock:  # noqa: SLF001 - same package, shares the guarded connection
            storage._conn.executescript(SCHEMA)  # noqa: SLF001

    # ------------------------------------------------------------------ telegram cards
    def claim_card(self, deal_id: str, chat_id: str) -> bool:
        """Reserve the right to send the card for ``deal_id``; exactly one caller wins."""
        now = iso_now()
        n = self.storage._exec(  # noqa: SLF001
            "INSERT OR IGNORE INTO telegram_cards (deal_id, chat_id, status, created_at_utc, updated_at_utc) "
            "VALUES (?,?,?,?,?)",
            (deal_id, str(chat_id), CARD_SENDING, now, now),
        )
        return n == 1

    def finish_card(self, deal_id: str, message_id: int | None) -> None:
        self.storage._exec(  # noqa: SLF001
            "UPDATE telegram_cards SET message_id=?, status=?, updated_at_utc=? WHERE deal_id=?",
            (message_id, CARD_SENT, iso_now(), deal_id),
        )

    def set_card_status(self, deal_id: str, status: str) -> None:
        self.storage._exec(  # noqa: SLF001
            "UPDATE telegram_cards SET status=?, updated_at_utc=? WHERE deal_id=?", (status, iso_now(), deal_id)
        )

    def release_card(self, deal_id: str) -> None:
        """Forget a card that never reached Telegram so it is retried."""
        self.storage._exec(  # noqa: SLF001
            "DELETE FROM telegram_cards WHERE deal_id=? AND status=?", (deal_id, CARD_SENDING)
        )

    def get_card(self, deal_id: str) -> dict[str, Any] | None:
        row = self.storage._one("SELECT * FROM telegram_cards WHERE deal_id=?", (deal_id,))  # noqa: SLF001
        return dict(row) if row else None

    def count_cards(self, status: str | None = None) -> int:
        if status:
            row = self.storage._one("SELECT COUNT(*) c FROM telegram_cards WHERE status=?", (status,))  # noqa: SLF001
        else:
            row = self.storage._one("SELECT COUNT(*) c FROM telegram_cards")  # noqa: SLF001
        return int(row["c"])

    def uncarded_pending_deals(self, limit: int = 10) -> list[str]:
        """Pending deals that have no Telegram card yet (demo ``.invalid`` leads are never carded)."""
        rows = self.storage._all(  # noqa: SLF001
            "SELECT d.deal_id FROM deal_packages d LEFT JOIN telegram_cards c ON c.deal_id = d.deal_id "
            "WHERE d.status='PENDING_APPROVAL' AND c.deal_id IS NULL AND d.lead_email NOT LIKE '%.invalid' "
            "ORDER BY d.created_at_utc, d.rowid LIMIT ?",
            (limit,),
        )
        return [r["deal_id"] for r in rows]

    # ------------------------------------------------------------------ key/value (update offset ...)
    def kv_get(self, key: str, default: str | None = None) -> str | None:
        row = self.storage._one("SELECT value FROM telegram_kv WHERE key=?", (key,))  # noqa: SLF001
        return row["value"] if row else default

    def kv_set(self, key: str, value: str) -> None:
        self.storage._exec(  # noqa: SLF001
            "INSERT INTO telegram_kv (key, value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    # ------------------------------------------------------------------ ForceReply custom-edit state
    def set_pending_edit(
        self, chat_id: str, deal_id: str, stage: str, prompt_message_id: int | None = None,
        draft_body: str | None = None,
    ) -> None:
        now = iso_now()
        self.storage._exec(  # noqa: SLF001
            "INSERT INTO telegram_pending_edits (chat_id, deal_id, stage, prompt_message_id, draft_body, "
            "created_at_utc, updated_at_utc) VALUES (?,?,?,?,?,?,?) "
            "ON CONFLICT(chat_id) DO UPDATE SET deal_id=excluded.deal_id, stage=excluded.stage, "
            "prompt_message_id=COALESCE(excluded.prompt_message_id, telegram_pending_edits.prompt_message_id), "
            "draft_body=excluded.draft_body, updated_at_utc=excluded.updated_at_utc",
            (str(chat_id), deal_id, stage, prompt_message_id, draft_body, now, now),
        )

    def get_pending_edit(self, chat_id: str) -> dict[str, Any] | None:
        row = self.storage._one("SELECT * FROM telegram_pending_edits WHERE chat_id=?", (str(chat_id),))  # noqa: SLF001
        return dict(row) if row else None

    def clear_pending_edit(self, chat_id: str, deal_id: str | None = None) -> None:
        if deal_id is None:
            self.storage._exec("DELETE FROM telegram_pending_edits WHERE chat_id=?", (str(chat_id),))  # noqa: SLF001
        else:
            self.storage._exec(  # noqa: SLF001
                "DELETE FROM telegram_pending_edits WHERE chat_id=? AND deal_id=?", (str(chat_id), deal_id)
            )

    # ------------------------------------------------------------------ outbox views
    def outbox_counts(self) -> dict[str, dict[str, int]]:
        rows = self.storage._all(  # noqa: SLF001
            "SELECT event_type, status, COUNT(*) c FROM outbound_events GROUP BY event_type, status"
        )
        by_status: dict[str, int] = {}
        by_type: dict[str, int] = {}
        for r in rows:
            by_status[r["status"]] = by_status.get(r["status"], 0) + int(r["c"])
            by_type[r["event_type"]] = by_type.get(r["event_type"], 0) + int(r["c"])
        return {"by_status": by_status, "by_type": by_type}

    def last_delivered_at(self) -> str | None:
        row = self.storage._one("SELECT MAX(delivered_at_utc) m FROM outbound_events")  # noqa: SLF001
        return row["m"] if row and row["m"] else None

    def last_outbound_error(self) -> str | None:
        row = self.storage._one(  # noqa: SLF001
            "SELECT last_error FROM outbound_events WHERE status IN ('FAILED','DEAD') AND last_error IS NOT NULL "
            "ORDER BY updated_at_utc DESC, outbox_id DESC LIMIT 1"
        )
        return row["last_error"] if row else None

    def requeue_outbound(self, outbox_id: int) -> bool:
        """Reset an outbox row to QUEUED with a fresh attempt budget."""
        n = self.storage._exec(  # noqa: SLF001
            "UPDATE outbound_events SET status='QUEUED', attempts=0, last_error=NULL, updated_at_utc=? "
            "WHERE outbox_id=? AND status IN ('DEAD','FAILED')",
            (iso_now(), outbox_id),
        )
        return n == 1

    # ------------------------------------------------------------------ dead-letter queue
    @staticmethod
    def _next_retry(base_delay_s: float, attempts: int, cap_s: float = 900.0) -> str:
        delay = min(cap_s, base_delay_s * (2 ** max(0, attempts)))
        return iso(datetime.now(timezone.utc) + timedelta(seconds=delay))

    def dlq_get(self, dlq_id: int) -> dict[str, Any] | None:
        row = self.storage._one("SELECT * FROM bridge_dead_letters WHERE dlq_id=?", (dlq_id,))  # noqa: SLF001
        return dict(row) if row else None

    def dlq_get_by_key(self, source_key: str) -> dict[str, Any] | None:
        row = self.storage._one("SELECT * FROM bridge_dead_letters WHERE source_key=?", (source_key,))  # noqa: SLF001
        return dict(row) if row else None

    def dlq_list(self, status: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        if status:
            rows = self.storage._all(  # noqa: SLF001
                "SELECT * FROM bridge_dead_letters WHERE status=? ORDER BY dlq_id DESC LIMIT ?", (status, limit)
            )
        else:
            rows = self.storage._all("SELECT * FROM bridge_dead_letters ORDER BY dlq_id DESC LIMIT ?", (limit,))  # noqa: SLF001
        return [dict(r) for r in rows]

    def dlq_counts(self) -> dict[str, int]:
        rows = self.storage._all("SELECT status, COUNT(*) c FROM bridge_dead_letters GROUP BY status")  # noqa: SLF001
        return {r["status"]: int(r["c"]) for r in rows}

    def dlq_record(
        self, direction: str, source_key: str, outbox_id: int | None, event_type: str, payload_json: str,
        error: str | None, base_delay_s: float, max_redrive: int,
    ) -> tuple[dict[str, Any], str]:
        """Add a dead letter, or bump an existing one that died again after a redrive.

        Returns ``(row, action)`` where action is ``added``, ``bumped`` or ``tracked`` (already known, untouched).
        """
        now = iso_now()
        with self.storage.transaction() as conn:
            existing = conn.execute("SELECT * FROM bridge_dead_letters WHERE source_key=?", (source_key,)).fetchone()
            if existing is None:
                conn.execute(
                    "INSERT INTO bridge_dead_letters (direction, source_key, outbox_id, event_type, payload_json, "
                    "last_error, dlq_attempts, status, next_retry_at_utc, created_at_utc, updated_at_utc) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (direction, source_key, outbox_id, event_type, payload_json, error, 0, DLQ_PENDING,
                     self._next_retry(base_delay_s, 0) if direction == "outbound" else None, now, now),
                )
                row = conn.execute("SELECT * FROM bridge_dead_letters WHERE source_key=?", (source_key,)).fetchone()
                return dict(row), "added"
            if existing["status"] in (DLQ_REDRIVEN, DLQ_RESOLVED):
                attempts = int(existing["dlq_attempts"]) + 1
                exhausted = attempts >= max_redrive
                conn.execute(
                    "UPDATE bridge_dead_letters SET dlq_attempts=?, status=?, last_error=?, next_retry_at_utc=?, "
                    "updated_at_utc=? WHERE dlq_id=?",
                    (attempts, DLQ_EXHAUSTED if exhausted else DLQ_PENDING, error,
                     None if exhausted else self._next_retry(base_delay_s, attempts), now, existing["dlq_id"]),
                )
                row = conn.execute("SELECT * FROM bridge_dead_letters WHERE dlq_id=?", (existing["dlq_id"],)).fetchone()
                return dict(row), "bumped"
            return dict(existing), "tracked"

    def dlq_due(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self.storage._all(  # noqa: SLF001
            "SELECT * FROM bridge_dead_letters WHERE status=? AND direction='outbound' "
            "AND next_retry_at_utc IS NOT NULL AND next_retry_at_utc <= ? ORDER BY dlq_id LIMIT ?",
            (DLQ_PENDING, iso_now(), limit),
        )
        return [dict(r) for r in rows]

    def dlq_redrive_outbound(self, dlq_id: int, outbox_id: int) -> bool:
        """Atomically requeue the outbox row and mark the dead letter REDRIVEN."""
        now = iso_now()
        with self.storage.transaction() as conn:
            moved = conn.execute(
                "UPDATE outbound_events SET status='QUEUED', attempts=0, last_error=NULL, updated_at_utc=? "
                "WHERE outbox_id=? AND status IN ('DEAD','FAILED')",
                (now, outbox_id),
            ).rowcount
            conn.execute(
                "UPDATE bridge_dead_letters SET status=?, next_retry_at_utc=NULL, updated_at_utc=? WHERE dlq_id=?",
                (DLQ_REDRIVEN if moved else DLQ_RESOLVED, now, dlq_id),
            )
        return moved == 1

    def dlq_set_status(self, dlq_id: int, status: str) -> None:
        self.storage._exec(  # noqa: SLF001
            "UPDATE bridge_dead_letters SET status=?, updated_at_utc=? WHERE dlq_id=?", (status, iso_now(), dlq_id)
        )

    def dlq_redriven_with_outbox(self) -> list[dict[str, Any]]:
        rows = self.storage._all(  # noqa: SLF001
            "SELECT d.dlq_id, d.outbox_id, o.status AS outbox_status FROM bridge_dead_letters d "
            "JOIN outbound_events o ON o.outbox_id = d.outbox_id WHERE d.status=?",
            (DLQ_REDRIVEN,),
        )
        return [dict(r) for r in rows]
