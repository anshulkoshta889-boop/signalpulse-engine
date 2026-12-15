"""1-Tap Telegram Interactive Co-Pilot (Milestone 2).

* Pure ``urllib.request`` Telegram Bot API client (no third-party SDK), long-polling *or* webhook updates.
* Rich Hot-Reply Deal Cards with a native 3-row ``InlineKeyboardMarkup``.
* Production guardrails: ``callback_data`` <= 64 bytes, ``answerCallbackQuery`` before any DB/webhook work,
  strict admin-only authorisation on every callback and message, ``ForceReply`` custom-edit flow, and the bot
  token scrubbed from every log line, exception message and worker heartbeat.
* Starts only when ``TELEGRAM_BOT_TOKEN`` **and** ``ADMIN_TELEGRAM_ID`` are set; otherwise it is a clean no-op so
  local runs and CI never fail.

Environment
-----------
``TELEGRAM_BOT_TOKEN``       bot token from @BotFather
``ADMIN_TELEGRAM_ID``        numeric Telegram user id allowed to operate the bot
``TELEGRAM_WEBHOOK_URL``     optional public HTTPS URL of ``POST /api/v1/telegram/webhook`` (webhook mode)
``TELEGRAM_WEBHOOK_SECRET``  optional secret token for webhook mode (generated automatically when omitted)
``TELEGRAM_POLL_TIMEOUT``    long-poll seconds per ``getUpdates`` call (default 2)
"""

import hmac
import html
import json
import logging
import os
import re
import secrets
import traceback
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Mapping

from signalpulse.events import EventBus
from signalpulse.m2_store import (
    CARD_CLOSED,
    CARD_FAILED,
    EDIT_AWAITING_CONFIRM,
    EDIT_AWAITING_TEXT,
    M2Store,
)
from signalpulse.models import DealAction, DealDraftPackage, DealState, DealStatus, InboundReplyEvent
from signalpulse.objection_council import HallucinationGuard
from signalpulse.storage import Storage
from signalpulse.worker_base import BaseWorker

if TYPE_CHECKING:  # pragma: no cover - typing only, avoids an import cycle with service.py
    from signalpulse.service import SignalPulseService

log = logging.getLogger("signalpulse.telegram")

API_BASE = "https://api.telegram.org"
MAX_CALLBACK_BYTES = 64
CALLBACK_PREFIX = "sp"
TELEGRAM_TEXT_LIMIT = 4096
CARD_BUDGET = 3900
HOT_THRESHOLD = 70.0
ALLOWED_UPDATES = ["message", "callback_query"]
EMPTY_KEYBOARD: dict[str, Any] = {"inline_keyboard": []}

ACTION_CODES = ("sendA", "sendB", "edit", "book", "regen", "mute", "cfm", "ovr", "cxl")
ACK_TEXT = {
    "sendA": "Sending Draft A...",
    "sendB": "Sending Draft B...",
    "edit": "Reply with your edited text",
    "book": "Injecting booking link...",
    "regen": "Regenerating drafts...",
    "mute": "Muting lead...",
    "cfm": "Confirming and sending...",
    "ovr": "Sending with guard override...",
    "cxl": "Edit cancelled",
}

TOKEN_RE = re.compile(r"\d{6,}:[A-Za-z0-9_-]{30,}")
_KNOWN_SECRETS: set[str] = set()
_SCRUBBED_LOGGERS = ("signalpulse.telegram", "signalpulse.workers", "signalpulse.supervisor", "signalpulse.events")


# --------------------------------------------------------------------------- secret scrubbing
def scrub_secrets(text: Any, *secrets_: str) -> str:
    """Replace every known secret (and anything shaped like a bot token) with a placeholder."""
    out = str(text)
    for secret in (*secrets_, *_KNOWN_SECRETS):
        if secret:
            out = out.replace(secret, "***")
    return TOKEN_RE.sub("<redacted-token>", out)


class TokenScrubFilter(logging.Filter):
    """Logging filter that scrubs the bot token from messages *and* formatted tracebacks."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            record.msg = scrub_secrets(record.getMessage())
            record.args = ()
            if record.exc_info:
                record.exc_text = scrub_secrets("".join(traceback.format_exception(*record.exc_info)).rstrip("\n"))
        except Exception:  # a logging filter must never break logging
            pass
        return True


def install_log_scrubber(token: str) -> None:
    """Register ``token`` and make sure the SignalPulse loggers carry the scrub filter (idempotent)."""
    if token:
        _KNOWN_SECRETS.add(token)
    for name in _SCRUBBED_LOGGERS:
        logger = logging.getLogger(name)
        if not any(isinstance(f, TokenScrubFilter) for f in logger.filters):
            logger.addFilter(TokenScrubFilter())


# --------------------------------------------------------------------------- configuration
@dataclass
class TelegramConfig:
    token: str = ""
    admin_id: str = ""
    webhook_url: str = ""
    webhook_secret: str = ""
    poll_timeout: int = 2
    api_base: str = API_BASE

    @property
    def enabled(self) -> bool:
        return bool(self.token.strip()) and bool(self.admin_id.strip().lstrip("-").isdigit())

    @property
    def mode(self) -> str:
        return "webhook" if self.webhook_url else "polling"

    @property
    def admin_chat_id(self) -> int:
        return int(self.admin_id.strip())

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "TelegramConfig":
        env = os.environ if env is None else env
        token = (env.get("TELEGRAM_BOT_TOKEN") or "").strip()
        admin = (env.get("ADMIN_TELEGRAM_ID") or "").strip()
        webhook_url = (env.get("TELEGRAM_WEBHOOK_URL") or "").strip()
        secret = (env.get("TELEGRAM_WEBHOOK_SECRET") or "").strip()
        if webhook_url and not secret:
            secret = secrets.token_urlsafe(32)  # webhook mode must always be authenticated
        try:
            poll = max(0, min(50, int(env.get("TELEGRAM_POLL_TIMEOUT", "2"))))
        except ValueError:
            poll = 2
        cfg = cls(token=token, admin_id=admin, webhook_url=webhook_url, webhook_secret=secret, poll_timeout=poll)
        if token and admin and not cfg.enabled:
            log.warning("ADMIN_TELEGRAM_ID must be a numeric Telegram user id; Telegram co-pilot disabled")
        return cfg


# --------------------------------------------------------------------------- Telegram client
class TelegramError(RuntimeError):
    """A Telegram API/network failure. The message is always already scrubbed of the bot token."""

    def __init__(self, message: str, error_code: int | None = None, retry_after: int | None = None):
        super().__init__(message)
        self.error_code = error_code
        self.retry_after = retry_after


Transport = Callable[[str, dict[str, Any], float], dict[str, Any]]


def urllib_telegram_transport(url: str, payload: dict[str, Any], timeout: float) -> dict[str, Any]:
    """Default transport: JSON POST with ``urllib.request``; returns the decoded Telegram envelope."""
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - fixed https Telegram host
            raw = resp.read()
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            return json.loads(raw)
        except ValueError:
            return {"ok": False, "error_code": exc.code, "description": f"HTTP {exc.code}"}
    return json.loads(raw)


class TelegramClient:
    """Minimal Bot API client. Every error surfaces as :class:`TelegramError` with the token scrubbed."""

    def __init__(self, token: str, transport: Transport | None = None, api_base: str = API_BASE, timeout: float = 10.0):
        self.token = token
        self.transport = transport or urllib_telegram_transport
        self.api_base = api_base.rstrip("/")
        self.timeout = timeout
        install_log_scrubber(token)

    def scrub(self, text: Any) -> str:
        return scrub_secrets(text, self.token)

    def call(self, method: str, params: dict[str, Any] | None = None, timeout: float | None = None) -> Any:
        url = f"{self.api_base}/bot{self.token}/{method}"
        payload = {k: v for k, v in (params or {}).items() if v is not None}
        try:
            data = self.transport(url, payload, timeout or self.timeout)
        except TelegramError:
            raise
        except Exception as exc:  # network, TLS, JSON decode ...
            raise TelegramError(self.scrub(f"{method} failed: {type(exc).__name__}: {exc}")) from None
        if not isinstance(data, dict) or not data.get("ok"):
            info = data if isinstance(data, dict) else {}
            retry = (info.get("parameters") or {}).get("retry_after")
            raise TelegramError(
                self.scrub(f"{method} rejected: {info.get('description', 'unknown error')}"),
                error_code=info.get("error_code"),
                retry_after=retry,
            )
        return data.get("result")

    # -- Bot API methods used by the co-pilot --------------------------------
    def send_message(
        self, chat_id: int | str, text: str, parse_mode: str | None = "HTML",
        reply_markup: dict[str, Any] | None = None, disable_web_page_preview: bool = True,
    ) -> dict[str, Any]:
        return self.call("sendMessage", {
            "chat_id": chat_id, "text": text, "parse_mode": parse_mode, "reply_markup": reply_markup,
            "disable_web_page_preview": disable_web_page_preview,
        })

    def edit_message_text(
        self, chat_id: int | str, message_id: int, text: str, parse_mode: str | None = "HTML",
        reply_markup: dict[str, Any] | None = None,
    ) -> Any:
        return self.call("editMessageText", {
            "chat_id": chat_id, "message_id": message_id, "text": text, "parse_mode": parse_mode,
            "reply_markup": reply_markup if reply_markup is not None else EMPTY_KEYBOARD,
            "disable_web_page_preview": True,
        })

    def answer_callback_query(self, callback_query_id: str, text: str | None = None, show_alert: bool = False) -> Any:
        return self.call("answerCallbackQuery", {
            "callback_query_id": callback_query_id, "text": text, "show_alert": show_alert or None,
        })

    def get_updates(self, offset: int | None = None, timeout: int = 0, allowed_updates: list[str] | None = None) -> list[dict[str, Any]]:
        result = self.call(
            "getUpdates",
            {"offset": offset, "timeout": timeout, "allowed_updates": allowed_updates},
            timeout=timeout + 10.0,
        )
        return list(result or [])

    def set_webhook(self, url: str, secret_token: str | None = None, allowed_updates: list[str] | None = None) -> Any:
        return self.call("setWebhook", {"url": url, "secret_token": secret_token, "allowed_updates": allowed_updates})

    def delete_webhook(self, drop_pending_updates: bool = False) -> Any:
        return self.call("deleteWebhook", {"drop_pending_updates": drop_pending_updates or None})


# --------------------------------------------------------------------------- callback_data helpers
def short_id(deal_id: str) -> str:
    """Compact deal reference that always keeps ``callback_data`` well under 64 bytes."""
    core = deal_id[5:] if deal_id.startswith("deal_") else deal_id
    if core and len(core.encode("utf-8")) <= 24 and re.fullmatch(r"[A-Za-z0-9_\-]+", core):
        return core
    import hashlib

    return "h" + hashlib.sha256(deal_id.encode("utf-8")).hexdigest()[:23]


def build_callback(action: str, deal_ref: str, max_bytes: int = MAX_CALLBACK_BYTES) -> str:
    """Build ``sp:<action>:<short_id>`` and enforce the Telegram 64-byte ``callback_data`` limit."""
    if action not in ACTION_CODES:
        raise ValueError(f"unknown callback action {action!r}")
    data = f"{CALLBACK_PREFIX}:{action}:{short_id(deal_ref)}"
    size = len(data.encode("utf-8"))
    if size > max_bytes:
        raise ValueError(f"callback_data is {size} bytes; Telegram allows {max_bytes}")
    return data


def parse_callback(data: str) -> tuple[str, str] | None:
    """Return ``(action, short_id)`` or ``None`` for anything that is not one of our callbacks."""
    if not isinstance(data, str) or len(data.encode("utf-8")) > MAX_CALLBACK_BYTES:
        return None
    parts = data.split(":")
    if len(parts) != 3 or parts[0] != CALLBACK_PREFIX or parts[1] not in ACTION_CODES:
        return None
    if not re.fullmatch(r"[A-Za-z0-9_\-]{1,48}", parts[2]):
        return None
    return parts[1], parts[2]


def build_keyboard(deal_id: str) -> dict[str, Any]:
    """The native 3-row inline keyboard attached to every Hot-Reply Deal Card."""
    def btn(label: str, action: str) -> dict[str, str]:
        return {"text": label, "callback_data": build_callback(action, deal_id)}

    return {"inline_keyboard": [
        [btn("✅ Send Draft A", "sendA"), btn("✅ Send Draft B", "sendB")],
        [btn("✏️ Custom Edit", "edit"), btn("📅 Inject Booking Link", "book")],
        [btn("🔄 Regenerate", "regen"), btn("🛑 Mute / Mark Lost", "mute")],
    ]}


def build_confirm_keyboard(deal_id: str, has_violations: bool) -> dict[str, Any]:
    def btn(label: str, action: str) -> dict[str, str]:
        return {"text": label, "callback_data": build_callback(action, deal_id)}

    first = btn("⚠️ Override Guard & Send", "ovr") if has_violations else btn("✅ Confirm & Send", "cfm")
    return {"inline_keyboard": [[first], [btn("✏️ Re-edit", "edit"), btn("❌ Cancel", "cxl")]]}


# --------------------------------------------------------------------------- card formatting
def _esc(value: Any) -> str:
    return html.escape(str(value if value is not None else ""), quote=False)


def _clip(text: str, limit: int) -> str:
    text = text.strip()
    return text if len(text) <= limit else text[: max(1, limit - 1)].rstrip() + "…"


_VELOCITY_RE = re.compile(r"hiring velocity:\s*(\w+)", re.IGNORECASE)


def hiring_velocity(summary: str) -> str:
    m = _VELOCITY_RE.search(summary or "")
    return m.group(1).lower() if m else "unknown"


def format_deal_card(
    pkg: DealDraftPackage, event: InboundReplyEvent | None = None, footer: str | None = None,
    max_len: int = CARD_BUDGET,
) -> str:
    """Render the HTML Hot-Reply Deal Card (always <= ``max_len`` characters, safely escaped)."""
    dossier = pkg.dossier
    name = (event.lead_name.strip() if event and event.lead_name.strip() else "") or pkg.lead_email or "Unknown prospect"
    role = (event.role_title.strip() if event and event.role_title.strip() else "") or "role n/a"
    company = dossier.company_name or dossier.company_domain
    stack = ", ".join(dossier.detected_tech_stack) or "unknown"
    velocity = hiring_velocity(dossier.open_roles_summary)
    reply_raw = " ".join((event.reply_text if event else "").split()) or "(no reply text)"
    title = "🔥 <b>HOT REPLY</b>" if pkg.intent_score >= HOT_THRESHOLD else "📬 <b>NEW REPLY</b>"
    guard = (
        "🛡 Guard: ✅ both drafts verified"
        if pkg.hallucination_check_passed
        else f"🛡 Guard: ⚠️ {len(pkg.guard_violations)} issue(s), use ✏️ Custom Edit"
    )
    regens = sum(1 for line in pkg.council_log if line.startswith("regen:"))

    def render(limit: int) -> str:
        parts = [
            f"{title} · Intent <b>{pkg.intent_score:.0f}/100</b> · <i>{_esc(pkg.deal_state.value)}</i>",
            "",
            f"👤 <b>{_esc(name)}</b> · {_esc(role)}",
            f"🏢 <b>{_esc(company)}</b> ({_esc(dossier.company_domain)}) · {_esc(dossier.employee_band)} employees",
            f"🧰 Stack: {_esc(stack)}",
            f"📈 Hiring velocity: <b>{_esc(velocity)}</b> · urgency {dossier.urgency_score:.0f}/100",
            "",
            "💬 <b>Their reply</b>",
            f"<i>{_esc(_clip(reply_raw, min(280, limit)))}</i>",
            "",
            "✍️ <b>Draft A · Direct</b>",
            _esc(_clip(pkg.draft_a_direct, limit)),
            "",
            "✍️ <b>Draft B · Consultative</b>",
            _esc(_clip(pkg.draft_b_consultative, limit)),
            "",
            guard + (f" · 🔄 regenerated ×{regens}" if regens else ""),
            f"🆔 <code>{_esc(pkg.deal_id)}</code>",
        ]
        if footer:
            parts += ["", footer]
        return "\n".join(parts)

    limit = 2000
    text = render(limit)
    while len(text) > max_len and limit > 40:
        limit = int(limit * 0.8)
        text = render(limit)
    return text[:TELEGRAM_TEXT_LIMIT]


# --------------------------------------------------------------------------- the bot
class BotError(RuntimeError):
    """Scrubbed wrapper so crash accounting never records the bot token."""


def _service_error() -> type[Exception]:
    from signalpulse.service import ServiceError

    return ServiceError


class TelegramCoPilotBot(BaseWorker):
    """Supervised worker: pushes Deal Cards to the admin and turns taps into approved sends."""

    name = "telegram_copilot"

    def __init__(
        self,
        service: "SignalPulseService",
        config: TelegramConfig | None = None,
        client: Any | None = None,
        **kwargs: Any,
    ):
        super().__init__(service.storage, service.bus, **kwargs)
        self.service = service
        self.config = config or TelegramConfig()
        self.m2: M2Store = service.m2
        self.client = client
        if self.client is None and self.config.enabled:
            self.client = TelegramClient(self.config.token, api_base=self.config.api_base)
        if self.config.token:
            install_log_scrubber(self.config.token)
        self._transport_ready = False
        self.unauthorized_count = 0
        self.actions_handled = 0
        self.last_telegram_error: str | None = None

    # ------------------------------------------------------------------ state
    @property
    def enabled(self) -> bool:
        return self.config.enabled and self.client is not None

    @property
    def mode(self) -> str:
        return self.config.mode

    def status_view(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "mode": self.mode if self.enabled else "disabled",
            "token_configured": bool(self.config.token),
            "admin_configured": bool(self.config.admin_id),
            "webhook_url": self.config.webhook_url or None,
            "cards_sent": self.m2.count_cards("SENT") if self.enabled else 0,
            "unauthorized_attempts": self.unauthorized_count,
            "actions_handled": self.actions_handled,
            "last_error": self.last_telegram_error,
        }

    def _scrub(self, value: Any) -> str:
        return scrub_secrets(value, self.config.token)

    def snapshot(self):  # heartbeats are persisted and exposed over the API: never leak the token
        hb = super().snapshot()
        if hb.last_error:
            hb.last_error = self._scrub(hb.last_error)
        return hb

    # ------------------------------------------------------------------ worker loop
    def run_once(self) -> int:
        if not self.enabled:
            return 0
        try:
            return self._run_once()
        except Exception as exc:
            self.last_telegram_error = self._scrub(f"{type(exc).__name__}: {exc}")
            raise BotError(self.last_telegram_error) from None

    def _run_once(self) -> int:
        self._ensure_transport()
        done = self.push_new_cards()
        if self.mode == "polling":
            done += self.poll_updates()
        return done

    def _ensure_transport(self) -> None:
        if self._transport_ready:
            return
        if self.config.webhook_url:
            self.client.set_webhook(self.config.webhook_url, self.config.webhook_secret, ALLOWED_UPDATES)
        else:
            self.client.delete_webhook()
        self._transport_ready = True

    # ------------------------------------------------------------------ outbound cards
    def push_new_cards(self, limit: int = 10) -> int:
        sent = 0
        for deal_id in self.m2.uncarded_pending_deals(limit):
            if self.send_card(deal_id):
                sent += 1
        return sent

    def send_card(self, deal_id: str) -> bool:
        """Send (once) the Deal Card for a pending deal. Safe to call concurrently."""
        chat_id = self.config.admin_chat_id
        if not self.m2.claim_card(deal_id, str(chat_id)):
            return False
        pkg = self.storage.get_deal(deal_id)
        if pkg is None or pkg.status != DealStatus.PENDING_APPROVAL:
            self.m2.set_card_status(deal_id, CARD_CLOSED)
            return False
        event = self.storage.get_event_model(pkg.event_id)
        try:
            msg = self.client.send_message(
                chat_id, format_deal_card(pkg, event), parse_mode="HTML", reply_markup=build_keyboard(deal_id)
            )
        except TelegramError as exc:
            if exc.error_code in (400, 403):  # permanent: bad request / bot blocked; do not retry forever
                self.m2.set_card_status(deal_id, CARD_FAILED)
                log.error("telegram card for %s permanently failed: %s", deal_id, exc)
                return False
            self.m2.release_card(deal_id)
            raise
        except Exception:
            self.m2.release_card(deal_id)
            raise
        self.m2.finish_card(deal_id, (msg or {}).get("message_id"))
        self.bus.publish("telegram.card_sent", {"deal_id": deal_id, "chat_id": chat_id})
        return True

    # ------------------------------------------------------------------ inbound: polling + webhook
    def poll_updates(self) -> int:
        offset_raw = self.m2.kv_get("update_offset")
        offset = int(offset_raw) if offset_raw and offset_raw.lstrip("-").isdigit() else None
        updates = self.client.get_updates(offset, self.config.poll_timeout, ALLOWED_UPDATES)
        handled = 0
        for update in updates:
            try:
                self.handle_update(update)
                handled += 1
            except Exception as exc:  # one poisoned update must not stall the queue
                log.error("telegram update %s failed: %s", update.get("update_id"), self._scrub(exc))
            uid = update.get("update_id")
            if isinstance(uid, int):
                self.m2.kv_set("update_offset", str(uid + 1))
        return handled

    def verify_webhook_secret(self, header_value: str | None) -> bool:
        expected = self.config.webhook_secret
        return bool(expected) and bool(header_value) and hmac.compare_digest(expected, header_value or "")

    def handle_update(self, update: Mapping[str, Any]) -> str:
        """Entry point for both polling and webhook updates. Returns a short outcome label."""
        if not self.enabled:
            return "disabled"
        if isinstance(update.get("callback_query"), dict):
            return self.handle_callback(update["callback_query"])
        if isinstance(update.get("message"), dict):
            return self.handle_message(update["message"])
        return "ignored:unsupported"

    # ------------------------------------------------------------------ authorisation
    def _is_admin(self, from_user: Mapping[str, Any] | None) -> bool:
        if not from_user or from_user.get("is_bot"):
            return False
        return str(from_user.get("id")) == str(self.config.admin_id).strip()

    def _reject(self, kind: str, from_user: Mapping[str, Any] | None) -> str:
        self.unauthorized_count += 1
        uid = (from_user or {}).get("id")
        log.warning("ignored unauthorized telegram %s from user id %s", kind, uid)
        self.bus.publish("telegram.unauthorized", {"kind": kind, "user_id": uid})
        return "ignored:unauthorized"

    # ------------------------------------------------------------------ callbacks
    def handle_callback(self, cq: Mapping[str, Any]) -> str:
        from_user = cq.get("from") or {}
        if not self._is_admin(from_user):
            return self._reject("callback", from_user)
        parsed = parse_callback(cq.get("data") or "")
        # Acknowledge FIRST (pure string work above, no DB/webhook yet) so the button spinner stops within ms.
        self._ack(cq.get("id"), ACK_TEXT[parsed[0]] if parsed else "Unknown action")
        if parsed is None:
            return "callback:invalid"
        action, ref = parsed
        message = cq.get("message") or {}
        chat_id = (message.get("chat") or {}).get("id", self.config.admin_chat_id)
        deal_id = self.resolve_deal_id(ref)
        if deal_id is None:
            self._say(chat_id, "⚠️ That deal no longer exists.")
            return f"callback:{action}:deal_not_found"
        self.actions_handled += 1
        self.bus.publish("telegram.action", {"deal_id": deal_id, "action": action})
        if action in ("sendA", "sendB", "book", "mute"):
            return self._simple_action(chat_id, deal_id, action)
        if action == "regen":
            return self._regenerate(chat_id, deal_id)
        if action == "edit":
            return self._begin_edit(chat_id, deal_id)
        if action in ("cfm", "ovr"):
            return self._confirm_edit(chat_id, message.get("message_id"), deal_id, override=action == "ovr")
        return self._cancel_edit(chat_id, message.get("message_id"), deal_id)

    def _ack(self, callback_query_id: str | None, text: str) -> None:
        if not callback_query_id:
            return
        try:
            self.client.answer_callback_query(callback_query_id, text)
        except TelegramError as exc:  # e.g. "query is too old": still perform the action
            self.last_telegram_error = str(exc)
            log.warning("answerCallbackQuery failed: %s", exc)

    def resolve_deal_id(self, ref: str) -> str | None:
        for candidate in (f"deal_{ref}", ref):
            if self.storage.get_deal(candidate) is not None:
                return candidate
        for pkg in self.storage.list_deals(None, 1000):
            if short_id(pkg.deal_id) == ref:
                return pkg.deal_id
        return None

    # ------------------------------------------------------------------ actions
    def _apply(self, deal_id: str, action: DealAction, body: str | None = None, override: bool = False):
        """Run ``apply_action``; returns ``(result, None)`` or ``(None, error_text)``."""
        try:
            return self.service.apply_action(deal_id, action, body, override), None
        except _service_error() as exc:
            return None, self._format_service_error(exc)

    @staticmethod
    def _format_service_error(exc: Exception) -> str:
        detail = getattr(exc, "detail", str(exc))
        if isinstance(detail, dict):
            message = str(detail.get("message", "request rejected"))
            violations = detail.get("violations") or []
            if violations:
                message += ":\n" + "\n".join(f"• {v}" for v in violations[:6])
            return message
        return str(detail)

    def _simple_action(self, chat_id: int, deal_id: str, action: str) -> str:
        mapping = {
            "sendA": (DealAction.approve_a, "✅ <b>Draft A approved</b>"),
            "sendB": (DealAction.approve_b, "✅ <b>Draft B approved</b>"),
            "book": (DealAction.inject_booking, "📅 <b>Booking link injected and approved</b>"),
            "mute": (DealAction.mute, "🛑 <b>Muted / marked lost</b> · cadence stopped"),
        }
        deal_action, headline = mapping[action]
        result, error = self._apply(deal_id, deal_action)
        if error is not None:
            self._say(chat_id, f"⚠️ {_esc(error)}")
            self._refresh_closed_card(deal_id)
            return f"callback:{action}:error"
        emitted = (result or {}).get("emitted")
        suffix = f" → RelayGuard ({_esc(emitted['delivery_status'])})" if emitted else ""
        self._finalize_card(deal_id, headline + suffix)
        self.m2.clear_pending_edit(str(chat_id), deal_id)
        return f"callback:{action}:ok"

    def _regenerate(self, chat_id: int, deal_id: str) -> str:
        try:
            pkg = self.service.regenerate_deal(deal_id)
        except _service_error() as exc:
            self._say(chat_id, f"⚠️ {_esc(self._format_service_error(exc))}")
            self._refresh_closed_card(deal_id)
            return "callback:regen:error"
        unchanged = bool(pkg.council_log) and pkg.council_log[-1].endswith(":unchanged")
        note = "🔄 No alternative angle available, drafts unchanged" if unchanged else "🔄 <b>Drafts regenerated</b>"
        card = self.m2.get_card(deal_id)
        if card and card.get("message_id"):
            event = self.storage.get_event_model(pkg.event_id)
            self._edit(int(card["chat_id"]), int(card["message_id"]),
                       format_deal_card(pkg, event, footer=note), build_keyboard(deal_id))
        else:
            self._say(chat_id, note)
        return "callback:regen:unchanged" if unchanged else "callback:regen:ok"

    # ------------------------------------------------------------------ ForceReply custom edit
    def _begin_edit(self, chat_id: int, deal_id: str) -> str:
        pkg = self.storage.get_deal(deal_id)
        if pkg is None or pkg.status != DealStatus.PENDING_APPROVAL:
            self._say(chat_id, "⚠️ That deal was already actioned.")
            self._refresh_closed_card(deal_id)
            return "callback:edit:error"
        prompt = self.client.send_message(
            chat_id,
            f"✏️ <b>Custom edit</b> for <code>{_esc(deal_id)}</code>\n"
            "Reply to this message with the exact email body you want to send. "
            "I will show a preview first; nothing is sent until you confirm.",
            parse_mode="HTML",
            reply_markup={"force_reply": True, "selective": True, "input_field_placeholder": "Type the final email body"},
        )
        self.m2.set_pending_edit(str(chat_id), deal_id, EDIT_AWAITING_TEXT, (prompt or {}).get("message_id"), None)
        return "callback:edit:awaiting_text"

    def _preview_edit(self, chat_id: int, text: str) -> str:
        pending = self.m2.get_pending_edit(str(chat_id))
        deal_id = pending["deal_id"]
        pkg = self.storage.get_deal(deal_id)
        event = self.storage.get_event_model(pkg.event_id) if pkg else None
        if pkg is None or event is None or pkg.status != DealStatus.PENDING_APPROVAL:
            self.m2.clear_pending_edit(str(chat_id))
            self._say(chat_id, "⚠️ That deal was already actioned; edit discarded.")
            return "message:edit_discarded"
        violations = HallucinationGuard(self.storage.get_config()).verify(
            text, event, pkg.dossier, tuple(pkg.referred_emails)
        )
        self.m2.set_pending_edit(str(chat_id), deal_id, EDIT_AWAITING_CONFIRM, None, text)
        if violations:
            guard_line = "🛡 Guard: ⚠️ issues found:\n" + "\n".join(f"• {_esc(v)}" for v in violations[:6])
        else:
            guard_line = "🛡 Guard: ✅ clean"
        preview = f"📝 <b>Review your edit</b>\n\n{_esc(_clip(text, 3000))}\n\n{guard_line}"
        self.client.send_message(
            chat_id, preview[:TELEGRAM_TEXT_LIMIT], parse_mode="HTML",
            reply_markup=build_confirm_keyboard(deal_id, bool(violations)),
        )
        return "message:edit_preview"

    def _confirm_edit(self, chat_id: int, preview_message_id: int | None, deal_id: str, override: bool) -> str:
        pending = self.m2.get_pending_edit(str(chat_id))
        if (
            not pending or pending["deal_id"] != deal_id or pending["stage"] != EDIT_AWAITING_CONFIRM
            or not pending.get("draft_body")
        ):
            self._say(chat_id, "⚠️ There is no edited draft waiting for confirmation.")
            return "callback:cfm:no_pending_edit"
        result, error = self._apply(deal_id, DealAction.custom_edit, pending["draft_body"], override)
        if error is not None:
            self._say(chat_id, f"⚠️ {_esc(error)}")
            self._refresh_closed_card(deal_id)
            return "callback:cfm:error"
        self.m2.clear_pending_edit(str(chat_id), deal_id)
        emitted = (result or {}).get("emitted")
        suffix = f" → RelayGuard ({_esc(emitted['delivery_status'])})" if emitted else ""
        headline = "✏️ <b>Custom edit sent</b>" + suffix
        self._finalize_card(deal_id, headline)
        if preview_message_id:
            self._edit(chat_id, preview_message_id, headline, EMPTY_KEYBOARD)
        return "callback:cfm:ok"

    def _cancel_edit(self, chat_id: int, preview_message_id: int | None, deal_id: str) -> str:
        self.m2.clear_pending_edit(str(chat_id), deal_id)
        if preview_message_id:
            self._edit(chat_id, preview_message_id, "❌ Edit cancelled. The original card is unchanged.", EMPTY_KEYBOARD)
        return "callback:cxl:ok"

    # ------------------------------------------------------------------ messages
    def handle_message(self, msg: Mapping[str, Any]) -> str:
        from_user = msg.get("from") or {}
        if not self._is_admin(from_user):
            return self._reject("message", from_user)
        chat_id = (msg.get("chat") or {}).get("id", self.config.admin_chat_id)
        text = (msg.get("text") or "").strip()
        if not text:
            return "message:ignored_empty"
        if text.startswith("/"):
            return self._command(chat_id, text)
        pending = self.m2.get_pending_edit(str(chat_id))
        if pending and pending["stage"] in (EDIT_AWAITING_TEXT, EDIT_AWAITING_CONFIRM):
            return self._preview_edit(chat_id, text)
        self._say(chat_id, "ℹ️ No edit in progress. Tap ✏️ Custom Edit on a deal card, or send /help.")
        return "message:no_pending_edit"

    def _command(self, chat_id: int, text: str) -> str:
        cmd = text.split()[0].split("@")[0].lower()
        if cmd in ("/start", "/help"):
            self._say(chat_id, (
                "🤖 <b>SignalPulse Co-Pilot</b>\n"
                "Hot replies arrive as deal cards. Tap a button to send Draft A or B, inject your booking link, "
                "edit by hand (ForceReply), regenerate, or mute the lead.\n\n"
                "/pending: list deals awaiting approval\n/cancel: cancel an edit in progress"
            ))
            return "command:help"
        if cmd == "/pending":
            deals = self.storage.list_deals(DealStatus.PENDING_APPROVAL.value, 10)
            if not deals:
                self._say(chat_id, "✅ Nothing is waiting for approval.")
            else:
                lines = [f"• <code>{_esc(d.deal_id)}</code> · {_esc(d.deal_state.value)} · {d.intent_score:.0f}/100"
                         for d in deals]
                self._say(chat_id, f"⏳ <b>{len(deals)} pending</b>\n" + "\n".join(lines))
            return "command:pending"
        if cmd == "/cancel":
            self.m2.clear_pending_edit(str(chat_id))
            self._say(chat_id, "❌ Edit cancelled.")
            return "command:cancel"
        self._say(chat_id, "Unknown command. Send /help.")
        return "command:unknown"

    # ------------------------------------------------------------------ message plumbing
    def _say(self, chat_id: int | str, text: str) -> None:
        try:
            self.client.send_message(chat_id, text[:TELEGRAM_TEXT_LIMIT], parse_mode="HTML")
        except TelegramError as exc:
            self.last_telegram_error = str(exc)
            log.warning("telegram sendMessage failed: %s", exc)

    def _edit(self, chat_id: int | str, message_id: int, text: str, markup: dict[str, Any] | None) -> None:
        try:
            self.client.edit_message_text(chat_id, message_id, text[:TELEGRAM_TEXT_LIMIT], "HTML", markup)
        except TelegramError as exc:  # "message is not modified" and friends are harmless
            log.info("telegram editMessageText skipped: %s", exc)

    def _finalize_card(self, deal_id: str, footer: str) -> None:
        card = self.m2.get_card(deal_id)
        pkg = self.storage.get_deal(deal_id)
        if not card or not card.get("message_id") or pkg is None:
            return
        event = self.storage.get_event_model(pkg.event_id)
        self._edit(int(card["chat_id"]), int(card["message_id"]), format_deal_card(pkg, event, footer=footer), EMPTY_KEYBOARD)
        self.m2.set_card_status(deal_id, CARD_CLOSED)

    def _refresh_closed_card(self, deal_id: str) -> None:
        """If a stale card is tapped after the deal was actioned elsewhere, strip its buttons."""
        pkg = self.storage.get_deal(deal_id)
        if pkg is not None and pkg.status != DealStatus.PENDING_APPROVAL:
            self._finalize_card(deal_id, f"ℹ️ Already <b>{_esc(pkg.status.value)}</b>")
