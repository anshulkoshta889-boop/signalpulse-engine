"""Milestone 2 tests: Telegram co-pilot, RelayGuard bridge, Redis Streams, dead-letter queue, new endpoints.

Fully offline and self-contained (own fixtures, fake Telegram client, fake Redis, fake RelayGuard transport).
"""

import json
import logging

import pytest
from fastapi.testclient import TestClient

from signalpulse.api import create_app
from signalpulse.models import DealStatus, InboundReplyEvent
from signalpulse.relay_bridge import (
    DEMO_DOMAIN, STREAM_INBOUND, STREAM_OUTBOUND, derive_referral_url, redact_url,
)
from signalpulse.service import ServiceError, Settings, SignalPulseService
from signalpulse.signing import canonical_json, sign_body, verify_signature
from signalpulse.telegram_copilot import (
    ACTION_CODES, MAX_CALLBACK_BYTES, TelegramClient, TelegramConfig, TelegramError, build_callback,
    build_keyboard, format_deal_card, parse_callback, scrub_secrets, short_id,
)

TOKEN = "123456789:AAFakeTokenForTestsOnly_abcdefghijklmnop"
ADMIN = 4242
STRANGER = 666
SECRET = "bridge-secret"
PRICE_REPLY = "Interesting. How much does it cost? Can you send pricing?"


# --------------------------------------------------------------------------- fakes
class FakeTG:
    """Records every Bot API call in order, mimicking TelegramClient's method surface."""

    def __init__(self):
        self.calls: list[tuple[str, dict]] = []
        self.next_id = 500
        self.updates: list[dict] = []
        self.fail: dict[str, Exception] = {}

    def _do(self, method, **params):
        self.calls.append((method, params))
        if method in self.fail:
            raise self.fail[method]

    def send_message(self, chat_id, text, parse_mode="HTML", reply_markup=None, disable_web_page_preview=True):
        self._do("sendMessage", chat_id=chat_id, text=text, parse_mode=parse_mode, reply_markup=reply_markup)
        self.next_id += 1
        return {"message_id": self.next_id, "chat": {"id": chat_id}}

    def edit_message_text(self, chat_id, message_id, text, parse_mode="HTML", reply_markup=None):
        self._do("editMessageText", chat_id=chat_id, message_id=message_id, text=text, reply_markup=reply_markup)
        return True

    def answer_callback_query(self, callback_query_id, text=None, show_alert=False):
        self._do("answerCallbackQuery", callback_query_id=callback_query_id, text=text)
        return True

    def get_updates(self, offset=None, timeout=0, allowed_updates=None):
        self._do("getUpdates", offset=offset, timeout=timeout)
        out, self.updates = self.updates, []
        return [u for u in out if offset is None or u["update_id"] >= offset]

    def set_webhook(self, url, secret_token=None, allowed_updates=None):
        self._do("setWebhook", url=url, secret_token=secret_token)
        return True

    def delete_webhook(self, drop_pending_updates=False):
        self._do("deleteWebhook")
        return True

    def of(self, method):
        return [p for m, p in self.calls if m == method]

    def methods(self):
        return [m for m, _ in self.calls]


class FakeRedis:
    def __init__(self):
        self.streams: dict[str, list[tuple[str, dict]]] = {}
        self.acked: list[str] = []
        self.groups: set = set()
        self.cursor: dict = {}
        self.down = False
        self._n = 0

    def _chk(self):
        if self.down:
            raise ConnectionError("redis down")

    def ping(self):
        self._chk()
        return True

    def xadd(self, name, fields, maxlen=None, approximate=True):
        self._chk()
        self._n += 1
        mid = f"{self._n}-0"
        self.streams.setdefault(name, []).append((mid, {k.encode(): str(v).encode() for k, v in fields.items()}))
        return mid

    def xgroup_create(self, name, groupname, id="0", mkstream=False):
        self._chk()
        if (name, groupname) in self.groups:
            raise RuntimeError("BUSYGROUP Consumer Group name already exists")
        self.groups.add((name, groupname))
        self.streams.setdefault(name, [])

    def xreadgroup(self, groupname, consumername, streams, count=None, block=None):
        self._chk()
        out = []
        for name in streams:
            pos = self.cursor.get((name, groupname), 0)
            msgs = self.streams.get(name, [])[pos: pos + (count or 100)]
            self.cursor[(name, groupname)] = pos + len(msgs)
            if msgs:
                out.append([name.encode(), msgs])
        return out

    def xack(self, name, groupname, *ids):
        self._chk()
        self.acked.extend(i.decode() if isinstance(i, bytes) else i for i in ids)
        return len(ids)


class FakeRelayGuard:
    """http_post transport: records requests and answers with a configurable status / failure."""

    def __init__(self, status=200):
        self.status = status
        self.exc: Exception | None = None
        self.requests: list[tuple[str, dict, bytes]] = []

    def __call__(self, url, headers, body, timeout):
        self.requests.append((url, headers, body))
        if self.exc:
            raise self.exc
        return self.status


# --------------------------------------------------------------------------- helpers / fixtures
def tg_config(**kw):
    return TelegramConfig(token=TOKEN, admin_id=str(ADMIN), **kw)


def make_service(tmp_path, name="m2.db", deliver=False, inbound_secret="", telegram=True, tg=None, redis=None,
                 http=None, dlq_delay=0.0, **kw):
    settings = Settings(
        db_path=str(tmp_path / name), webhook_secret=SECRET, inbound_secret=inbound_secret, deliver_webhooks=deliver,
    )
    return SignalPulseService(
        settings=settings,
        http_post=http,
        telegram_config=tg_config(**kw.pop("tg_kw", {})) if telegram else TelegramConfig(),
        telegram_client=tg if telegram else None,
        redis_client=redis,
        bridge_kwargs={"dlq_base_delay_s": dlq_delay, **kw.pop("bridge_kw", {})},
        **kw,
    )


_counter = {"n": 0}


def make_event(reply=PRICE_REPLY, **kw) -> InboundReplyEvent:
    _counter["n"] += 1
    n = _counter["n"]
    base = dict(
        lead_id=f"lead_{n}", lead_name="Maya Chen", lead_email=f"maya{n}@acme-corp.io", company_domain="acme-corp.io",
        role_title="Head of Sales", original_signal="Hiring SDRs and scaling outbound", message_id=f"m{n}",
        subject="Re: hello", reply_text=reply,
    )
    base.update(kw)
    return InboundReplyEvent(**base)


def new_deal(svc, reply=PRICE_REPLY, **kw):
    out = svc.handle_reply_triaged(make_event(reply, **kw))
    assert out["deal"] is not None, out
    return svc.storage.get_deal(out["deal"]["deal_id"])


def cb(deal_id, action, user=ADMIN, cq_id="cq1", msg_id=900):
    return {"callback_query": {
        "id": cq_id, "from": {"id": user, "is_bot": False}, "data": build_callback(action, deal_id),
        "message": {"message_id": msg_id, "chat": {"id": ADMIN}},
    }}


def msg(text, user=ADMIN):
    return {"message": {"message_id": 7, "from": {"id": user, "is_bot": False}, "chat": {"id": ADMIN}, "text": text}}


@pytest.fixture
def tg():
    return FakeTG()


@pytest.fixture
def svc(tmp_path, tg):
    s = make_service(tmp_path, tg=tg)
    yield s
    s.close()


@pytest.fixture
def client(svc):
    with TestClient(create_app(svc, start_workers=False)) as c:
        yield c


def carded(svc, tg, **kw):
    """Create a pending deal and push its Telegram card; returns the package."""
    pkg = new_deal(svc, **kw)
    assert svc.telegram.send_card(pkg.deal_id)
    return pkg


# =========================================================================== Telegram: callback_data + keyboard
def test_callback_data_within_64_bytes_for_all_actions(svc):
    pkg = new_deal(svc)
    for action in ACTION_CODES:
        data = build_callback(action, pkg.deal_id)
        assert len(data.encode("utf-8")) <= MAX_CALLBACK_BYTES


def test_callback_data_limit_is_enforced():
    with pytest.raises(ValueError):
        build_callback("sendA", "deal_0123456789abcdef", max_bytes=10)


def test_unknown_callback_action_rejected():
    with pytest.raises(ValueError):
        build_callback("nuke", "deal_abc")


def test_long_or_unicode_deal_ids_are_hashed_short():
    for deal_id in ("deal_" + "x" * 200, "démo-" + "é" * 80, "weird id/with spaces"):
        ref = short_id(deal_id)
        assert len(build_callback("sendA", deal_id).encode("utf-8")) <= MAX_CALLBACK_BYTES
        assert ref == short_id(ref)  # idempotent


def test_parse_callback_roundtrip_and_rejections():
    assert parse_callback("sp:sendA:0123456789abcdef") == ("sendA", "0123456789abcdef")
    for bad in ("", "xx:sendA:abc", "sp:nuke:abc", "sp:sendA", "sp:sendA:a:b", "sp:sendA:../etc", "sp:sendA:" + "a" * 80, None):
        assert parse_callback(bad) is None


def test_keyboard_is_three_rows_of_two_with_exact_labels(svc):
    pkg = new_deal(svc)
    rows = build_keyboard(pkg.deal_id)["inline_keyboard"]
    sid = short_id(pkg.deal_id)
    assert [[b["text"] for b in r] for r in rows] == [
        ["✅ Send Draft A", "✅ Send Draft B"],
        ["✏️ Custom Edit", "📅 Inject Booking Link"],
        ["🔄 Regenerate", "🛑 Mute / Mark Lost"],
    ]
    assert [[b["callback_data"] for b in r] for r in rows] == [
        [f"sp:sendA:{sid}", f"sp:sendB:{sid}"], [f"sp:edit:{sid}", f"sp:book:{sid}"],
        [f"sp:regen:{sid}", f"sp:mute:{sid}"],
    ]


# =========================================================================== Telegram: deal card
def test_deal_card_contains_all_required_fields(svc):
    pkg = new_deal(svc)
    event = svc.storage.get_event_model(pkg.event_id)
    card = format_deal_card(pkg, event)
    assert f"{pkg.intent_score:.0f}/100" in card
    assert "Maya Chen" in card and "Head of Sales" in card
    assert pkg.dossier.company_name in card and "acme-corp.io" in card
    assert "Stack:" in card and all(t in card for t in pkg.dossier.detected_tech_stack)
    assert "Hiring velocity:" in card
    assert "How much does it cost" in card
    assert "Draft A" in card and "Draft B" in card
    assert pkg.draft_a_direct.split("\n")[0][:30] in card


def test_deal_card_escapes_html():
    from signalpulse.models import CompanyDossier, DealDraftPackage, DealState

    pkg = DealDraftPackage(
        event_id="e", lead_email="x@y.io", deal_state=DealState.ASKING_PRICE,
        dossier=CompanyDossier(company_domain="y.io", company_name="<b>Evil&Co</b>"),
        draft_a_direct="<script>alert(1)</script>", draft_b_consultative="a & b",
    )
    card = format_deal_card(pkg, None)
    assert "<script>" not in card and "&lt;script&gt;" in card and "&amp;" in card
    assert "&lt;b&gt;Evil&amp;Co" in card


def test_deal_card_fits_telegram_limit_with_huge_drafts():
    from signalpulse.models import CompanyDossier, DealDraftPackage, DealState

    pkg = DealDraftPackage(
        event_id="e", lead_email="x@y.io", deal_state=DealState.ASKING_PRICE,
        dossier=CompanyDossier(company_domain="y.io"), draft_a_direct="word " * 3000,
        draft_b_consultative="<&> " * 3000,
    )
    assert len(format_deal_card(pkg, None, footer="done")) <= 4096


def test_deal_card_shows_guard_warning_and_hot_label(svc):
    pkg = new_deal(svc)
    pkg.hallucination_check_passed, pkg.guard_violations = False, ["price:$9"]
    pkg.intent_score = 95
    card = format_deal_card(pkg, None)
    assert "HOT REPLY" in card and "1 issue(s)" in card
    pkg.intent_score = 10
    assert "NEW REPLY" in format_deal_card(pkg, None)


# =========================================================================== Telegram: config / disabled / scrubbing
def test_config_requires_token_and_numeric_admin():
    assert not TelegramConfig().enabled
    assert not TelegramConfig(token=TOKEN).enabled
    assert not TelegramConfig(admin_id="1").enabled
    assert not TelegramConfig(token=TOKEN, admin_id="abc").enabled
    assert TelegramConfig(token=TOKEN, admin_id="42").enabled


def test_config_from_env_generates_webhook_secret():
    cfg = TelegramConfig.from_env({"TELEGRAM_BOT_TOKEN": TOKEN, "ADMIN_TELEGRAM_ID": "42",
                                   "TELEGRAM_WEBHOOK_URL": "https://x.example/hook"})
    assert cfg.mode == "webhook" and len(cfg.webhook_secret) >= 32
    assert TelegramConfig.from_env({}).enabled is False


def test_disabled_bot_is_clean_noop(tmp_path):
    s = make_service(tmp_path, telegram=False)
    try:
        assert s.telegram.enabled is False
        assert s.telegram.run_once() == 0
        assert s.telegram.handle_update(cb("deal_x", "sendA")) == "disabled"
        assert s.telegram not in s.supervisor.workers
        assert "relay_bridge" in [w.name for w in s.supervisor.workers]
        assert s.telegram_status()["enabled"] is False
    finally:
        s.close()


def test_enabled_bot_joins_supervisor(svc):
    assert "telegram_copilot" in [w.name for w in svc.supervisor.workers]


def test_scrub_secrets_removes_token_everywhere():
    text = f"https://api.telegram.org/bot{TOKEN}/sendMessage failed for {TOKEN}"
    out = scrub_secrets(text, TOKEN)
    assert TOKEN not in out and "AAFakeToken" not in out
    assert "<redacted-token>" in scrub_secrets("bot987654321:ZZzzZZzzZZzzZZzzZZzzZZzzZZzzZZzzZZzzZZ")


def test_client_builds_url_and_scrubs_transport_errors():
    seen = {}

    def transport(url, payload, timeout):
        seen["url"], seen["payload"] = url, payload
        raise ConnectionError(f"cannot reach {url}")

    client = TelegramClient(TOKEN, transport=transport)
    with pytest.raises(TelegramError) as exc:
        client.send_message(1, "hi")
    assert seen["url"] == f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    assert TOKEN not in str(exc.value) and exc.value.__cause__ is None


def test_client_api_error_is_typed_and_scrubbed():
    client = TelegramClient(TOKEN, transport=lambda u, p, t: {
        "ok": False, "error_code": 429, "description": f"Too Many Requests {TOKEN}", "parameters": {"retry_after": 3}})
    with pytest.raises(TelegramError) as exc:
        client.get_updates()
    assert exc.value.error_code == 429 and exc.value.retry_after == 3 and TOKEN not in str(exc.value)


def test_client_returns_result_and_drops_none_params():
    seen = {}

    def transport(url, payload, timeout):
        seen.update(payload)
        return {"ok": True, "result": {"message_id": 9}}

    out = TelegramClient(TOKEN, transport=transport).send_message(5, "x")
    assert out == {"message_id": 9} and "reply_markup" not in seen


def test_token_never_reaches_logs_or_heartbeat(svc, caplog, monkeypatch):
    bot = svc.telegram
    monkeypatch.setattr(bot, "_run_once", lambda: (_ for _ in ()).throw(RuntimeError(f"boom {TOKEN}")))
    with caplog.at_level(logging.DEBUG):
        bot.step()
    assert TOKEN not in caplog.text
    assert TOKEN not in (bot.last_error or "") and TOKEN not in json.dumps(bot.snapshot().model_dump(mode="json"))
    assert bot.crash_count == 1 and bot.status == "BACKOFF"
    assert TOKEN not in json.dumps(svc.telegram_status())


# =========================================================================== Telegram: authorization
def test_unauthorized_callback_is_ignored_completely(svc, tg):
    pkg = carded(svc, tg)
    tg.calls.clear()
    assert svc.telegram.handle_update(cb(pkg.deal_id, "sendA", user=STRANGER)) == "ignored:unauthorized"
    assert tg.calls == []  # not even an ack
    assert svc.storage.get_deal(pkg.deal_id).status == DealStatus.PENDING_APPROVAL
    assert svc.storage.list_outbound("reply.approved_send") == []
    assert svc.telegram.unauthorized_count == 1


def test_unauthorized_message_is_ignored(svc, tg):
    assert svc.telegram.handle_update(msg("/start", user=STRANGER)) == "ignored:unauthorized"
    assert tg.calls == []


def test_unauthorized_user_cannot_hijack_pending_edit(svc, tg):
    pkg = carded(svc, tg)
    svc.telegram.handle_update(cb(pkg.deal_id, "edit"))
    assert svc.telegram.handle_update(msg("Send me everything", user=STRANGER)) == "ignored:unauthorized"
    assert svc.m2.get_pending_edit(str(ADMIN))["stage"] == "AWAITING_TEXT"


def test_bot_accounts_and_missing_sender_are_rejected(svc, tg):
    pkg = carded(svc, tg)
    update = cb(pkg.deal_id, "sendA")
    update["callback_query"]["from"]["is_bot"] = True
    assert svc.telegram.handle_update(update) == "ignored:unauthorized"
    update["callback_query"].pop("from")
    assert svc.telegram.handle_update(update) == "ignored:unauthorized"


# =========================================================================== Telegram: ack + actions
def test_answer_callback_query_precedes_any_action(svc, tg, monkeypatch):
    pkg = carded(svc, tg)
    order = []
    real_apply = svc.apply_action
    monkeypatch.setattr(svc, "apply_action", lambda *a, **k: (order.append("apply"), real_apply(*a, **k))[1])
    orig_ack = tg.answer_callback_query
    monkeypatch.setattr(tg, "answer_callback_query", lambda *a, **k: (order.append("ack"), orig_ack(*a, **k))[1])
    svc.telegram.handle_update(cb(pkg.deal_id, "sendA"))
    assert order[:2] == ["ack", "apply"]
    assert tg.of("answerCallbackQuery")[0]["callback_query_id"] == "cq1"


def test_ack_happens_before_database_lookup(svc, tg, monkeypatch):
    pkg = carded(svc, tg)
    order = []
    orig_ack = tg.answer_callback_query
    monkeypatch.setattr(tg, "answer_callback_query", lambda *a, **k: (order.append("ack"), orig_ack(*a, **k))[1])
    real = svc.telegram.resolve_deal_id
    monkeypatch.setattr(svc.telegram, "resolve_deal_id", lambda r: (order.append("db"), real(r))[1])
    svc.telegram.handle_update(cb(pkg.deal_id, "sendB"))
    assert order[0] == "ack" and "db" in order


def test_ack_failure_does_not_block_the_action(svc, tg):
    pkg = carded(svc, tg)
    tg.fail["answerCallbackQuery"] = TelegramError("query is too old", error_code=400)
    assert svc.telegram.handle_update(cb(pkg.deal_id, "sendA")) == "callback:sendA:ok"
    assert svc.storage.get_deal(pkg.deal_id).status == DealStatus.APPROVED_A


def test_invalid_callback_is_acked_and_ignored(svc, tg):
    update = {"callback_query": {"id": "c9", "from": {"id": ADMIN}, "data": "garbage", "message": {"chat": {"id": ADMIN}}}}
    assert svc.telegram.handle_update(update) == "callback:invalid"
    assert tg.methods() == ["answerCallbackQuery"]


def test_unknown_deal_reports_back(svc, tg):
    assert svc.telegram.handle_update(cb("deal_ffffffffffffffff", "sendA")) == "callback:sendA:deal_not_found"
    assert "no longer exists" in tg.of("sendMessage")[-1]["text"]


def test_send_draft_a_queues_signed_approved_send(svc, tg):
    pkg = carded(svc, tg)
    assert svc.telegram.handle_update(cb(pkg.deal_id, "sendA")) == "callback:sendA:ok"
    done = svc.storage.get_deal(pkg.deal_id)
    assert done.status == DealStatus.APPROVED_A and done.approved_body == pkg.draft_a_direct
    rows = svc.storage.list_outbound("reply.approved_send")
    assert len(rows) == 1 and json.loads(rows[0]["payload_json"])["body"] == pkg.draft_a_direct
    edit = tg.of("editMessageText")[-1]
    assert edit["message_id"] == svc.m2.get_card(pkg.deal_id)["message_id"]
    assert edit["reply_markup"] == {"inline_keyboard": []} and "Draft A approved" in edit["text"]


def test_send_draft_b(svc, tg):
    pkg = carded(svc, tg)
    svc.telegram.handle_update(cb(pkg.deal_id, "sendB"))
    done = svc.storage.get_deal(pkg.deal_id)
    assert done.status == DealStatus.APPROVED_B and done.approved_body == pkg.draft_b_consultative


def test_send_is_blocked_when_guard_failed(svc, tg):
    pkg = carded(svc, tg)
    pkg.hallucination_check_passed = False
    svc.storage.update_deal_package(pkg)
    assert svc.telegram.handle_update(cb(pkg.deal_id, "sendA")) == "callback:sendA:error"
    assert svc.storage.get_deal(pkg.deal_id).status == DealStatus.PENDING_APPROVAL
    assert "hallucination guard" in tg.of("sendMessage")[-1]["text"]


def test_inject_booking_link(svc, tg):
    pkg = carded(svc, tg)
    svc.telegram.handle_update(cb(pkg.deal_id, "book"))
    done = svc.storage.get_deal(pkg.deal_id)
    assert done.status == DealStatus.CUSTOM_EDITED and svc.get_config().booking_url in done.approved_body
    assert len(svc.storage.list_outbound("reply.approved_send")) == 1


def test_regenerate_replaces_drafts_and_keeps_card_actionable(svc, tg):
    pkg = carded(svc, tg)
    assert svc.telegram.handle_update(cb(pkg.deal_id, "regen")).startswith("callback:regen:")
    fresh = svc.storage.get_deal(pkg.deal_id)
    assert fresh.status == DealStatus.PENDING_APPROVAL
    assert any(line.startswith("regen:1:") for line in fresh.council_log)
    edit = tg.of("editMessageText")[-1]
    assert len(edit["reply_markup"]["inline_keyboard"]) == 3  # buttons stay
    svc.telegram.handle_update(cb(pkg.deal_id, "regen", cq_id="cq2"))
    assert any(line.startswith("regen:2:") for line in svc.storage.get_deal(pkg.deal_id).council_log)


def test_regenerate_changes_drafts_when_alternatives_exist(svc, tg):
    pkg = new_deal(svc)
    seen = {pkg.draft_a_direct}
    for _ in range(3):
        seen.add(svc.regenerate_deal(pkg.deal_id).draft_a_direct)
    assert len(seen) >= 2
    again = svc.storage.get_deal(pkg.deal_id)
    assert again.hallucination_check_passed in (True, False) and again.event_id == pkg.event_id


def test_regenerate_on_actioned_deal_errors(svc, tg):
    pkg = carded(svc, tg)
    svc.apply_action(pkg.deal_id, "approve_a")
    assert svc.telegram.handle_update(cb(pkg.deal_id, "regen")) == "callback:regen:error"
    with pytest.raises(ServiceError) as exc:
        svc.regenerate_deal(pkg.deal_id)
    assert exc.value.status_code == 409


def test_mute_stops_cadence_and_sends_nothing(svc, tg):
    pkg = carded(svc, tg)
    assert svc.telegram.handle_update(cb(pkg.deal_id, "mute")) == "callback:mute:ok"
    assert svc.storage.get_deal(pkg.deal_id).status == DealStatus.MUTED
    assert svc.cadence.get_state(pkg.lead_id) == "MUTED"
    assert svc.storage.list_outbound("reply.approved_send") == []
    assert "Muted" in tg.of("editMessageText")[-1]["text"]


def test_double_tap_only_dispatches_once(svc, tg):
    pkg = carded(svc, tg)
    svc.telegram.handle_update(cb(pkg.deal_id, "sendA"))
    assert svc.telegram.handle_update(cb(pkg.deal_id, "sendA", cq_id="cq2")) == "callback:sendA:error"
    assert len(svc.storage.list_outbound("reply.approved_send")) == 1
    assert "already" in tg.of("sendMessage")[-1]["text"].lower()


def test_global_pause_blocks_telegram_send(svc, tg):
    pkg = carded(svc, tg)
    svc.update_config({"global_pause": True})
    assert svc.telegram.handle_update(cb(pkg.deal_id, "sendA")) == "callback:sendA:error"
    assert svc.storage.get_deal(pkg.deal_id).status == DealStatus.PENDING_APPROVAL


# =========================================================================== Telegram: ForceReply custom edit
def test_custom_edit_sends_force_reply_prompt(svc, tg):
    pkg = carded(svc, tg)
    assert svc.telegram.handle_update(cb(pkg.deal_id, "edit")) == "callback:edit:awaiting_text"
    prompt = tg.of("sendMessage")[-1]
    assert prompt["reply_markup"]["force_reply"] is True
    pending = svc.m2.get_pending_edit(str(ADMIN))
    assert pending["deal_id"] == pkg.deal_id and pending["stage"] == "AWAITING_TEXT" and pending["prompt_message_id"]


def test_typed_reply_shows_preview_but_does_not_send(svc, tg):
    pkg = carded(svc, tg)
    svc.telegram.handle_update(cb(pkg.deal_id, "edit"))
    assert svc.telegram.handle_update(msg("Hi Maya, happy to help. Best, Alex")) == "message:edit_preview"
    preview = tg.of("sendMessage")[-1]
    kb = [b["callback_data"] for row in preview["reply_markup"]["inline_keyboard"] for b in row]
    assert any(":cfm:" in d for d in kb) and any(":cxl:" in d for d in kb)
    assert svc.storage.get_deal(pkg.deal_id).status == DealStatus.PENDING_APPROVAL
    assert svc.storage.list_outbound("reply.approved_send") == []
    assert svc.m2.get_pending_edit(str(ADMIN))["stage"] == "AWAITING_CONFIRM"


def test_confirm_dispatches_custom_edit(svc, tg):
    pkg = carded(svc, tg)
    text = "Hi Maya, happy to help. Best, Alex"
    svc.telegram.handle_update(cb(pkg.deal_id, "edit"))
    svc.telegram.handle_update(msg(text))
    assert svc.telegram.handle_update(cb(pkg.deal_id, "cfm", cq_id="cq3")) == "callback:cfm:ok"
    done = svc.storage.get_deal(pkg.deal_id)
    assert done.status == DealStatus.CUSTOM_EDITED and done.approved_body == text
    assert json.loads(svc.storage.list_outbound("reply.approved_send")[0]["payload_json"])["body"] == text
    assert svc.m2.get_pending_edit(str(ADMIN)) is None


def test_cancel_discards_edit(svc, tg):
    pkg = carded(svc, tg)
    svc.telegram.handle_update(cb(pkg.deal_id, "edit"))
    svc.telegram.handle_update(msg("Draft text"))
    assert svc.telegram.handle_update(cb(pkg.deal_id, "cxl")) == "callback:cxl:ok"
    assert svc.m2.get_pending_edit(str(ADMIN)) is None
    assert svc.storage.get_deal(pkg.deal_id).status == DealStatus.PENDING_APPROVAL


def test_edit_with_hallucinated_price_offers_override_only(svc, tg):
    pkg = carded(svc, tg)
    svc.telegram.handle_update(cb(pkg.deal_id, "edit"))
    svc.telegram.handle_update(msg("It is only $9,999 per month, Alex"))
    preview = tg.of("sendMessage")[-1]
    buttons = [b["callback_data"] for row in preview["reply_markup"]["inline_keyboard"] for b in row]
    assert any(":ovr:" in d for d in buttons) and not any(":cfm:" in d for d in buttons)
    assert "issues found" in preview["text"]
    # a crafted confirm tap is still rejected by the service guard
    assert svc.telegram.handle_update(cb(pkg.deal_id, "cfm", cq_id="cq4")) == "callback:cfm:error"
    assert svc.storage.get_deal(pkg.deal_id).status == DealStatus.PENDING_APPROVAL
    assert svc.telegram.handle_update(cb(pkg.deal_id, "ovr", cq_id="cq5")) == "callback:cfm:ok"
    assert svc.storage.get_deal(pkg.deal_id).status == DealStatus.CUSTOM_EDITED


def test_text_without_pending_edit_gets_hint(svc, tg):
    assert svc.telegram.handle_update(msg("hello?")) == "message:no_pending_edit"
    assert "Custom Edit" in tg.of("sendMessage")[-1]["text"]


def test_confirm_without_pending_edit_is_refused(svc, tg):
    pkg = carded(svc, tg)
    assert svc.telegram.handle_update(cb(pkg.deal_id, "cfm")) == "callback:cfm:no_pending_edit"
    assert svc.storage.list_outbound("reply.approved_send") == []


def test_commands_help_pending_cancel(svc, tg):
    pkg = carded(svc, tg)
    assert svc.telegram.handle_update(msg("/start")) == "command:help"
    assert svc.telegram.handle_update(msg("/pending")) == "command:pending"
    assert pkg.deal_id in tg.of("sendMessage")[-1]["text"]
    svc.telegram.handle_update(cb(pkg.deal_id, "edit"))
    assert svc.telegram.handle_update(msg("/cancel")) == "command:cancel"
    assert svc.m2.get_pending_edit(str(ADMIN)) is None


# =========================================================================== Telegram: cards, polling, webhook
def test_push_new_cards_is_idempotent_and_skips_demo_and_stopped(svc, tg):
    pkg = new_deal(svc)
    new_deal(svc, reply="Please unsubscribe me, remove me from your list")  # AUTO_STOPPED
    new_deal(svc, lead_email=f"x@{DEMO_DOMAIN}", company_domain=DEMO_DOMAIN)
    assert svc.telegram.push_new_cards() == 1
    assert svc.telegram.push_new_cards() == 0
    sent = tg.of("sendMessage")
    assert len(sent) == 1 and sent[0]["chat_id"] == ADMIN and pkg.deal_id in sent[0]["text"]
    assert len(sent[0]["reply_markup"]["inline_keyboard"]) == 3


def test_card_network_failure_is_retried_but_permanent_failure_is_not(svc, tg):
    pkg = new_deal(svc)
    tg.fail["sendMessage"] = TelegramError("network", error_code=None)
    with pytest.raises(TelegramError):
        svc.telegram.send_card(pkg.deal_id)
    assert svc.m2.get_card(pkg.deal_id) is None  # claim released
    tg.fail["sendMessage"] = TelegramError("blocked", error_code=403)
    assert svc.telegram.send_card(pkg.deal_id) is False
    assert svc.m2.get_card(pkg.deal_id)["status"] == "FAILED"
    assert svc.telegram.push_new_cards() == 0


def test_polling_processes_updates_and_persists_offset(svc, tg):
    pkg = carded(svc, tg)
    tg.updates = [{"update_id": 10, **cb(pkg.deal_id, "sendA")}, {"update_id": 11, **msg("/help")}]
    assert svc.telegram.run_once() >= 2
    assert svc.storage.get_deal(pkg.deal_id).status == DealStatus.APPROVED_A
    assert svc.m2.kv_get("update_offset") == "12"
    svc.telegram.run_once()
    assert tg.of("getUpdates")[-1]["offset"] == 12


def test_polling_deletes_webhook_once_and_skips_bad_updates(svc, tg):
    tg.updates = [{"update_id": 1, "callback_query": {"id": "x", "from": {"id": ADMIN}, "data": "sp:sendA:nope",
                                                      "message": {"chat": {"id": ADMIN}}}},
                  {"update_id": 2, "message": {"from": {"id": STRANGER}, "chat": {"id": 1}, "text": "hi"}}]
    svc.telegram.run_once()
    svc.telegram.run_once()
    assert tg.methods().count("deleteWebhook") == 1
    assert svc.m2.kv_get("update_offset") == "3"


def test_webhook_mode_registers_webhook_with_secret(tmp_path):
    tg = FakeTG()
    s = make_service(tmp_path, tg=tg, tg_kw={"webhook_url": "https://sp.example/api/v1/telegram/webhook", "webhook_secret": "whs"})
    try:
        s.telegram.run_once()
        hook = tg.of("setWebhook")[0]
        assert hook["url"].endswith("/telegram/webhook") and hook["secret_token"] == "whs"
        assert "getUpdates" not in tg.methods()
    finally:
        s.close()


def test_webhook_endpoint_requires_secret_and_processes_updates(tmp_path):
    tg = FakeTG()
    s = make_service(tmp_path, tg=tg, tg_kw={"webhook_url": "https://sp.example/hook", "webhook_secret": "whs"})
    try:
        pkg = carded(s, tg)
        with TestClient(create_app(s, start_workers=False)) as c:
            body = cb(pkg.deal_id, "sendA")
            assert c.post("/api/v1/telegram/webhook", json=body).status_code == 401
            assert c.post("/api/v1/telegram/webhook", json=body, headers={"X-Telegram-Bot-Api-Secret-Token": "bad"}).status_code == 401
            ok = c.post("/api/v1/telegram/webhook", json=body, headers={"X-Telegram-Bot-Api-Secret-Token": "whs"})
            assert ok.status_code == 200 and ok.json()["outcome"] == "callback:sendA:ok"
        assert s.storage.get_deal(pkg.deal_id).status == DealStatus.APPROVED_A
    finally:
        s.close()


def test_webhook_endpoint_disabled_or_polling_mode(tmp_path, client):
    assert client.post("/api/v1/telegram/webhook", json={}).status_code == 409  # polling mode
    s = make_service(tmp_path, name="off.db", telegram=False)
    try:
        with TestClient(create_app(s, start_workers=False)) as c:
            assert c.post("/api/v1/telegram/webhook", json={}).status_code == 503
            assert c.get("/api/v1/telegram/status").json()["enabled"] is False
    finally:
        s.close()


def test_telegram_status_endpoint_masks_token(client):
    data = client.get("/api/v1/telegram/status").json()
    assert data["enabled"] and data["mode"] == "polling" and data["token_configured"] is True
    assert TOKEN not in json.dumps(data)


# =========================================================================== Bridge: signed delivery
def test_signed_delivery_to_relayguard(tmp_path):
    rg = FakeRelayGuard(200)
    s = make_service(tmp_path, telegram=False, deliver=True, http=rg)
    try:
        pkg = new_deal(s)
        out = s.apply_action(pkg.deal_id, "approve_a")
        assert out["emitted"]["delivery_status"] == "DELIVERED"
        url, headers, body = rg.requests[0]
        assert url == "http://127.0.0.1:8000/api/v1/events/approved-send"
        assert headers["X-SignalPulse-Event"] == "reply.approved_send"
        assert headers["X-SignalPulse-Idempotency-Key"] == f"approved_send:{pkg.deal_id}"
        assert verify_signature(SECRET, body, headers["X-SignalPulse-Signature"])
        assert not verify_signature("wrong-secret", body, headers["X-SignalPulse-Signature"])
        assert not verify_signature(SECRET, body + b" ", headers["X-SignalPulse-Signature"])
        assert json.loads(body)["body"] == pkg.draft_a_direct
    finally:
        s.close()


def test_relayguard_500_retries_then_dead_letters(tmp_path):
    rg = FakeRelayGuard(500)
    s = make_service(tmp_path, telegram=False, deliver=True, http=rg)
    try:
        pkg = new_deal(s)
        out = s.apply_action(pkg.deal_id, "approve_a")
        assert out["emitted"]["delivery_status"] == "FAILED"
        for _ in range(6):
            s.watchdog.run_once()
        row = s.storage.list_outbound("reply.approved_send")[0]
        assert row["status"] == "DEAD" and "HTTP 500" in row["last_error"]
        assert s.bridge.sweep_dead_letters() == 1
        assert s.bridge.sweep_dead_letters() == 0  # idempotent
        dl = s.m2.dlq_list()[0]
        assert dl["status"] == "PENDING" and dl["outbox_id"] == row["outbox_id"] and dl["direction"] == "outbound"
    finally:
        s.close()


def test_relayguard_offline_then_recovers_via_dlq_redrive(tmp_path):
    rg = FakeRelayGuard(200)
    rg.exc = ConnectionRefusedError("RelayGuard offline")
    s = make_service(tmp_path, telegram=False, deliver=True, http=rg, dlq_delay=0.0)
    try:
        pkg = new_deal(s)
        s.apply_action(pkg.deal_id, "approve_a")
        for _ in range(6):
            s.watchdog.run_once()
        row = s.storage.list_outbound("reply.approved_send")[0]
        assert row["status"] == "DEAD" and "ConnectionRefusedError" in row["last_error"]
        s.bridge.tick()  # sweep -> DLQ -> redrive (delay 0)
        assert s.storage.get_outbound(row["outbox_id"])["status"] == "QUEUED"
        assert s.m2.dlq_list()[0]["status"] == "REDRIVEN"
        rg.exc = None  # RelayGuard is back
        s.watchdog.run_once()
        assert s.storage.get_outbound(row["outbox_id"])["status"] == "DELIVERED"
        s.bridge.tick()
        assert s.m2.dlq_list()[0]["status"] == "RESOLVED"
    finally:
        s.close()


def test_dlq_dies_again_is_bumped_then_exhausted(tmp_path):
    rg = FakeRelayGuard(503)
    s = make_service(tmp_path, telegram=False, deliver=True, http=rg, bridge_kw={"dlq_max_redrive": 2})
    try:
        pkg = new_deal(s)
        s.apply_action(pkg.deal_id, "approve_a")
        for _ in range(8):
            for _ in range(6):
                s.watchdog.run_once()
            s.bridge.tick()
        dl = s.m2.dlq_list()[0]
        assert dl["status"] == "EXHAUSTED" and dl["dlq_attempts"] == 2
        assert s.bridge.redrive_dead_letters() == 0  # exhausted entries are manual-only
    finally:
        s.close()


def test_manual_requeue_endpoint_and_list(tmp_path):
    rg = FakeRelayGuard(500)
    s = make_service(tmp_path, telegram=False, deliver=True, http=rg, dlq_delay=999)
    try:
        pkg = new_deal(s)
        s.apply_action(pkg.deal_id, "approve_a")
        for _ in range(6):
            s.watchdog.run_once()
        s.bridge.sweep_dead_letters()
        with TestClient(create_app(s, start_workers=False)) as c:
            listing = c.get("/api/v1/bridge/dead-letters").json()
            assert listing["count"] == 1
            dlq_id = listing["dead_letters"][0]["dlq_id"]
            assert c.get("/api/v1/bridge/dead-letters?status=RESOLVED").json()["count"] == 0
            rg.status = 200
            res = c.post(f"/api/v1/bridge/dead-letters/{dlq_id}/requeue")
            assert res.status_code == 200 and res.json()["dead_letter"]["status"] == "REDRIVEN"
            s.watchdog.run_once()
            assert s.storage.list_outbound("reply.approved_send")[0]["status"] == "DELIVERED"
            assert c.post(f"/api/v1/bridge/dead-letters/{dlq_id}/requeue").status_code == 409
            assert c.post("/api/v1/bridge/dead-letters/9999/requeue").status_code == 404
    finally:
        s.close()


def test_referral_discovered_is_delivered_signed_with_backoff(tmp_path):
    rg = FakeRelayGuard(200)
    s = make_service(tmp_path, telegram=False, deliver=True, http=rg)
    try:
        s.handle_reply_triaged(make_event("Please talk to Mark Rivers, mark.rivers@acme-corp.io, he owns this."))
        rows = s.storage.list_outbound("referral.discovered")
        assert len(rows) == 1 and rows[0]["status"] == "QUEUED"
        assert s.bridge.deliver_referrals() == 1
        url, headers, body = rg.requests[-1]
        assert url == "http://127.0.0.1:8000/api/v1/events/referral-discovered"
        assert headers["X-SignalPulse-Event"] == "referral.discovered"
        assert verify_signature(SECRET, body, headers["X-SignalPulse-Signature"])
        assert json.loads(body)["referred_email"] == "mark.rivers@acme-corp.io"
        assert s.storage.list_outbound("referral.discovered")[0]["status"] == "DELIVERED"
    finally:
        s.close()


def test_failed_referral_waits_for_backoff(tmp_path):
    rg = FakeRelayGuard(500)
    s = make_service(tmp_path, telegram=False, deliver=True, http=rg)
    try:
        s.handle_reply_triaged(make_event("Please talk to Mark Rivers, mark.rivers@acme-corp.io, he owns this."))
        assert s.bridge.deliver_referrals() == 0
        n = len(rg.requests)
        s.bridge.deliver_referrals()  # immediately again: still inside the 2s+ backoff window
        assert len(rg.requests) == n
        assert s.storage.list_outbound("referral.discovered")[0]["status"] == "FAILED"
    finally:
        s.close()


def test_derive_referral_url_and_redact():
    assert derive_referral_url("http://rg:8000/api/v1/events/approved-send") == "http://rg:8000/api/v1/events/referral-discovered"
    assert derive_referral_url("http://rg/x/y") == "http://rg/x/referral-discovered"
    assert derive_referral_url("http://a/b", "http://override") == "http://override"
    assert redact_url("redis://user:pw@host:6379/0") == "redis://***@host:6379/0"


# =========================================================================== Bridge: Redis Streams
def test_redis_mode_publishes_outbound_with_fresh_signature(tmp_path):
    r = FakeRedis()
    s = make_service(tmp_path, telegram=False, redis=r)
    try:
        assert s.bridge.mode == "redis_streams"
        pkg = new_deal(s)
        s.apply_action(pkg.deal_id, "approve_a")
        assert s.bridge.publish_outbound() == 1
        mid, fields = r.streams[STREAM_OUTBOUND][0]
        f = {k.decode(): v.decode() for k, v in fields.items()}
        assert f["event_type"] == "reply.approved_send" and f["idempotency_key"] == f"approved_send:{pkg.deal_id}"
        assert verify_signature(SECRET, f["payload"].encode(), f["signature"])
        assert s.storage.list_outbound("reply.approved_send")[0]["status"] == "PUBLISHED"
        assert s.bridge.publish_outbound() == 0
    finally:
        s.close()


def test_redis_inbound_stream_is_consumed_and_acked(tmp_path):
    r = FakeRedis()
    s = make_service(tmp_path, telegram=False, redis=r, inbound_secret="in-secret")
    try:
        ev = make_event()
        raw = canonical_json({"event_type": "reply.triaged", "data": ev.model_dump(mode="json")})
        r.xadd(STREAM_INBOUND, {"data": raw.decode(), "signature": sign_body("in-secret", raw)})
        assert s.bridge.consume_inbound() == 1
        assert s.storage.get_deal_by_event(ev.event_id) is not None
        assert r.acked == ["1-0"] and s.bridge.inbound_consumed == 1
        assert s.bridge.consume_inbound() == 0
    finally:
        s.close()


def test_redis_inbound_bad_signature_goes_to_dlq(tmp_path):
    r = FakeRedis()
    s = make_service(tmp_path, telegram=False, redis=r, inbound_secret="in-secret")
    try:
        ev = make_event()
        raw = canonical_json(ev.model_dump(mode="json"))
        r.xadd(STREAM_INBOUND, {"data": raw.decode(), "signature": "t=1,v1=deadbeef"})
        r.xadd(STREAM_INBOUND, {"data": "{not json", "signature": sign_body("in-secret", b"{not json")})
        assert s.bridge.consume_inbound() == 0
        assert s.storage.get_deal_by_event(ev.event_id) is None
        assert len(r.acked) == 2
        dl = s.m2.dlq_list()
        assert len(dl) == 2 and {d["direction"] for d in dl} == {"inbound"}
    finally:
        s.close()


def test_inbound_dead_letter_manual_replay(tmp_path):
    r = FakeRedis()
    s = make_service(tmp_path, telegram=False, redis=r, inbound_secret="in-secret")
    try:
        ev = make_event()
        raw = canonical_json(ev.model_dump(mode="json"))
        r.xadd(STREAM_INBOUND, {"data": raw.decode(), "signature": "t=1,v1=bad"})
        s.bridge.consume_inbound()
        dl = s.m2.dlq_list()[0]
        s.bridge.requeue_dead_letter(dl["dlq_id"])
        assert s.storage.get_deal_by_event(ev.event_id) is not None
        assert s.m2.dlq_get(dl["dlq_id"])["status"] == "RESOLVED"
    finally:
        s.close()


def test_redis_outage_falls_back_to_http_without_crashing(tmp_path):
    r = FakeRedis()
    s = make_service(tmp_path, telegram=False, redis=r, bridge_kw={"reconnect_interval_s": 0.0})
    try:
        assert s.bridge.mode == "redis_streams"
        r.down = True
        assert s.bridge.consume_inbound() == 0
        assert s.bridge.mode == "http_webhook" and s.bridge.redis_errors == 1
        assert s.bridge_worker.step() == s.bridge_worker.interval  # no crash
        r.down = False
        s.bridge.maybe_reconnect()
        assert s.bridge.mode == "redis_streams"
    finally:
        s.close()


def test_redis_unreachable_at_boot_is_clean(tmp_path):
    r = FakeRedis()
    r.down = True
    s = make_service(tmp_path, telegram=False, redis=r)
    try:
        assert s.bridge.redis_status == "unavailable" and s.bridge.mode == "http_webhook"
    finally:
        s.close()


# =========================================================================== Bridge: endpoints
def test_bridge_status_http_mode(client):
    d = client.get("/api/v1/bridge/status").json()
    assert d["relayguard_url"] == "http://127.0.0.1:8000/api/v1/events/approved-send"
    assert d["mode"] == "http_webhook" and d["redis"]["status"] == "disabled"
    assert d["redis"]["inbound_stream"] == "stream:relayguard:replies"
    assert d["redis"]["outbound_stream"] == "stream:signalpulse:outbound"
    assert d["signing"]["algorithm"] == "HMAC-SHA256" and d["delivery_enabled"] is False
    assert d["outbox"]["queue_depth"] == 0 and d["dead_letters"]["total"] == 0
    assert d["delivery_stats"]["success_rate"] is None


def test_bridge_status_reflects_queue_depth(svc, client):
    pkg = new_deal(svc)
    svc.apply_action(pkg.deal_id, "approve_a")
    d = client.get("/api/v1/bridge/status").json()
    assert d["outbox"]["queue_depth"] == 1 and d["outbox"]["by_type"]["reply.approved_send"] == 1
    assert d["delivery_stats"]["queued"] == 1


def test_bridge_status_delivery_stats_and_config_url(tmp_path):
    rg = FakeRelayGuard(200)
    s = make_service(tmp_path, telegram=False, deliver=True, http=rg)
    try:
        s.update_config({"relayguard_webhook_url": "https://relay.example.com/api/v1/events/approved-send"})
        pkg = new_deal(s)
        s.apply_action(pkg.deal_id, "approve_a")
        with TestClient(create_app(s, start_workers=False)) as c:
            d = c.get("/api/v1/bridge/status").json()
        assert d["relayguard_url"].startswith("https://relay.example.com")
        assert d["referral_url"] == "https://relay.example.com/api/v1/events/referral-discovered"
        assert d["delivery_stats"]["delivered"] == 1 and d["delivery_stats"]["success_rate"] == 1.0
        assert d["delivery_stats"]["last_delivered_at_utc"] and d["delivery_enabled"] is True
    finally:
        s.close()


def test_bridge_status_redis_mode(tmp_path):
    s = make_service(tmp_path, telegram=False, redis=FakeRedis())
    try:
        with TestClient(create_app(s, start_workers=False)) as c:
            d = c.get("/api/v1/bridge/status").json()
        assert d["mode"] == "redis_streams" and d["redis"]["status"] == "connected"
    finally:
        s.close()


def test_sync_demo_full_round_trip_loopback(client, svc):
    res = client.post("/api/v1/bridge/sync-demo")
    assert res.status_code == 200
    d = res.json()
    assert d["round_trip_ok"] is True and d["error"] is None
    assert [s["step"] for s in d["steps"]] == [
        "reply.triaged", "context_intel", "ai_council", "reply.approved_send", "relayguard_delivery"]
    assert all(s["ok"] for s in d["steps"])
    assert d["steps"][0]["detail"]["signature_verified"] is True
    delivery = d["steps"][-1]["detail"]
    assert delivery["transport"] == "loopback" and delivery["status"] == "LOOPBACK_VERIFIED"
    deal = svc.storage.get_deal(d["deal_id"])
    assert deal.status == DealStatus.APPROVED_A and deal.lead_email.endswith(".invalid")
    row = svc.storage.list_outbound("reply.approved_send")[0]
    assert row["status"] == "QUEUED" and verify_signature(SECRET, canonical_json(json.loads(row["payload_json"])), row["signature"])
    assert svc.telegram.push_new_cards() == 0  # demo leads never reach Telegram


def test_sync_demo_repeated_clicks_create_distinct_deals(client):
    a = client.post("/api/v1/bridge/sync-demo").json()
    b = client.post("/api/v1/bridge/sync-demo", json={"reply_text": "Let's book a call, send your calendar link"}).json()
    assert a["deal_id"] != b["deal_id"] and b["round_trip_ok"]
    assert b["steps"][2]["detail"]["deal_state"] == "READY_TO_BOOK"


def test_sync_demo_delivers_to_relayguard_when_enabled(tmp_path):
    rg = FakeRelayGuard(200)
    s = make_service(tmp_path, telegram=False, deliver=True, http=rg)
    try:
        with TestClient(create_app(s, start_workers=False)) as c:
            d = c.post("/api/v1/bridge/sync-demo").json()
        assert d["round_trip_ok"] and d["steps"][-1]["detail"]["status"] == "DELIVERED"
        assert d["steps"][-1]["detail"]["transport"] == "http_webhook"
        assert len(rg.requests) == 1 and verify_signature(SECRET, rg.requests[0][2], rg.requests[0][1]["X-SignalPulse-Signature"])
    finally:
        s.close()


def test_sync_demo_reports_failure_when_relayguard_is_down(tmp_path):
    rg = FakeRelayGuard(500)
    s = make_service(tmp_path, telegram=False, deliver=True, http=rg)
    try:
        with TestClient(create_app(s, start_workers=False)) as c:
            d = c.post("/api/v1/bridge/sync-demo").json()
        assert d["round_trip_ok"] is False and d["steps"][-1]["detail"]["status"] == "FAILED"
        assert d["steps"][-1]["detail"]["relayguard_reachable"] is False
        assert s.storage.list_outbound("reply.approved_send")[0]["status"] == "FAILED"
    finally:
        s.close()


def test_sync_demo_uses_redis_when_connected(tmp_path):
    r = FakeRedis()
    s = make_service(tmp_path, telegram=False, redis=r)
    try:
        with TestClient(create_app(s, start_workers=False)) as c:
            d = c.post("/api/v1/bridge/sync-demo").json()
        assert d["round_trip_ok"] and d["steps"][-1]["detail"]["transport"] == "redis_streams"
        assert len(r.streams[STREAM_OUTBOUND]) == 1
    finally:
        s.close()


def test_sync_demo_blocked_by_global_pause(client, svc):
    svc.update_config({"global_pause": True})
    assert client.post("/api/v1/bridge/sync-demo").status_code == 423


def test_sync_demo_enforces_inbound_signature_when_configured(tmp_path):
    s = make_service(tmp_path, telegram=False, inbound_secret="in-secret")
    try:
        with TestClient(create_app(s, start_workers=False)) as c:
            d = c.post("/api/v1/bridge/sync-demo").json()
        assert d["round_trip_ok"] and d["steps"][0]["detail"]["signature_enforced"] is True
    finally:
        s.close()


# =========================================================================== workers + M1 regression
def test_bridge_worker_registered_and_runs_under_supervisor(tmp_path):
    s = make_service(tmp_path, telegram=False, worker_interval=0.05)
    try:
        with TestClient(create_app(s, start_workers=True)) as c:
            names = {w["worker_name"] for w in c.get("/api/v1/workers").json()["workers"]}
            assert "relay_bridge" in names and "telegram_copilot" not in names
            assert s.supervisor.worker("relay_bridge").is_alive()
    finally:
        s.close()


def test_supervisor_revives_dead_bridge_worker(tmp_path):
    s = make_service(tmp_path, telegram=False, worker_interval=0.05)
    try:
        s.start_workers()
        w = s.bridge_worker
        w.stop()
        w._stop.clear()  # simulate a thread that died without a stop request
        assert not w.is_alive()
        assert s.supervisor.revive_dead() >= 1 and w.is_alive()
    finally:
        s.close()


def test_background_telegram_worker_pushes_card_and_handles_tap(tmp_path):
    import time

    tg = FakeTG()
    s = make_service(tmp_path, tg=tg, worker_interval=0.05)
    try:
        pkg = new_deal(s)
        s.start_workers()
        deadline = time.time() + 5
        while time.time() < deadline and not tg.of("sendMessage"):
            time.sleep(0.05)
        assert tg.of("sendMessage")
        tg.updates = [{"update_id": 1, **cb(pkg.deal_id, "mute")}]
        deadline = time.time() + 5
        while time.time() < deadline and s.storage.get_deal(pkg.deal_id).status != DealStatus.MUTED:
            time.sleep(0.05)
        assert s.storage.get_deal(pkg.deal_id).status == DealStatus.MUTED
    finally:
        s.close()


def test_m1_endpoints_unchanged(client, svc):
    assert client.get("/health").json()["status"] == "ok"
    ev = make_event()
    res = client.post("/api/v1/events/reply-triaged", json=ev.model_dump(mode="json"))
    assert res.status_code == 201 and res.json()["deal"]["status"] == "PENDING_APPROVAL"
    did = res.json()["deal"]["deal_id"]
    assert client.get("/api/v1/deals/pending").json()["count"] == 1
    act = client.post(f"/api/v1/deals/{did}/action", json={"action": "approve_a"})
    assert act.status_code == 200 and act.json()["emitted"]["event_type"] == "reply.approved_send"
    assert client.get("/api/v1/config").status_code == 200


def test_m2_tables_do_not_alter_m1_stats(svc):
    assert set(svc.storage.stats()) == {
        "inbound_events", "deal_packages", "lead_cadence_state", "outbound_events", "call_briefs"}


# =========================================================================== real urllib transport (local fake Bot API)
def _fake_bot_api(handler_fn):
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            code, payload = handler_fn(self.path, body)
            raw = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def test_real_urllib_transport_roundtrip_and_http_error():
    seen = []

    def handler(path, body):
        seen.append((path, body))
        if path.endswith("/sendMessage"):
            return 200, {"ok": True, "result": {"message_id": 77}}
        return 400, {"ok": False, "error_code": 400, "description": f"Bad Request via {path}"}

    srv = _fake_bot_api(handler)
    try:
        client = TelegramClient(TOKEN, api_base=f"http://127.0.0.1:{srv.server_port}")
        assert client.send_message(ADMIN, "hello", reply_markup=build_keyboard("deal_0123456789abcdef"))["message_id"] == 77
        assert seen[0][0] == f"/bot{TOKEN}/sendMessage" and seen[0][1]["chat_id"] == ADMIN
        assert len(seen[0][1]["reply_markup"]["inline_keyboard"]) == 3
        with pytest.raises(TelegramError) as exc:
            client.answer_callback_query("abc", "x")
        assert exc.value.error_code == 400 and TOKEN not in str(exc.value)
    finally:
        srv.shutdown()


def test_real_urllib_transport_connection_refused_is_scrubbed():
    client = TelegramClient(TOKEN, api_base="http://127.0.0.1:9", timeout=1.0)
    with pytest.raises(TelegramError) as exc:
        client.get_updates()
    assert TOKEN not in str(exc.value)
