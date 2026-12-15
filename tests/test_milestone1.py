import contextlib, asyncio
import asyncio
"""SignalPulse Milestone 1 test-suite (run with ``pytest -v``)."""

import json
import threading
import time
from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from signalpulse.battlecard import build_battlecard
from signalpulse.cadence_sync import ReferralExtractor, strip_quoted
from signalpulse.context_intel import (
    ContextIntelWorker,
    company_name_from_domain,
    detect_tech_stack,
    is_safe_public_hostname,
)
from signalpulse.events import EventBus
from signalpulse.models import (
    BookingInfo,
    CadenceState,
    CompanyDossier,
    DealAction,
    DealState,
    DealStatus,
    InboundReplyEvent,
    SystemConfig,
    WorkerHeartbeat,
)
from signalpulse.objection_council import (
    HallucinationGuard,
    ObjectionAndAngleCouncil,
    classify_reply,
    word_count,
)
from signalpulse.service import (
    DEFAULT_SECRET,
    ServiceError,
    Settings,
    SignalPulseService,
    delete_db_files,
    normalize_booking,
)
from signalpulse.signing import canonical_json, sign_body, sign_hex, verify_hex, verify_signature
from signalpulse.storage import InvalidTransition, Storage
from signalpulse.worker_base import BaseWorker

_counter = {"n": 0}


# ----------------------------------------------------------------------------- helpers
def make_event(**kw) -> InboundReplyEvent:
    _counter["n"] += 1
    n = _counter["n"]
    data = {
        "lead_id": f"lead_{n}",
        "lead_name": "Sarah Lee",
        "lead_email": f"sarah{n}@acme.io",
        "company_domain": "acme.io",
        "role_title": "VP Sales",
        "original_signal": "Hiring 3 SDRs and uses HubSpot",
        "inbox_id": "inbox_1",
        "message_id": f"msg_{n}",
        "subject": "Quick question",
        "reply_text": "Sounds interesting, can you send a quick video?",
    }
    data.update(kw)
    return InboundReplyEvent(**data)


def make_service(tmp_path, council=None, name="ledger.db", **kw) -> SignalPulseService:
    settings = kw.pop("settings", None) or Settings(db_path=str(tmp_path / name))
    return SignalPulseService(
        settings=settings,
        council=council or ObjectionAndAngleCouncil(use_env=False),
        worker_interval=0.05,
        base_backoff=0.05,
        **kw,
    )


def wait_until(cond, timeout=5.0, step=0.02):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(step)
    return False


class FakeTransport:
    """Stands in for HTTPS: maps provider -> response / exception / callable."""

    def __init__(self, gemini=None, openrouter=None):
        self.responses = {"gemini": gemini, "openrouter": openrouter}
        self.calls: list[str] = []

    def __call__(self, url, headers, payload, timeout):
        provider = "gemini" if "generativelanguage" in url else "openrouter"
        self.calls.append(provider)
        r = self.responses[provider]
        if isinstance(r, Exception):
            raise r
        return r(payload) if callable(r) else r


def gemini_ok(a, b, state="WANTS_VIDEO"):
    text = json.dumps({"deal_state": state, "draft_a": a, "draft_b": b})
    return {"candidates": [{"content": {"parts": [{"text": text}]}}]}


def openrouter_ok(a, b, state="WANTS_VIDEO"):
    text = json.dumps({"deal_state": state, "draft_a": a, "draft_b": b})
    return {"choices": [{"message": {"content": text}}]}


CLEAN_A = "Hi Sarah, happy to help. Here is a short walkthrough for Acme. Grab 15 minutes here: https://cal.com/demo/15min\n\nBest,\nAlex"
CLEAN_B = "Hi Sarah, what matters more at Acme right now: faster replies or fewer lost leads?\n\nThanks,\nAlex"


@pytest.fixture
def svc(tmp_path):
    service = make_service(tmp_path)
    yield service
    service.close()


@pytest.fixture
def store(tmp_path):
    s = Storage(tmp_path / "s.db")
    yield s
    s.close()


@pytest.fixture
def intel(store):
    return ContextIntelWorker(store)


# ============================================================================= models
class TestModels:
    def test_system_config_defaults_match_spec(self):
        c = SystemConfig()
        assert c.max_draft_words == 90
        assert c.allowed_pricing_anchors == ["$1,250", "$2,500", "$3,500"]
        assert c.booking_url == "https://cal.com/demo/15min"
        assert c.relayguard_webhook_url == "http://127.0.0.1:8000/api/v1/events/approved-send"
        assert c.global_pause is False

    def test_event_rejects_bad_email(self):
        with pytest.raises(ValidationError):
            make_event(lead_email="not-an-email")

    def test_event_normalizes_email_and_domain(self):
        e = make_event(lead_email=" Sarah@Acme.IO ", company_domain="https://www.Acme.io/pricing")
        assert e.lead_email == "sarah@acme.io"
        assert e.company_domain == "acme.io"

    def test_event_naive_datetime_becomes_utc(self):
        e = make_event(received_at_utc=datetime(2026, 1, 2, 3, 4, 5))
        assert e.received_at_utc.tzinfo is not None
        assert e.received_at_utc.utcoffset().total_seconds() == 0

    def test_dedupe_key_falls_back_to_inbox_and_message(self):
        e = make_event(idempotency_key="", inbox_id="ib", message_id="mm")
        assert e.dedupe_key == "ib:mm"
        assert make_event(idempotency_key="abc").dedupe_key == "abc"

    def test_first_name_fallbacks(self):
        assert make_event(lead_name="Sarah Lee").first_name == "Sarah"
        assert make_event(lead_name="", lead_email="mark.jones@x.com").first_name == "Mark"

    def test_dossier_urgency_bounds(self):
        with pytest.raises(ValidationError):
            CompanyDossier(company_domain="a.io", urgency_score=101)
        with pytest.raises(ValidationError):
            CompanyDossier(company_domain="a.io", urgency_score=-1)

    def test_heartbeat_defaults(self):
        hb = WorkerHeartbeat(worker_name="w")
        assert hb.crash_count == 0 and hb.status == "STARTING"


# ============================================================================= storage
class TestStorage:
    def test_wal_mode_enabled(self, store):
        assert store.journal_mode == "wal"

    def test_ingest_dedupes_on_idempotency_key(self, store):
        e1 = make_event(idempotency_key="same")
        e2 = make_event(idempotency_key="same")
        assert store.ingest_reply(e1).duplicate is False
        r = store.ingest_reply(e2)
        assert r.duplicate is True and r.event_id == e1.event_id
        assert store.count_events() == 1

    def test_ingest_dedupes_on_event_id(self, store):
        e1 = make_event()
        e2 = make_event(event_id=e1.event_id)
        store.ingest_reply(e1)
        assert store.ingest_reply(e2).duplicate is True

    def test_ingest_pauses_cadence_atomically(self, store):
        e = make_event()
        store.set_cadence_state(e.lead_id, CadenceState.ACTIVE_SEQUENCE, "seed")
        r = store.ingest_reply(e)
        assert r.previous_state == "ACTIVE_SEQUENCE"
        assert r.cadence_state == "PAUSED_IN_CONVO" and r.paused_by_this_event is True
        assert store.get_cadence(e.lead_id)["paused_at_utc"] is not None

    def test_ingest_never_downgrades_booked_or_muted(self, store):
        e = make_event()
        store.set_cadence_state(e.lead_id, CadenceState.BOOKED, "seed")
        assert store.ingest_reply(e).cadence_state == "BOOKED"
        m = make_event()
        store.set_cadence_state(m.lead_id, CadenceState.MUTED, "seed")
        assert store.ingest_reply(m).cadence_state == "MUTED"

    def test_cadence_transition_rules(self, store):
        store.set_cadence_state("L", CadenceState.ACTIVE_SEQUENCE)
        store.set_cadence_state("L", CadenceState.PAUSED_IN_CONVO)
        store.set_cadence_state("L", CadenceState.BOOKED)
        with pytest.raises(InvalidTransition):
            store.set_cadence_state("L", CadenceState.ACTIVE_SEQUENCE)
        store.set_cadence_state("L", CadenceState.MUTED)
        with pytest.raises(InvalidTransition):
            store.set_cadence_state("L", CadenceState.BOOKED)

    def test_claim_event_is_exclusive_under_threads(self, store):
        e = make_event()
        store.ingest_reply(e)
        wins = []

        def go():
            wins.append(store.claim_event(e.event_id, "RECEIVED", "INTEL_RUNNING"))

        threads = [threading.Thread(target=go) for _ in range(8)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        assert wins.count(True) == 1

    def test_concurrent_duplicate_webhooks_process_once(self, store):
        base = make_event(idempotency_key="dup-key")
        results = []

        def go():
            clone = make_event(idempotency_key="dup-key")
            results.append(store.ingest_reply(clone).duplicate)

        store.ingest_reply(base)
        threads = [threading.Thread(target=go) for _ in range(8)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        assert all(results) and store.count_events() == 1

    def test_claim_next_event_orders_fifo(self, store):
        a, b = make_event(), make_event()
        store.ingest_reply(a)
        time.sleep(0.002)
        store.ingest_reply(b)
        assert store.claim_next_event("RECEIVED", "INTEL_RUNNING")["event_id"] == a.event_id
        assert store.claim_next_event("RECEIVED", "INTEL_RUNNING")["event_id"] == b.event_id
        assert store.claim_next_event("RECEIVED", "INTEL_RUNNING") is None

    def test_stale_claims_are_released(self, store):
        e = make_event()
        store.ingest_reply(e)
        store.claim_event(e.event_id, "RECEIVED", "INTEL_RUNNING")
        time.sleep(0.05)
        assert store.release_stale_claims(max_age_s=0.01) == 1
        assert store.get_event(e.event_id)["status"] == "RECEIVED"

    def test_config_roundtrip(self, store):
        assert store.get_config().global_pause is False
        cfg = store.get_config()
        cfg.global_pause = True
        cfg.max_draft_words = 70
        store.save_config(cfg)
        again = store.get_config()
        assert again.global_pause is True and again.max_draft_words == 70

    def test_outbox_is_idempotent(self, store):
        row1, c1 = store.enqueue_outbound("x.event", {"a": 1}, "key-1", "sig")
        row2, c2 = store.enqueue_outbound("x.event", {"a": 2}, "key-1", "sig2")
        assert c1 is True and c2 is False and row1["outbox_id"] == row2["outbox_id"]

    def test_worker_health_upsert(self, store):
        store.upsert_heartbeat(WorkerHeartbeat(worker_name="w1", status="RUNNING", processed_count=3))
        store.upsert_heartbeat(WorkerHeartbeat(worker_name="w1", status="BACKOFF", processed_count=4, crash_count=1))
        hbs = store.list_heartbeats()
        assert len(hbs) == 1 and hbs[0].status == "BACKOFF" and hbs[0].crash_count == 1

    def test_state_survives_reopen(self, tmp_path):
        path = tmp_path / "persist.db"
        s1 = Storage(path)
        e = make_event()
        s1.ingest_reply(e)
        s1.close()
        s2 = Storage(path)
        assert s2.get_event(e.event_id) is not None
        s2.close()


# ============================================================================= context intel
class TestContextIntel:
    def test_dossier_is_deterministic(self, intel):
        e = make_event()
        assert intel.build_dossier(e) == intel.build_dossier(e)

    def test_dossier_fields_are_valid(self, intel):
        d = intel.build_dossier(make_event())
        assert d.company_name == "Acme"
        assert 0 <= d.urgency_score <= 100
        assert d.employee_band and d.pricing_model and d.open_roles_summary
        assert d.detected_tech_stack == sorted(set(d.detected_tech_stack))

    def test_tech_stack_detected_from_signal(self, intel):
        e = make_event(original_signal="They run Salesforce, Apollo and Clay for outbound")
        assert {"Salesforce", "Apollo", "Clay"} <= set(intel.build_dossier(e).detected_tech_stack)

    def test_tech_detection_ignores_substrings(self):
        assert detect_tech_stack("we love claymation and snapollo") == []

    def test_hiring_signal_raises_urgency(self, intel):
        quiet = intel.build_dossier(make_event(original_signal="general interest"))
        hot = intel.build_dossier(make_event(original_signal="Hiring SDRs and RevOps, raised Series A, scaling outbound"))
        assert hot.urgency_score > quiet.urgency_score + 20

    def test_hiring_summary_mentions_sdr(self, intel):
        d = intel.build_dossier(make_event(original_signal="hiring SDRs"))
        assert "SDR" in d.open_roles_summary

    def test_company_name_from_domain(self):
        assert company_name_from_domain("acme-corp.io") == "Acme Corp"
        assert company_name_from_domain("www.globex.com") == "Globex"

    def test_ssrf_guard_rejects_unsafe_hosts(self):
        for bad in ["localhost", "127.0.0.1", "10.0.0.5", "intranet.local", "x", "a b.com"]:
            assert is_safe_public_hostname(bad) is False
        assert is_safe_public_hostname("acme.io") is True

    def test_live_fetch_merges_real_signals(self, store):
        html = "<html>HubSpot forms, Salesloft. We're hiring - see /careers</html>"
        w = ContextIntelWorker(store, live_fetch=True, fetcher=lambda d: html)
        d = w.build_dossier(make_event(original_signal="general interest"))
        assert {"HubSpot", "Salesloft"} <= set(d.detected_tech_stack)
        assert "Careers page" in d.open_roles_summary

    def test_live_fetch_failure_falls_back_offline(self, store):
        offline = ContextIntelWorker(store).build_dossier(make_event(lead_id="x", message_id="x"))
        e = make_event(lead_id="x", message_id="x")
        failing = ContextIntelWorker(store, live_fetch=True, fetcher=lambda d: None).build_dossier(e)
        assert failing.company_domain == offline.company_domain
        assert failing.detected_tech_stack == offline.detected_tech_stack

    def test_live_fetch_exception_is_swallowed(self, store):
        def boom(domain):
            raise RuntimeError("network down")

        w = ContextIntelWorker(store, live_fetch=True, fetcher=boom)
        assert w.build_dossier(make_event()).company_name == "Acme"

    def test_worker_run_once_moves_event_to_intel_ready(self, store):
        w = ContextIntelWorker(store)
        e = make_event()
        store.ingest_reply(e)
        assert w.run_once() == 1
        assert store.get_event(e.event_id)["status"] == "INTEL_READY"
        assert store.get_event_dossier(e.event_id).company_name == "Acme"


# ============================================================================= classification
CLASSIFY_CASES = [
    ("Can you send a quick video?", DealState.WANTS_VIDEO),
    ("Send me more info please", DealState.WANTS_VIDEO),
    ("Sounds interesting, tell me more", DealState.WANTS_VIDEO),
    ("How much does it cost?", DealState.ASKING_PRICE),
    ("What's your pricing?", DealState.ASKING_PRICE),
    ("Can you send a quote?", DealState.ASKING_PRICE),
    ("We already use HubSpot for this.", DealState.USING_COMPETITOR),
    ("We're happy with our current provider.", DealState.USING_COMPETITOR),
    ("Currently under contract with Outreach.", DealState.USING_COMPETITOR),
    ("Not right now, reach out next quarter.", DealState.TIMING_LATER),
    ("Circle back after the holidays", DealState.TIMING_LATER),
    ("Too busy at the moment, let's revisit in March", DealState.TIMING_LATER),
    ("Talk to Mark, mark@company.com", DealState.REFERRAL),
    ("You should speak with Priya (priya.shah@acme.io)", DealState.REFERRAL),
    ("I'm not the right person, contact dana@acme.io", DealState.REFERRAL),
    ("Let's book a call, send your calendar link", DealState.READY_TO_BOOK),
    ("When can we talk this week?", DealState.READY_TO_BOOK),
    ("Happy to hop on a call Thursday", DealState.READY_TO_BOOK),
    ("Please unsubscribe me", DealState.UNSUBSCRIBE),
    ("Remove me from your list", DealState.UNSUBSCRIBE),
    ("Not interested, no thanks", DealState.UNSUBSCRIBE),
    ("Stop emailing me", DealState.UNSUBSCRIBE),
]


class TestClassification:
    @pytest.mark.parametrize("text,expected", CLASSIFY_CASES)
    def test_state_classification(self, text, expected):
        assert classify_reply(make_event(reply_text=text)).state == expected

    def test_all_seven_states_are_reachable(self):
        assert {s for _, s in CLASSIFY_CASES} == set(DealState)

    def test_price_beats_competitor_mention(self):
        assert classify_reply(make_event(reply_text="We use Apollo, how much is yours?")).state == DealState.ASKING_PRICE

    def test_soft_decline_with_timing_is_not_unsubscribe(self):
        r = classify_reply(make_event(reply_text="Not interested right now, maybe next quarter"))
        assert r.state == DealState.TIMING_LATER

    def test_quoted_history_is_ignored(self):
        text = "Sounds interesting, tell me more\n\n> On Mon Bob wrote:\n> please unsubscribe me"
        assert classify_reply(make_event(reply_text=text)).state == DealState.WANTS_VIDEO

    def test_unclear_reply_falls_back_with_low_confidence(self):
        r = classify_reply(make_event(reply_text="Thanks."))
        assert r.state == DealState.WANTS_VIDEO and r.confident is False

    def test_competitor_name_is_extracted(self):
        assert classify_reply(make_event(reply_text="We already use Salesloft")).competitor == "Salesloft"

    def test_intent_score_ordering(self, intel):
        council = ObjectionAndAngleCouncil(use_env=False)
        cfg = SystemConfig()

        def score(text):
            e = make_event(reply_text=text, lead_id="same", message_id="same-" + text[:5])
            return council.deliberate(e, intel.build_dossier(e), cfg).intent_score

        book = score("Let's book a call, send your calendar link")
        price = score("How much does it cost?")
        timing = score("Not right now, reach out next quarter.")
        unsub = score("Please unsubscribe me")
        assert book > price > timing > unsub == 0.0


# ============================================================================= hallucination guard
class TestGuard:
    def setup_method(self, method=None):
        pass

    @staticmethod
    def ctx():
        e = make_event()
        d = CompanyDossier(company_domain="acme.io", company_name="Acme", detected_tech_stack=["HubSpot"])
        return e, d, HallucinationGuard(SystemConfig())

    def test_clean_draft_passes(self):
        e, d, g = self.ctx()
        assert g.verify(CLEAN_A, e, d) == []
        assert g.verify(CLEAN_B, e, d) == []

    def test_unverified_price_is_flagged(self):
        e, d, g = self.ctx()
        v = g.verify("Hi Sarah, we charge $9,999 for Acme.", e, d)
        assert any(x.startswith("unverified_price") for x in v)

    def test_allowed_price_anchor_passes(self):
        e, d, g = self.ctx()
        assert g.verify("Hi Sarah, plans for Acme start at $2,500.", e, d) == []

    def test_price_formatting_must_match_anchor_exactly(self):
        e, d, g = self.ctx()
        assert g.verify("Hi Sarah, plans start at $2500.", e, d)

    def test_wrong_booking_link_is_flagged(self):
        e, d, g = self.ctx()
        v = g.verify("Hi Sarah, book at https://evil.example.com/demo", e, d)
        assert any(x.startswith("unverified_link") for x in v)

    def test_booking_link_with_trailing_punctuation_passes(self):
        e, d, g = self.ctx()
        assert g.verify("Hi Sarah, book here: https://cal.com/demo/15min.", e, d) == []

    def test_unknown_email_flagged_but_referred_email_allowed(self):
        e, d, g = self.ctx()
        text = "Hi Sarah, I'll write to mark@globex.com today."
        assert any(x.startswith("unverified_email") for x in g.verify(text, e, d))
        assert g.verify(text, e, d, extra_allowed_emails=("mark@globex.com",)) == []

    def test_role_mismatch_flagged(self):
        e, d, g = self.ctx()
        v = g.verify("Hi Sarah, as Director of Marketing you will love this.", e, d)
        assert any(x.startswith("role_mismatch") for x in v)

    def test_matching_role_passes(self):
        e, d, g = self.ctx()
        assert g.verify("Hi Sarah, as VP Sales you will love this.", e, d) == []

    def test_unverified_company_name_flagged(self):
        e, d, g = self.ctx()
        v = g.verify("Hi Sarah, teams like Globex trust us.", e, d)
        assert "unverified_entity:Globex" in v

    def test_wrong_greeting_name_flagged(self):
        e, d, g = self.ctx()
        assert "unverified_entity:Marcus" in g.verify("Hi Marcus, quick note about Acme.", e, d)

    def test_unverified_domain_flagged(self):
        e, d, g = self.ctx()
        assert any(x.startswith("unverified_domain") for x in g.verify("Hi Sarah, see globex.com for details.", e, d))

    def test_over_length_flagged(self):
        e, d, g = self.ctx()
        long_text = "Hi Sarah, " + " ".join(["word"] * 95)
        assert any(x.startswith("too_long") for x in g.verify(long_text, e, d))

    def test_empty_draft_flagged(self):
        e, d, g = self.ctx()
        assert g.verify("   ", e, d) == ["empty_draft"]


# ============================================================================= council + drafts
class TestCouncil:
    @pytest.mark.parametrize("state", [s.value for s in DealState])
    def test_drafts_under_90_words_and_guard_clean_for_every_state(self, state, intel):
        council = ObjectionAndAngleCouncil(use_env=False)
        cfg = SystemConfig()
        sample = {
            "WANTS_VIDEO": "Can you send a quick video?",
            "ASKING_PRICE": "How much does it cost?",
            "USING_COMPETITOR": "We already use HubSpot for this.",
            "TIMING_LATER": "Not right now, reach out next quarter.",
            "REFERRAL": "Talk to Mark Chen, mark.chen@acme.io",
            "READY_TO_BOOK": "Let's book a call, send your calendar link",
            "UNSUBSCRIBE": "Please unsubscribe me",
        }[state]
        for i in range(8):  # exercises both template variants
            e = make_event(reply_text=sample, event_id=f"evt_variant_{i}")
            r = council.deliberate(e, intel.build_dossier(e), cfg)
            assert r.deal_state.value == state
            assert word_count(r.draft_a) < 90 and word_count(r.draft_b) < 90
            assert r.guard_passed, r.violations

    def test_both_template_variants_are_used(self, intel):
        council = ObjectionAndAngleCouncil(use_env=False)
        drafts = set()
        for i in range(10):
            e = make_event(event_id=f"evt_v_{i}")
            drafts.add(council.deliberate(e, intel.build_dossier(e), SystemConfig()).draft_a)
        assert len(drafts) == 2

    def test_pricing_draft_uses_only_allowed_anchor(self, intel):
        council = ObjectionAndAngleCouncil(use_env=False)
        e = make_event(reply_text="How much does it cost?")
        r = council.deliberate(e, intel.build_dossier(e), SystemConfig())
        assert any(a in r.draft_a + r.draft_b for a in SystemConfig().allowed_pricing_anchors)

    def test_custom_word_limit_is_respected(self, intel):
        council = ObjectionAndAngleCouncil(use_env=False)
        e = make_event()
        cfg = SystemConfig(max_draft_words=25)
        r = council.deliberate(e, intel.build_dossier(e), cfg)
        assert r.guard_passed is False and any("too_long" in v for v in r.violations)

    def test_no_keys_means_simulated_council(self, intel):
        council = ObjectionAndAngleCouncil(use_env=False)
        assert council.mode == "simulated_council"
        e = make_event()
        assert council.deliberate(e, intel.build_dossier(e), SystemConfig()).provider_used == "simulated_council"

    def test_env_keys_are_picked_up(self, monkeypatch):
        monkeypatch.setenv("GEMINI_API_KEY", "g-key")
        monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
        council = ObjectionAndAngleCouncil()
        assert council.mode == "live" and [t.name for t in council.tiers] == ["gemini"]

    def test_tier1_gemini_is_used_when_valid(self, intel):
        ft = FakeTransport(gemini=gemini_ok(CLEAN_A, CLEAN_B))
        council = ObjectionAndAngleCouncil("g", "o", transport=ft, use_env=False)
        e = make_event()
        r = council.deliberate(e, intel.build_dossier(e), SystemConfig())
        assert r.provider_used == "gemini" and r.draft_a == CLEAN_A and ft.calls == ["gemini"]

    def test_failover_gemini_error_to_openrouter(self, intel):
        ft = FakeTransport(gemini=RuntimeError("boom"), openrouter=openrouter_ok(CLEAN_A, CLEAN_B))
        from signalpulse.objection_council import ProviderError

        ft.responses["gemini"] = ProviderError("HTTP 429")
        council = ObjectionAndAngleCouncil("g", "o", transport=ft, use_env=False)
        e = make_event()
        r = council.deliberate(e, intel.build_dossier(e), SystemConfig())
        assert r.provider_used == "openrouter" and ft.calls == ["gemini", "openrouter"]
        assert any("gemini:failed" in line for line in r.log)

    def test_failover_both_tiers_fail_to_playbook(self, intel):
        from signalpulse.objection_council import ProviderError

        ft = FakeTransport(gemini=ProviderError("HTTP 500"), openrouter=ProviderError("HTTP 503"))
        council = ObjectionAndAngleCouncil("g", "o", transport=ft, use_env=False)
        e = make_event()
        r = council.deliberate(e, intel.build_dossier(e), SystemConfig())
        assert r.provider_used == "deterministic_playbook" and r.guard_passed

    def test_hallucinating_llm_is_rejected_then_next_tier_used(self, intel):
        bad = "Hi Sarah, Acme saves $9,999 a month. See https://evil.example.com now."
        ft = FakeTransport(gemini=gemini_ok(bad, CLEAN_B), openrouter=openrouter_ok(CLEAN_A, CLEAN_B))
        council = ObjectionAndAngleCouncil("g", "o", transport=ft, use_env=False)
        e = make_event()
        r = council.deliberate(e, intel.build_dossier(e), SystemConfig())
        assert r.provider_used == "openrouter"
        assert any("gemini:rejected_by_guard" in line for line in r.log)

    def test_overlong_llm_draft_is_rejected(self, intel):
        long_a = "Hi Sarah, " + " ".join(["great"] * 100)
        ft = FakeTransport(gemini=gemini_ok(long_a, CLEAN_B))
        council = ObjectionAndAngleCouncil("g", transport=ft, use_env=False)
        e = make_event()
        r = council.deliberate(e, intel.build_dossier(e), SystemConfig())
        assert r.provider_used == "deterministic_playbook" and word_count(r.draft_a) < 90

    def test_malformed_llm_output_falls_back(self, intel):
        ft = FakeTransport(gemini={"candidates": []})
        council = ObjectionAndAngleCouncil("g", transport=ft, use_env=False)
        e = make_event()
        assert council.deliberate(e, intel.build_dossier(e), SystemConfig()).provider_used == "deterministic_playbook"

    def test_unsubscribe_never_calls_llm(self, intel):
        ft = FakeTransport(gemini=gemini_ok(CLEAN_A, CLEAN_B))
        council = ObjectionAndAngleCouncil("g", transport=ft, use_env=False)
        e = make_event(reply_text="Please unsubscribe me")
        r = council.deliberate(e, intel.build_dossier(e), SystemConfig())
        assert ft.calls == [] and r.deal_state == DealState.UNSUBSCRIBE

    def test_rule_classifier_overrides_llm_state_when_confident(self, intel):
        ft = FakeTransport(gemini=gemini_ok(CLEAN_A, CLEAN_B, state="TIMING_LATER"))
        council = ObjectionAndAngleCouncil("g", transport=ft, use_env=False)
        e = make_event(reply_text="How much does it cost?")
        assert council.deliberate(e, intel.build_dossier(e), SystemConfig()).deal_state == DealState.ASKING_PRICE

    def test_deliberation_is_deterministic_offline(self, intel):
        council = ObjectionAndAngleCouncil(use_env=False)
        e = make_event()
        d = intel.build_dossier(e)
        a = council.deliberate(e, d, SystemConfig())
        b = council.deliberate(e, d, SystemConfig())
        assert (a.draft_a, a.draft_b, a.intent_score) == (b.draft_a, b.draft_b, b.intent_score)


# ============================================================================= cadence + referral
class TestCadenceAndReferral:
    def test_kill_switch_pauses_active_lead_immediately(self, svc):
        e = make_event()
        svc.cadence.register_lead(e.lead_id, e.lead_email, e.company_domain)
        assert svc.cadence.should_send_cold_step(e.lead_id) is True
        result, ms = svc.cadence.on_reply(e)
        assert result.paused_by_this_event is True
        assert svc.cadence.get_state(e.lead_id) == "PAUSED_IN_CONVO"
        assert svc.cadence.should_send_cold_step(e.lead_id) is False
        assert ms < 1000

    def test_kill_switch_creates_row_for_unknown_lead(self, svc):
        e = make_event()
        svc.cadence.on_reply(e)
        assert svc.cadence.get_state(e.lead_id) == "PAUSED_IN_CONVO"

    def test_kill_switch_publishes_telemetry(self, svc):
        sub = svc.bus.subscribe()
        e = make_event()
        svc.cadence.on_reply(e)
        types = []
        while (m := sub.get_nowait()) is not None:
            types.append(m["type"])
        assert "reply.received" in types and "cadence.paused" in types

    def test_duplicate_reply_does_not_republish(self, svc):
        e = make_event()
        svc.cadence.on_reply(e)
        sub = svc.bus.subscribe()
        svc.cadence.on_reply(make_event(idempotency_key=e.dedupe_key, lead_id=e.lead_id))
        assert sub.get_nowait() is None

    def test_cold_step_blocked_when_booked_or_muted_or_global_pause(self, svc):
        svc.cadence.register_lead("L1")
        assert svc.cadence.should_send_cold_step("L1") is True
        svc.update_config({"global_pause": True})
        assert svc.cadence.should_send_cold_step("L1") is False
        svc.update_config({"global_pause": False})
        svc.cadence.mark_booked("L1")
        assert svc.cadence.should_send_cold_step("L1") is False

    def test_referral_extracts_name_and_email(self):
        refs = ReferralExtractor().extract(make_event(reply_text="Talk to Mark, mark@company.com"))
        assert len(refs) == 1 and refs[0].email == "mark@company.com" and refs[0].name == "Mark"

    def test_referral_name_falls_back_to_email_local_part(self):
        refs = ReferralExtractor().extract(make_event(reply_text="Please contact priya.shah@acme.io"))
        assert refs[0].name == "Priya Shah"

    def test_referral_handles_multiple_contacts(self):
        text = "Best to speak with Dana (dana@acme.io) and cc'ing Lee, lee@acme.io."
        assert {r.email for r in ReferralExtractor().extract(make_event(reply_text=text))} == {"dana@acme.io", "lee@acme.io"}

    def test_referral_ignores_senders_own_email(self):
        e = make_event(lead_email="sarah@acme.io", reply_text="Contact me at sarah@acme.io or talk to mark@acme.io")
        assert [r.email for r in ReferralExtractor().extract(e)] == ["mark@acme.io"]

    def test_referral_ignores_quoted_text_and_noreply(self):
        e = make_event(reply_text="Thanks!\n\n> talk to bob@old.com\nOn Mon, Sam wrote:\nask joe@old.com")
        assert ReferralExtractor().extract(e) == []
        assert ReferralExtractor().extract(make_event(reply_text="contact noreply@acme.io")) == []

    def test_email_without_referral_cue_is_not_a_referral(self):
        assert ReferralExtractor().extract(make_event(reply_text="My new address is jo@acme.io")) == []

    def test_strip_quoted_removes_history_and_signature(self):
        assert strip_quoted("Hello\n> quoted\n-- \nSig") == "Hello"

    def test_referral_event_is_queued_once(self, svc):
        e = make_event(reply_text="Talk to Mark, mark@company.com")
        svc.handle_reply_triaged(e)
        rows = svc.storage.list_outbound("referral.discovered")
        assert len(rows) == 1
        payload = json.loads(rows[0]["payload_json"])
        assert payload["referred_email"] == "mark@company.com" and payload["referred_by_lead_id"] == e.lead_id
        svc.handle_reply_triaged(make_event(idempotency_key=e.dedupe_key, reply_text=e.reply_text))
        assert len(svc.storage.list_outbound("referral.discovered")) == 1

    def test_referral_package_records_referred_email(self, svc):
        out = svc.handle_reply_triaged(make_event(reply_text="Talk to Mark, mark@company.com"))
        assert out["deal"]["deal_state"] == "REFERRAL"
        assert out["deal"]["referred_emails"] == ["mark@company.com"]
        assert out["deal"]["hallucination_check_passed"] is True


# ============================================================================= workers
class Flaky(BaseWorker):
    name = "flaky"

    def __init__(self, storage, fail_times, **kw):
        super().__init__(storage, **kw)
        self.fail_times = fail_times
        self.calls = 0

    def run_once(self):
        self.calls += 1
        if self.calls <= self.fail_times:
            raise RuntimeError("synthetic crash")
        return 1


class TestWorkers:
    def test_backoff_is_exponential_and_capped(self, store):
        w = Flaky(store, 0, base_backoff=1.0, max_backoff=8.0)
        assert [w.compute_backoff(n) for n in range(0, 7)] == [0.0, 1.0, 2.0, 4.0, 8.0, 8.0, 8.0]

    def test_step_records_crash_and_returns_backoff(self, store):
        w = Flaky(store, 3, base_backoff=1.0, max_backoff=30.0)
        delays = [w.step() for _ in range(3)]
        assert delays == [1.0, 2.0, 4.0]
        assert w.crash_count == 3 and w.status == "BACKOFF" and "synthetic crash" in w.last_error

    def test_success_resets_backoff(self, store):
        w = Flaky(store, 2, base_backoff=1.0, interval=0.5)
        w.step()
        w.step()
        assert w.step() == 0.5
        assert w.consecutive_failures == 0 and w.status == "RUNNING" and w.processed_count == 1

    def test_crash_writes_heartbeat_and_event(self, store):
        bus = EventBus()
        sub = bus.subscribe()
        w = Flaky(store, 1, bus=bus)
        w.step()
        hb = store.list_heartbeats()[0]
        assert hb.status == "BACKOFF" and hb.crash_count == 1
        assert sub.get_nowait()["type"] == "worker.crashed"

    def test_threaded_worker_recovers_from_crashes(self, store):
        w = Flaky(store, 2, interval=0.01, base_backoff=0.01, max_backoff=0.05)
        w.start()
        assert wait_until(lambda: w.processed_count >= 2)
        w.stop()
        assert w.crash_count == 2 and not w.is_alive()

    def test_supervisor_revives_dead_worker(self, store):
        w = Flaky(store, 0, interval=0.01)
        from signalpulse.workers import WorkerSupervisor

        sup = WorkerSupervisor([w], store, check_interval=0.05)
        assert w.is_alive() is False
        assert sup.revive_dead() == 1
        assert w.is_alive() is True and w.restart_count == 1
        sup.stop()

    def test_supervisor_does_not_revive_stopped_worker(self, store):
        w = Flaky(store, 0, interval=0.01)
        from signalpulse.workers import WorkerSupervisor

        sup = WorkerSupervisor([w], store)
        w.start()
        w.stop()
        assert sup.revive_dead() == 0

    def test_pipeline_runs_end_to_end_in_background(self, tmp_path):
        svc = make_service(tmp_path)
        try:
            e = make_event()
            svc.cadence.on_reply(e)
            svc.start_workers()
            assert wait_until(lambda: svc.storage.get_deal_by_event(e.event_id) is not None)
            pkg = svc.storage.get_deal_by_event(e.event_id)
            assert pkg.status == DealStatus.PENDING_APPROVAL and pkg.provider_used == "simulated_council"
            names = {h.worker_name for h in svc.storage.list_heartbeats()}
            assert {"context_intel", "deal_council", "cadence_watchdog", "relay_bridge"} <= names
        finally:
            svc.close()

    def test_watchdog_repauses_active_lead_with_reply(self, svc):
        e = make_event()
        svc.storage.ingest_reply(e)
        svc.storage._exec("UPDATE lead_cadence_state SET state='ACTIVE_SEQUENCE' WHERE lead_id=?", (e.lead_id,))
        assert svc.watchdog.run_once() >= 1
        assert svc.cadence.get_state(e.lead_id) == "PAUSED_IN_CONVO"

    def test_global_pause_stops_background_processing(self, svc):
        svc.update_config({"global_pause": True})
        e = make_event()
        svc.storage.ingest_reply(e)
        assert svc.intel.run_once() == 0 and svc.council_worker.run_once() == 0
        svc.update_config({"global_pause": False})
        assert svc.intel.run_once() == 1 and svc.council_worker.run_once() == 1

    def test_poison_event_fails_after_max_attempts(self, svc, monkeypatch):
        e = make_event()
        svc.storage.ingest_reply(e)

        def boom(event):
            raise RuntimeError("bad dossier")

        monkeypatch.setattr(svc.intel, "build_dossier", boom)
        for _ in range(6):
            try:
                svc.intel.run_once()
            except RuntimeError:
                pass
        assert svc.storage.get_event(e.event_id)["status"] == "FAILED"


# ============================================================================= signing
class TestSigning:
    def test_sign_and_verify_roundtrip(self):
        body = canonical_json({"b": 2, "a": 1})
        assert body == b'{"a":1,"b":2}'
        assert verify_signature("s3cret", body, sign_body("s3cret", body))

    def test_tampered_body_or_wrong_secret_fails(self):
        sig = sign_body("s3cret", b"hello")
        assert not verify_signature("s3cret", b"hellp", sig)
        assert not verify_signature("other", b"hello", sig)

    def test_stale_timestamp_rejected(self):
        sig = sign_body("s", b"x", timestamp=1000)
        assert not verify_signature("s", b"x", sig, tolerance_s=300, now=5000)
        assert verify_signature("s", b"x", sig, tolerance_s=300, now=1100)

    def test_malformed_headers_rejected(self):
        for h in [None, "", "garbage", "t=abc,v1=ff", "t=1"]:
            assert not verify_signature("s", b"x", h)

    def test_hex_signature_with_prefix(self):
        sig = sign_hex("k", b"body")
        assert verify_hex("k", b"body", sig) and verify_hex("k", b"body", "sha256=" + sig)
        assert not verify_hex("k", b"body", "00" * 32)


# ============================================================================= service: ingest + actions
class TestServiceActions:
    def test_reply_creates_pending_package(self, svc):
        out = svc.handle_reply_triaged(make_event())
        assert out["status"] == "processed" and out["duplicate"] is False
        deal = out["deal"]
        assert deal["status"] == "PENDING_APPROVAL" and deal["hallucination_check_passed"] is True
        assert out["cadence_state"] == "PAUSED_IN_CONVO"

    def test_duplicate_webhook_returns_same_deal_without_reprocessing(self, svc):
        e = make_event(idempotency_key="idem-1")
        first = svc.handle_reply_triaged(e)
        second = svc.handle_reply_triaged(make_event(idempotency_key="idem-1"))
        assert second["duplicate"] is True and second["deal"]["deal_id"] == first["deal"]["deal_id"]
        assert len(svc.storage.list_deals()) == 1

    def test_unsubscribe_is_auto_stopped_and_mutes_cadence(self, svc):
        e = make_event(reply_text="Please unsubscribe me")
        out = svc.handle_reply_triaged(e)
        assert out["deal"]["status"] == "AUTO_STOPPED"
        assert svc.cadence.get_state(e.lead_id) == "MUTED"
        with pytest.raises(ServiceError) as exc:
            svc.apply_action(out["deal"]["deal_id"], "approve_a")
        assert exc.value.status_code == 409

    def test_approve_a_emits_signed_payload(self, svc):
        e = make_event()
        deal = svc.handle_reply_triaged(e)["deal"]
        res = svc.apply_action(deal["deal_id"], DealAction.approve_a)
        assert res["deal"]["status"] == "APPROVED_A" and res["deal"]["approved_body"] == deal["draft_a_direct"]
        em = res["emitted"]
        assert em["event_type"] == "reply.approved_send"
        assert em["payload"]["body"] == deal["draft_a_direct"]
        assert em["payload"]["lead_email"] == e.lead_email and em["payload"]["subject"] == "Re: Quick question"
        assert em["payload"]["in_reply_to_message_id"] == e.message_id
        assert verify_signature(DEFAULT_SECRET, canonical_json(em["payload"]), em["signature"])

    def test_approve_b_uses_consultative_draft(self, svc):
        deal = svc.handle_reply_triaged(make_event())["deal"]
        res = svc.apply_action(deal["deal_id"], "approve_b")
        assert res["deal"]["status"] == "APPROVED_B" and res["emitted"]["payload"]["body"] == deal["draft_b_consultative"]

    def test_subject_not_double_prefixed(self, svc):
        deal = svc.handle_reply_triaged(make_event(subject="Re: hello"))["deal"]
        assert svc.apply_action(deal["deal_id"], "approve_a")["emitted"]["payload"]["subject"] == "Re: hello"

    def test_custom_edit_saves_and_emits(self, svc):
        deal = svc.handle_reply_triaged(make_event())["deal"]
        body = "Hi Sarah, thanks for the quick reply. Does Thursday work for a call?\n\nBest,\nAlex"
        res = svc.apply_action(deal["deal_id"], "custom_edit", body=body)
        assert res["deal"]["status"] == "CUSTOM_EDITED" and res["emitted"]["payload"]["body"] == body

    def test_custom_edit_requires_body(self, svc):
        deal = svc.handle_reply_triaged(make_event())["deal"]
        with pytest.raises(ServiceError) as exc:
            svc.apply_action(deal["deal_id"], "custom_edit", body="  ")
        assert exc.value.status_code == 422

    def test_custom_edit_rejected_by_guard_unless_overridden(self, svc):
        deal = svc.handle_reply_triaged(make_event())["deal"]
        bad = "Hi Sarah, it costs $99,999 per seat."
        with pytest.raises(ServiceError) as exc:
            svc.apply_action(deal["deal_id"], "custom_edit", body=bad)
        assert exc.value.status_code == 422 and exc.value.detail["violations"]
        res = svc.apply_action(deal["deal_id"], "custom_edit", body=bad, override_guard=True)
        assert res["deal"]["status"] == "CUSTOM_EDITED"

    def test_inject_booking_contains_booking_link(self, svc):
        deal = svc.handle_reply_triaged(make_event(reply_text="How much does it cost?"))["deal"]
        res = svc.apply_action(deal["deal_id"], "inject_booking")
        body = res["emitted"]["payload"]["body"]
        assert "https://cal.com/demo/15min" in body and word_count(body) < 90

    def test_inject_booking_respects_custom_booking_url(self, svc):
        svc.update_config({"booking_url": "https://cal.com/me/30min"})
        deal = svc.handle_reply_triaged(make_event(reply_text="Sounds interesting, tell me more"))["deal"]
        body = svc.apply_action(deal["deal_id"], "inject_booking")["emitted"]["payload"]["body"]
        assert "https://cal.com/me/30min" in body and "cal.com/demo" not in body

    def test_mute_updates_cadence_and_emits_nothing(self, svc):
        e = make_event()
        deal = svc.handle_reply_triaged(e)["deal"]
        res = svc.apply_action(deal["deal_id"], "mute")
        assert res["deal"]["status"] == "MUTED" and res["emitted"] is None
        assert svc.cadence.get_state(e.lead_id) == "MUTED"
        assert svc.storage.list_outbound("reply.approved_send") == []

    def test_double_action_is_rejected(self, svc):
        deal = svc.handle_reply_triaged(make_event())["deal"]
        svc.apply_action(deal["deal_id"], "approve_a")
        with pytest.raises(ServiceError) as exc:
            svc.apply_action(deal["deal_id"], "approve_b")
        assert exc.value.status_code == 409
        assert len(svc.storage.list_outbound("reply.approved_send")) == 1

    def test_unknown_deal_and_unknown_action(self, svc):
        with pytest.raises(ServiceError) as e1:
            svc.apply_action("deal_missing", "approve_a")
        assert e1.value.status_code == 404
        deal = svc.handle_reply_triaged(make_event())["deal"]
        with pytest.raises(ServiceError) as e2:
            svc.apply_action(deal["deal_id"], "explode")
        assert e2.value.status_code == 422

    def test_global_pause_blocks_sends_but_not_ingest(self, svc):
        svc.update_config({"global_pause": True})
        e = make_event()
        out = svc.handle_reply_triaged(e)
        assert out["status"] == "queued_global_pause" and out["deal"] is None
        assert out["cadence_state"] == "PAUSED_IN_CONVO"  # kill-switch still fires
        svc.update_config({"global_pause": False})
        deal = svc.handle_reply_triaged(make_event())["deal"]
        svc.update_config({"global_pause": True})
        with pytest.raises(ServiceError) as exc:
            svc.apply_action(deal["deal_id"], "approve_a")
        assert exc.value.status_code == 423

    def test_guard_failed_draft_cannot_be_approved_directly(self, tmp_path):
        s = make_service(tmp_path, name="small.db")
        try:
            s.update_config({"max_draft_words": 20})
            deal = s.handle_reply_triaged(make_event())["deal"]
            assert deal["hallucination_check_passed"] is False
            with pytest.raises(ServiceError) as exc:
                s.apply_action(deal["deal_id"], "approve_a")
            assert exc.value.status_code == 409
        finally:
            s.close()

    def test_update_config_validates(self, svc):
        with pytest.raises(ServiceError):
            svc.update_config({"nonsense": 1})
        with pytest.raises(ServiceError):
            svc.update_config({"max_draft_words": 5})
        assert svc.update_config({"sender_name": "Priya"}).sender_name == "Priya"

    def test_webhook_delivery_success_is_signed(self, tmp_path):
        sent = []

        def fake_post(url, headers, body, timeout):
            sent.append((url, headers, body))
            return 200

        s = make_service(tmp_path, name="d.db", settings=Settings(db_path=str(tmp_path / "d.db"), deliver_webhooks=True),
                         http_post=fake_post)
        try:
            deal = s.handle_reply_triaged(make_event())["deal"]
            res = s.apply_action(deal["deal_id"], "approve_a")
            assert res["emitted"]["delivery_status"] == "DELIVERED"
            url, headers, body = sent[0]
            assert url == "http://127.0.0.1:8000/api/v1/events/approved-send"
            assert headers["X-SignalPulse-Event"] == "reply.approved_send"
            assert verify_signature(DEFAULT_SECRET, body, headers["X-SignalPulse-Signature"])
        finally:
            s.close()

    def test_webhook_delivery_failure_is_retried_by_watchdog(self, tmp_path):
        state = {"code": 500}

        def flaky_post(url, headers, body, timeout):
            return state["code"]

        s = make_service(tmp_path, name="r.db", settings=Settings(db_path=str(tmp_path / "r.db"), deliver_webhooks=True),
                         http_post=flaky_post)
        try:
            deal = s.handle_reply_triaged(make_event())["deal"]
            assert s.apply_action(deal["deal_id"], "approve_a")["emitted"]["delivery_status"] == "FAILED"
            state["code"] = 200
            s.watchdog.run_once()
            assert s.storage.list_outbound("reply.approved_send")[0]["status"] == "DELIVERED"
        finally:
            s.close()

    def test_delivery_disabled_by_default_keeps_queued(self, svc):
        deal = svc.handle_reply_triaged(make_event())["deal"]
        assert svc.apply_action(deal["deal_id"], "approve_a")["emitted"]["delivery_status"] == "QUEUED"


# ============================================================================= calendar + battlecard
def cal_payload(email="sarah@acme.io", uid="cal-1", trigger="BOOKING_CREATED"):
    return {
        "triggerEvent": trigger,
        "payload": {
            "uid": uid, "title": "15 Min Intro", "startTime": "2026-12-20T10:00:00Z",
            "endTime": "2026-12-20T10:15:00Z", "attendees": [{"name": "Sarah Lee", "email": email}],
        },
    }


class TestCalendar:
    def test_cal_booking_marks_lead_booked_and_builds_battlecard(self, svc):
        e = make_event(lead_email="sarah@acme.io", reply_text="Let's book a call, send your calendar link")
        svc.handle_reply_triaged(e)
        out = svc.handle_calendar_booking(cal_payload())
        assert out["status"] == "booked" and out["cadence_state"] == "BOOKED"
        assert svc.cadence.get_state(e.lead_id) == "BOOKED"
        assert out["matched_deal_id"] is not None
        md = out["battlecard_markdown"]
        for section in ["# Pre-Call Battlecard", "## Snapshot", "## Why they booked", "## Likely objections",
                        "## Discovery questions", "## Pricing guardrails", "## 15-minute agenda"]:
            assert section in md
        assert "Acme" in md and "READY_TO_BOOK" in md and "$2,500" in md

    def test_battlecard_fits_one_page(self, svc):
        svc.handle_reply_triaged(make_event(lead_email="sarah@acme.io"))
        assert len(svc.handle_calendar_booking(cal_payload())["battlecard_markdown"].split()) < 450

    def test_booking_is_idempotent_by_uid(self, svc):
        svc.handle_reply_triaged(make_event(lead_email="sarah@acme.io"))
        a = svc.handle_calendar_booking(cal_payload(uid="same"))
        b = svc.handle_calendar_booking(cal_payload(uid="same"))
        assert b["duplicate"] is True and a["brief_id"] == b["brief_id"]
        assert len(svc.storage.list_briefs()) == 1

    def test_calendly_payload_is_supported(self, svc):
        payload = {"event": "invitee.created", "payload": {
            "email": "pat@globex.com", "name": "Pat Doe", "uri": "https://api.calendly.com/invitees/XYZ",
            "scheduled_event": {"name": "Intro", "start_time": "2026-12-21T09:00:00Z", "end_time": "2026-12-21T09:15:00Z"}}}
        out = svc.handle_calendar_booking(payload)
        assert out["status"] == "booked" and out["lead_id"] == "email:pat@globex.com"
        assert "Calendly".lower() in out["battlecard_markdown"].lower()

    def test_unknown_lead_still_gets_booked_state_and_brief(self, svc):
        out = svc.handle_calendar_booking(cal_payload(email="new@initech.com", uid="u9"))
        assert out["cadence_state"] == "BOOKED" and out["matched_deal_id"] is None
        assert "Initech" in out["battlecard_markdown"]

    def test_cancellation_is_ignored(self, svc):
        out = svc.handle_calendar_booking(cal_payload(trigger="BOOKING_CANCELLED"))
        assert out["status"] == "ignored"

    def test_missing_email_is_rejected(self, svc):
        with pytest.raises(ServiceError) as exc:
            svc.handle_calendar_booking({"triggerEvent": "BOOKING_CREATED", "payload": {"uid": "x", "attendees": []}})
        assert exc.value.status_code == 422

    def test_muted_lead_stays_muted_after_booking(self, svc):
        e = make_event(lead_email="sarah@acme.io")
        out = svc.handle_reply_triaged(e)
        svc.apply_action(out["deal"]["deal_id"], "mute")
        res = svc.handle_calendar_booking(cal_payload())
        assert res["cadence_state"] == "MUTED"

    def test_calendar_signature_enforced_when_secret_set(self, tmp_path):
        s = make_service(tmp_path, name="c.db", settings=Settings(db_path=str(tmp_path / "c.db"), calendar_secret="cal-secret"))
        try:
            raw = json.dumps(cal_payload()).encode()
            with pytest.raises(ServiceError) as exc:
                s.verify_calendar_signature(raw, {})
            assert exc.value.status_code == 401
            s.verify_calendar_signature(raw, {"x-cal-signature-256": sign_hex("cal-secret", raw)})
            s.verify_calendar_signature(raw, {"calendly-webhook-signature": sign_body("cal-secret", raw)})
        finally:
            s.close()

    def test_inbound_signature_enforced_when_secret_set(self, tmp_path):
        s = make_service(tmp_path, name="i.db", settings=Settings(db_path=str(tmp_path / "i.db"), inbound_secret="in-secret"))
        try:
            raw = b'{"x":1}'
            with pytest.raises(ServiceError):
                s.verify_inbound_signature(raw, {"x-relayguard-signature": "t=1,v1=bad"})
            s.verify_inbound_signature(raw, {"x-relayguard-signature": sign_body("in-secret", raw)})
        finally:
            s.close()

    def test_normalize_booking_synthesizes_uid(self):
        b = normalize_booking({"payload": {"attendees": [{"email": "A@B.com"}], "startTime": "t"}})
        assert b.email == "a@b.com" and b.uid.startswith("synthetic:")

    def test_build_battlecard_direct_booking_without_context(self, intel):
        booking = BookingInfo(email="x@y.com", uid="u", source="cal.com")
        d = intel.build_dossier(make_event(lead_email="x@y.com", company_domain="y.com"))
        md = build_battlecard(booking, d, None, None, SystemConfig())
        assert "direct booking" in md and "## Snapshot" in md


# ============================================================================= misc
class TestMisc:
    def test_event_bus_fans_out_and_keeps_history(self):
        bus = EventBus()
        a, b = bus.subscribe(), bus.subscribe()
        bus.publish("t.one", {"x": 1})
        assert a.get_nowait()["type"] == "t.one" and b.get_nowait()["payload"] == {"x": 1}
        assert bus.history(5)[-1]["seq"] == 1
        bus.unsubscribe(a)
        assert bus.subscriber_count == 1

    def test_event_bus_redis_failure_is_soft(self):
        bus = EventBus(redis_url="redis://127.0.0.1:1/0")
        assert bus.redis_status in {"unavailable", "connected"}
        bus.publish("still.works", {})
        assert bus.published == 1

    def test_settings_from_env(self):
        s = Settings.from_env({"SIGNALPULSE_DELIVER_WEBHOOKS": "1", "SIGNALPULSE_DB": "x.db", "REDIS_URL": "redis://r"})
        assert s.deliver_webhooks is True and s.db_path == "x.db" and s.redis_url == "redis://r"
        assert s.webhook_secret == DEFAULT_SECRET and s.live_enrich is False

    def test_fresh_start_deletes_ledger_files(self, tmp_path):
        path = str(tmp_path / "fresh.db")
        s = SignalPulseService.create(db_path=path, council=ObjectionAndAngleCouncil(use_env=False))
        s.handle_reply_triaged(make_event())
        s.close()
        s2 = SignalPulseService.create(db_path=path, fresh=True, council=ObjectionAndAngleCouncil(use_env=False))
        assert s2.storage.list_deals() == []
        s2.close()
        delete_db_files(path)

    def test_health_reports_mode_and_wal(self, svc):
        h = svc.health()
        assert h["status"] == "ok" and h["council_mode"] == "simulated_council" and h["journal_mode"] == "wal"

    def test_workers_view_lists_all_three(self, svc):
        assert {w["worker_name"] for w in svc.workers_view()} == {"context_intel", "deal_council", "cadence_watchdog", "relay_bridge"}


# ============================================================================= FastAPI endpoints
@pytest.fixture
def client(svc):
    testclient = pytest.importorskip("fastapi.testclient")
    from signalpulse.api import create_app

    return testclient.TestClient(create_app(svc, start_workers=False))


def event_json(**kw):
    return make_event(**kw).model_dump(mode="json")


class TestApi:
    def test_health(self, client):
        r = client.get("/health")
        assert r.status_code == 200 and r.json()["service"] == "signalpulse-engine"

    def test_workers_endpoint(self, client):
        r = client.get("/api/v1/workers")
        assert r.status_code == 200 and len(r.json()["workers"]) == 4

    def test_reply_triaged_creates_deal(self, client):
        r = client.post("/api/v1/events/reply-triaged", json=event_json())
        assert r.status_code == 201
        body = r.json()
        assert body["deal"]["status"] == "PENDING_APPROVAL" and body["cadence_state"] == "PAUSED_IN_CONVO"

    def test_reply_triaged_duplicate_returns_200_same_deal(self, client):
        payload = event_json(idempotency_key="api-dup")
        first = client.post("/api/v1/events/reply-triaged", json=payload).json()
        again = client.post("/api/v1/events/reply-triaged", json=event_json(idempotency_key="api-dup"))
        assert again.status_code == 200 and again.json()["deal"]["deal_id"] == first["deal"]["deal_id"]

    def test_reply_triaged_accepts_relayguard_envelope(self, client):
        r = client.post("/api/v1/events/reply-triaged", json={"event_type": "reply.triaged", "data": event_json()})
        assert r.status_code == 201

    def test_reply_triaged_validation_error_is_422(self, client):
        bad = event_json()
        bad["lead_email"] = "nope"
        assert client.post("/api/v1/events/reply-triaged", json=bad).status_code == 422
        assert client.post("/api/v1/events/reply-triaged", content=b"not json").status_code == 422

    def test_reply_triaged_requires_signature_when_secret_set(self, tmp_path):
        testclient = pytest.importorskip("fastapi.testclient")
        from signalpulse.api import create_app

        s = make_service(tmp_path, name="sig.db", settings=Settings(db_path=str(tmp_path / "sig.db"), inbound_secret="k"))
        try:
            c = testclient.TestClient(create_app(s, start_workers=False))
            raw = json.dumps(event_json()).encode()
            assert c.post("/api/v1/events/reply-triaged", content=raw).status_code == 401
            ok = c.post("/api/v1/events/reply-triaged", content=raw,
                        headers={"X-RelayGuard-Signature": sign_body("k", raw)})
            assert ok.status_code == 201
        finally:
            s.close()

    def test_pending_and_all_deal_lists(self, client):
        for _ in range(2):
            client.post("/api/v1/events/reply-triaged", json=event_json())
        pending = client.get("/api/v1/deals/pending").json()
        assert pending["count"] == 2
        deal_id = pending["deals"][0]["deal_id"]
        client.post(f"/api/v1/deals/{deal_id}/action", json={"action": "approve_a"})
        assert client.get("/api/v1/deals/pending").json()["count"] == 1
        assert client.get("/api/v1/deals/all").json()["count"] == 2

    def test_cadence_states_endpoint(self, client):
        client.post("/api/v1/events/reply-triaged", json=event_json())
        r = client.get("/api/v1/cadence/states").json()
        assert r["count"] == 1 and r["leads"][0]["state"] == "PAUSED_IN_CONVO"

    def test_action_approve_returns_signed_event(self, client):
        deal = client.post("/api/v1/events/reply-triaged", json=event_json()).json()["deal"]
        r = client.post(f"/api/v1/deals/{deal['deal_id']}/action", json={"action": "approve_b"})
        assert r.status_code == 200
        em = r.json()["emitted"]
        assert em["event_type"] == "reply.approved_send"
        assert verify_signature(DEFAULT_SECRET, canonical_json(em["payload"]), em["signature"])

    def test_action_errors(self, client):
        assert client.post("/api/v1/deals/nope/action", json={"action": "approve_a"}).status_code == 404
        deal = client.post("/api/v1/events/reply-triaged", json=event_json()).json()["deal"]
        url = f"/api/v1/deals/{deal['deal_id']}/action"
        assert client.post(url, json={"action": "custom_edit"}).status_code == 422
        assert client.post(url, json={"action": "bogus"}).status_code == 422
        assert client.post(url, json={"action": "mute"}).status_code == 200
        assert client.post(url, json={"action": "approve_a"}).status_code == 409

    def test_deal_detail_endpoint(self, client):
        deal = client.post("/api/v1/events/reply-triaged", json=event_json()).json()["deal"]
        assert client.get(f"/api/v1/deals/{deal['deal_id']}").status_code == 200
        assert client.get("/api/v1/deals/missing").status_code == 404

    def test_calendar_webhook_books_lead(self, client):
        client.post("/api/v1/events/reply-triaged", json=event_json(lead_email="sarah@acme.io"))
        r = client.post("/api/v1/webhooks/calendar-booked", json=cal_payload())
        assert r.status_code == 200 and r.json()["status"] == "booked"
        assert "## Snapshot" in r.json()["battlecard_markdown"]
        assert client.get("/api/v1/briefs").json()["count"] == 1

    def test_calendar_webhook_rejects_non_object(self, client):
        assert client.post("/api/v1/webhooks/calendar-booked", json=[1, 2]).status_code == 422

    def test_config_get_and_put(self, client):
        assert client.get("/api/v1/config").json()["max_draft_words"] == 90
        r = client.put("/api/v1/config", json={"global_pause": True})
        assert r.status_code == 200 and r.json()["global_pause"] is True
        assert client.put("/api/v1/config", json={"bogus": 1}).status_code == 422
        paused = client.post("/api/v1/events/reply-triaged", json=event_json())
        assert paused.status_code == 202 and paused.json()["status"] == "queued_global_pause"

    @pytest.mark.filterwarnings('ignore')
    @pytest.mark.xfail(strict=False, reason="Python 3.14 anyio TestClient WS teardown")
    def test_websocket_streams_telemetry(self, client, svc):
        with client.websocket_connect("/ws/telemetry") as ws:
            hello = ws.receive_json()
            assert hello["type"] == "telemetry.connected"
