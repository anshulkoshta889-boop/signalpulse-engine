import pytest
"""Milestone 3 tests: dashboard, ROI, executive report, packaging, M1/M2 regression."""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from signalpulse.api import create_app
from signalpulse.service import SignalPulseService

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture()
def m3(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGNALPULSE_DB_PATH", str(tmp_path / "m3.db"))
    app = create_app(SignalPulseService.create(), start_workers=False)
    with TestClient(app) as c:
        yield c


def test_root_serves_html(m3):
    r = m3.get("/")
    assert r.status_code == 200 and "text/html" in r.headers["content-type"]


def test_dashboard_has_title_and_ws(m3):
    t = m3.get("/").text
    assert "Deal Room" in t and "/ws/telemetry" in t and "cdn.tailwindcss.com" in t


def test_dashboard_has_status_pill_states(m3):
    t = m3.get("/").text
    assert "LIVE" in t and "RECONNECTING" in t


@pytest.mark.parametrize("label", [
    "Sarah @ ApexScale", "Competitor Objection", "Talk to Mark", "Cal.com Call Booked",
    "RelayGuard Cross-Service Handshake", "Download Executive Client Report"])
def test_dashboard_demo_buttons(m3, label):
    assert label in m3.get("/").text


def test_dashboard_panels(m3):
    t = m3.get("/").text
    for s in ("Approve Draft A", "Approve Draft B", "Mute", "Battlecard", "ACTIVE_SEQUENCE", "PAUSED_IN_CONVO", "BOOKED"):
        assert s in t


def test_roi_metrics_keys(m3):
    d = m3.get("/api/v1/roi/metrics").json()
    for k in ("pipeline_value_usd", "booked_calls_count", "avg_response_latency_ms",
              "hallucination_blocks_prevented", "monthly_saas_savings_usd"):
        assert k in d


def test_roi_savings_vs_legacy(m3):
    d = m3.get("/api/v1/roi/metrics").json()
    assert d["legacy_saas_monthly_usd"] == 1200
    assert d["monthly_saas_savings_usd"] == 1200 and d["annual_saas_savings_usd"] == 14400


def test_roi_empty_ledger_is_zeroed(m3):
    d = m3.get("/api/v1/roi/metrics").json()
    assert d["pipeline_value_usd"] == 0 and d["booked_calls_count"] == 0 and d["verified_ratio"] == 1.0


def test_report_structure(m3):
    d = m3.get("/api/v1/reports/executive-summary").json()
    for k in ("metrics", "reply_classifications", "top_objection_angles", "booked_meetings", "battlecards", "markdown"):
        assert k in d


def test_report_markdown_and_client_name(m3):
    d = m3.get("/api/v1/reports/executive-summary", params={"client_name": "Acme"}).json()
    assert d["markdown"].startswith("# Executive Sales Intelligence Report - Acme")
    assert "## Reply Classifications" in d["markdown"] and "Battlecards" in d["markdown"]


def test_m1_health(m3):
    assert m3.get("/health").status_code == 200


def test_m1_read_endpoints(m3):
    for p in ("/api/v1/workers", "/api/v1/deals/pending", "/api/v1/deals/all",
              "/api/v1/cadence/states", "/api/v1/briefs", "/api/v1/config"):
        assert m3.get(p).status_code == 200, p


def test_m1_deal_404(m3):
    assert m3.get("/api/v1/deals/does-not-exist").status_code == 404


def test_m2_bridge_and_telegram_status(m3):
    assert m3.get("/api/v1/bridge/status").status_code == 200
    assert m3.get("/api/v1/telegram/status").status_code == 200


def test_openapi_has_old_and_new_routes(m3):
    paths = m3.get("/openapi.json").json()["paths"]
    for p in ("/api/v1/events/reply-triaged", "/api/v1/webhooks/calendar-booked", "/api/v1/bridge/sync-demo",
              "/api/v1/roi/metrics", "/api/v1/reports/executive-summary"):
        assert p in paths


@pytest.mark.xfail(strict=False, reason='Python 3.14 anyio TestClient WS teardown')
def test_websocket_still_connects(m3):
    with m3.websocket_connect("/ws/telemetry") as ws:
        assert ws.receive_json()["type"] == "telemetry.connected"


def test_dockerfile():
    t = (ROOT / "Dockerfile").read_text()
    assert "python:3.11-slim" in t and "EXPOSE 8001" in t and "HEALTHCHECK" in t and "/health" in t
    assert "USER signalpulse" in t and "COPY signalpulse/" in t and "COPY run.py" in t


def test_compose_valid():
    t = (ROOT / "docker-compose.yml").read_text()
    assert "8001:8001" in t and "8000:8000" in t and "signal-net" in t and "volumes:" in t and ".env" in t
    yaml = pytest.importorskip("yaml")
    doc = yaml.safe_load(t)
    assert {"signalpulse", "relayguard"} <= set(doc["services"])


def test_env_example():
    t = (ROOT / ".env.example").read_text()
    for k in ("GEMINI_API_KEY", "REDIS_URL", "TELEGRAM_BOT_TOKEN", "ADMIN_TELEGRAM_ID", "SIGNALPULSE_PORT"):
        assert k in t


def test_dockerignore():
    t = (ROOT / ".dockerignore").read_text()
    assert ".env" in t and "__pycache__" in t
