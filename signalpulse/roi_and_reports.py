"""Pipeline ROI calculator and white-label executive client report (Milestone 3)."""

import os
from collections import Counter
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter

LEGACY_SAAS_MONTHLY_USD = 1200.0


def _f(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def _val(x: Any) -> str:
    return str(getattr(x, "value", x))


def _norm_score(score: Any) -> float:
    try:
        s = float(score or 0)
    except (TypeError, ValueError):
        return 0.0
    return max(0.0, min(1.0, s / 100.0 if s > 1 else s))


class RoiCalculator:
    """Derives revenue attribution from the ledger (deals, cadence, briefs)."""

    def __init__(self, storage, avg_deal_value_usd: float | None = None,
                 infra_cost_monthly_usd: float | None = None):
        self.storage = storage
        self.avg_deal_value_usd = avg_deal_value_usd if avg_deal_value_usd is not None else _f("SIGNALPULSE_AVG_DEAL_VALUE_USD", 5000.0)
        self.infra_cost = infra_cost_monthly_usd if infra_cost_monthly_usd is not None else _f("SIGNALPULSE_INFRA_COST_USD", 0.0)

    def _deals(self) -> list:
        return list(self.storage.list_deals(None, 1000))

    def _booked(self) -> list[dict]:
        return list(self.storage.list_cadence("BOOKED"))

    def metrics(self) -> dict[str, Any]:
        deals = self._deals()
        booked = self._booked()
        open_deals = [d for d in deals if _val(d.status) == "PENDING_APPROVAL"]
        live = [d for d in deals if _val(d.status) != "AUTO_STOPPED"]
        weighted_open = sum(_norm_score(d.intent_score) * self.avg_deal_value_usd for d in live)
        pipeline = round(weighted_open + len(booked) * self.avg_deal_value_usd, 2)
        lat = [float(d.latency_ms) for d in deals if d.latency_ms is not None]
        blocks = sum(len(d.guard_violations or []) for d in deals)
        monthly = round(LEGACY_SAAS_MONTHLY_USD - self.infra_cost, 2)
        return {
            "pipeline_value_usd": pipeline,
            "booked_calls_count": len(booked),
            "avg_response_latency_ms": round(sum(lat) / len(lat), 2) if lat else 0.0,
            "hallucination_blocks_prevented": blocks,
            "monthly_saas_savings_usd": monthly,
            "annual_saas_savings_usd": round(monthly * 12, 2),
            "legacy_saas_monthly_usd": LEGACY_SAAS_MONTHLY_USD,
            "total_deals": len(deals),
            "pending_deals": len(open_deals),
            "hot_replies": sum(1 for d in deals if _norm_score(d.intent_score) >= 0.7),
            "verified_ratio": round(sum(1 for d in deals if d.hallucination_check_passed) / len(deals), 4) if deals else 1.0,
            "conversion_rate": round(len(booked) / len(deals), 4) if deals else 0.0,
            "avg_deal_value_usd": self.avg_deal_value_usd,
            "assumptions": "pipeline = sum(intent_score x avg_deal_value) over non-stopped deals + booked x avg_deal_value",
            "generated_at": datetime.now(timezone.utc).isoformat(),
        }

    def report(self, client_name: str = "Client") -> dict[str, Any]:
        deals = self._deals()
        m = self.metrics()
        classes = Counter(_val(d.deal_state) for d in deals)
        statuses = Counter(_val(d.status) for d in deals)
        angles = Counter()
        for d in deals:
            if _val(d.status) != "AUTO_STOPPED" and d.draft_a_direct:
                angles[_val(d.deal_state)] += 1
        top_angles = [{"angle": k, "deals": v} for k, v in angles.most_common(5)]
        briefs = list(self.storage.list_briefs())
        md = [
            f"# Executive Sales Intelligence Report - {client_name}",
            f"_Generated {m['generated_at']}_", "",
            "## Headline Results",
            f"- Pipeline value: **${m['pipeline_value_usd']:,.0f}**",
            f"- Booked meetings: **{m['booked_calls_count']}**",
            f"- Avg response latency: **{m['avg_response_latency_ms']} ms**",
            f"- Hallucinations blocked: **{m['hallucination_blocks_prevented']}**",
            f"- Savings vs legacy stack: **${m['monthly_saas_savings_usd']:,.0f}/mo** (${m['annual_saas_savings_usd']:,.0f}/yr)", "",
            "## Reply Classifications",
        ]
        md += [f"- {k}: {v}" for k, v in classes.most_common()] or ["- No replies processed yet."]
        md += ["", "## Top-Performing Objection Angles"]
        md += [f"- {a['angle']}: {a['deals']} drafted deals" for a in top_angles] or ["- None yet."]
        md += ["", "## Booked Meetings & Pre-Call Battlecards", f"- Booked meetings: {m['booked_calls_count']}",
               f"- Battlecards ready: {len(briefs)}"]
        return {
            "client": client_name,
            "generated_at": m["generated_at"],
            "metrics": m,
            "reply_classifications": dict(classes),
            "deal_statuses": dict(statuses),
            "top_objection_angles": top_angles,
            "booked_meetings": m["booked_calls_count"],
            "battlecards": briefs,
            "markdown": "\n".join(md),
        }


def build_roi_router(svc) -> APIRouter:
    router = APIRouter()
    calc = RoiCalculator(svc.storage)

    @router.get("/api/v1/roi/metrics")
    def roi_metrics() -> dict[str, Any]:
        return calc.metrics()

    @router.get("/api/v1/reports/executive-summary")
    def executive_summary(client_name: str = "Client") -> dict[str, Any]:
        return calc.report(client_name)

    return router
