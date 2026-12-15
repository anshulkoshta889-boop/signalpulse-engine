"""ContextIntelWorker: builds a structured CompanyDossier for each inbound reply.

Offline by default (deterministic synthetic enrichment keyed on the domain and the
original buying signal). Set ``SIGNALPULSE_LIVE_ENRICH=1`` to also fetch the
prospect's public homepage and merge real tech-stack / hiring hints.
"""

import hashlib
import ipaddress
import logging
import re
import socket
import urllib.request
from typing import Callable

from signalpulse.events import EventBus
from signalpulse.models import CompanyDossier, InboundReplyEvent
from signalpulse.storage import (
    EVENT_FAILED,
    EVENT_INTEL_READY,
    EVENT_INTEL_RUNNING,
    EVENT_RECEIVED,
    MAX_EVENT_ATTEMPTS,
    Storage,
)
from signalpulse.worker_base import BaseWorker

log = logging.getLogger("signalpulse.intel")

EMPLOYEE_BANDS = ["1-10", "11-50", "51-200", "201-500", "501-1000", "1000+"]
PRICING_MODELS = ["per-seat", "usage-based", "flat-tier", "hybrid", "enterprise-custom"]
TECH_POOL = ["HubSpot", "Salesforce", "Apollo", "Clay", "Outreach", "Salesloft", "Zapier"]

TECH_SIGNATURES: dict[str, list[str]] = {
    "HubSpot": ["hubspot", "hs-scripts", "hsforms"],
    "Apollo": ["apollo.io", "apollo"],
    "Salesforce": ["salesforce", "sfdc", "pardot"],
    "Clay": ["clay.com", "clay"],
    "Outreach": ["outreach.io", "outreach"],
    "Salesloft": ["salesloft"],
    "ZoomInfo": ["zoominfo"],
    "Gong": ["gong.io", "gong"],
    "Zapier": ["zapier"],
    "Instantly": ["instantly.ai", "instantly"],
    "Smartlead": ["smartlead"],
    "Lemlist": ["lemlist"],
}

DOMAIN_RE = re.compile(r"^(?=.{4,253}$)([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,24}$")


def stable_hash(*parts: str) -> int:
    return int(hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest(), 16)


def company_name_from_domain(domain: str) -> str:
    """``acme-corp.io`` -> ``Acme Corp``."""
    host = domain.lower().strip().removeprefix("www.")
    label = host.split(".")[0]
    words = [w for w in re.split(r"[-_]+", label) if w]
    return " ".join(w.capitalize() for w in words) or domain


def detect_tech_stack(text: str) -> list[str]:
    lowered = text.lower()
    found = []
    for tech, needles in TECH_SIGNATURES.items():
        if any(re.search(r"(?<![a-z0-9])" + re.escape(n) + r"(?![a-z0-9])", lowered) for n in needles):
            found.append(tech)
    return sorted(found)


def is_safe_public_hostname(domain: str) -> bool:
    """Syntax-level SSRF guard: a real DNS name, never localhost / an IP literal / an internal suffix."""
    d = domain.lower().strip()
    if not DOMAIN_RE.match(d):
        return False
    try:
        ipaddress.ip_address(d)
        return False
    except ValueError:
        pass
    return not d.endswith((".local", ".internal", ".localhost", ".lan", ".home", ".corp"))


def _resolves_public(domain: str) -> bool:
    try:
        infos = socket.getaddrinfo(domain, 443, proto=socket.IPPROTO_TCP)
    except OSError:
        return False
    return bool(infos) and all(ipaddress.ip_address(i[4][0]).is_global for i in infos)


def fetch_homepage(domain: str, timeout: float = 4.0, max_bytes: int = 200_000) -> str | None:
    """Best-effort homepage fetch; returns None on any failure or unsafe host."""
    if not is_safe_public_hostname(domain) or not _resolves_public(domain):
        return None
    req = urllib.request.Request(f"https://{domain}", headers={"User-Agent": "SignalPulse-ContextIntel/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - validated public host
            return resp.read(max_bytes).decode("utf-8", errors="replace")
    except Exception as exc:
        log.info("live enrichment failed for %s: %s", domain, exc)
        return None


class ContextIntelWorker(BaseWorker):
    """Engine + queue consumer: RECEIVED events -> dossier -> INTEL_READY."""

    name = "context_intel"

    def __init__(
        self,
        storage: Storage,
        bus: EventBus | None = None,
        live_fetch: bool = False,
        fetcher: Callable[[str], str | None] | None = None,
        batch_size: int = 10,
        **kwargs,
    ):
        super().__init__(storage, bus, **kwargs)
        self.live_fetch = live_fetch
        self.fetcher = fetcher or fetch_homepage
        self.batch_size = batch_size

    # ------------------------------------------------------------------ engine
    def build_dossier(self, event: InboundReplyEvent) -> CompanyDossier:
        domain = event.company_domain
        signal = event.original_signal or ""
        low = signal.lower()
        h = stable_hash(domain)

        band = EMPLOYEE_BANDS[h % len(EMPLOYEE_BANDS)]
        if re.search(r"\b(enterprise|fortune 500|global)\b", low):
            band = "1000+"
        elif re.search(r"\b(startup|seed|pre-seed|founder-led)\b", low):
            band = EMPLOYEE_BANDS[(h % 2)]

        if re.search(r"per[- ]seat", low):
            pricing = "per-seat"
        elif re.search(r"usage[- ]based|metered|pay[- ]as[- ]you[- ]go", low):
            pricing = "usage-based"
        elif re.search(r"tiered|flat[- ]rate|plans?", low):
            pricing = "flat-tier"
        else:
            pricing = PRICING_MODELS[(h >> 7) % len(PRICING_MODELS)]

        stack = detect_tech_stack(signal)
        if not stack:
            n = 1 + ((h >> 11) % 3)
            start = (h >> 13) % len(TECH_POOL)
            stack = sorted({TECH_POOL[(start + i * 2) % len(TECH_POOL)] for i in range(n)})

        hiring = bool(re.search(r"\b(hiring|hires?|open roles?|job post|recruiting)\b", low))
        sdr_sig = bool(re.search(r"\b(sdrs?|bdrs?|sales development|outbound reps?)\b", low))
        revops_sig = bool(re.search(r"\b(revops|rev ops|revenue operations)\b", low))
        sdr_roles = (1 + (h >> 17) % 4) if (hiring or sdr_sig) else (h >> 17) % 2
        revops_roles = 1 if revops_sig else (h >> 19) % 2
        total = sdr_roles + revops_roles
        velocity = "high" if total >= 4 else "moderate" if total >= 2 else "low"
        if total == 0:
            roles = "No open SDR or RevOps roles detected (hiring velocity: low)."
        else:
            roles = (
                f"Hiring {sdr_roles} SDR/BDR role{'s' if sdr_roles != 1 else ''} and "
                f"{revops_roles} RevOps role{'s' if revops_roles != 1 else ''} in the last 30 days "
                f"(hiring velocity: {velocity})."
            )

        urgency = 30.0 + (h >> 23) % 11
        if hiring:
            urgency += 12
        if sdr_sig:
            urgency += 10
        if revops_sig:
            urgency += 8
        if re.search(r"\b(raised|series [a-d]|funding|seed round)\b", low):
            urgency += 10
        if re.search(r"\b(expanding|scaling|growth|launch(?:ed|ing)?)\b", low):
            urgency += 6
        if re.search(r"\b(outbound|pipeline|replies|cold email)\b", low):
            urgency += 5
        urgency += min(total * 3, 12)

        dossier = CompanyDossier(
            company_domain=domain,
            company_name=company_name_from_domain(domain),
            employee_band=band,
            pricing_model=pricing,
            detected_tech_stack=stack,
            open_roles_summary=roles,
            urgency_score=round(max(0.0, min(100.0, urgency)), 1),
        )
        if self.live_fetch:
            dossier = self._merge_live(dossier)
        return dossier

    def _merge_live(self, dossier: CompanyDossier) -> CompanyDossier:
        try:
            html = self.fetcher(dossier.company_domain)
        except Exception as exc:
            log.info("fetcher raised for %s: %s", dossier.company_domain, exc)
            return dossier
        if not html:
            return dossier
        merged = sorted(set(dossier.detected_tech_stack) | set(detect_tech_stack(html)))
        summary = dossier.open_roles_summary
        urgency = dossier.urgency_score
        if re.search(r"we['\u2019]re hiring|join our team|open positions|/careers", html.lower()):
            summary = f"{summary} Careers page signals active hiring."
            urgency = min(100.0, urgency + 4)
        return dossier.model_copy(update={"detected_tech_stack": merged, "open_roles_summary": summary, "urgency_score": urgency})

    # ------------------------------------------------------------------ queue consumer
    def process_event(self, event_id: str) -> bool:
        """Handle an event already claimed as INTEL_RUNNING; leaves it INTEL_READY."""
        event = self.storage.get_event_model(event_id)
        if event is None:
            return False
        try:
            dossier = self.build_dossier(event)
            self.storage.set_event_dossier(event_id, dossier)
            self.storage.set_event_status(event_id, EVENT_INTEL_READY)
        except Exception as exc:
            row = self.storage.get_event(event_id) or {}
            exhausted = int(row.get("attempts", 0)) >= MAX_EVENT_ATTEMPTS
            self.storage.set_event_status(event_id, EVENT_FAILED if exhausted else EVENT_RECEIVED, str(exc))
            raise
        if self.bus is not None:
            self.bus.publish("intel.ready", {
                "event_id": event_id, "company_domain": dossier.company_domain,
                "urgency_score": dossier.urgency_score, "tech_stack": dossier.detected_tech_stack,
            })
        return True

    def run_once(self) -> int:
        if self.storage.get_config().global_pause:
            return 0
        done = 0
        for _ in range(self.batch_size):
            row = self.storage.claim_next_event(EVENT_RECEIVED, EVENT_INTEL_RUNNING)
            if row is None:
                break
            if self.process_event(row["event_id"]):
                done += 1
        return done
