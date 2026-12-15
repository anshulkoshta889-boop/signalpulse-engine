"""Cadence kill-switch and referral extraction."""

import re
import time
from dataclasses import dataclass

from signalpulse.events import REFERRAL_DISCOVERED, EventBus, OutboundDispatcher
from signalpulse.models import CadenceState, InboundReplyEvent
from signalpulse.storage import IngestResult, Storage

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9\-]+(?:\.[A-Za-z0-9\-]+)*\.[A-Za-z]{2,}")
IGNORED_LOCALPARTS = {"noreply", "no-reply", "donotreply", "do-not-reply", "mailer-daemon", "postmaster", "bounce"}

REFERRAL_CUES = re.compile(
    r"(talk to|talk with|speak to|speak with|reach out to|get in touch with|touch base with|contact|"
    r"connect (?:you )?with|connecting you|loop(?:ing)? in|looping|cc'?ing|cc'd|copying|introduc\w+ you|"
    r"the right person|better person|best person|point of contact|handles?\s+(?:this|that|these)|"
    r"owns?\s+(?:this|that)|forward(?:ed|ing)?\s+(?:this|your)|\bask\b|redirect)",
    re.IGNORECASE,
)
NAME_AFTER_CUE = re.compile(
    r"(?:talk to|talk with|speak to|speak with|reach out to|get in touch with|touch base with|contact|"
    r"connect you with|connecting you with|looping in|loop in|cc'?ing|copying|introduce you to|ask|email)\s+"
    r"([A-Z][a-z]+(?:\s[A-Z][a-z]+)?)"
)
QUOTE_CUTOFFS = (
    re.compile(r"^On .{5,200} wrote:\s*$", re.IGNORECASE),
    re.compile(r"^-{2,}\s*Original Message\s*-{2,}", re.IGNORECASE),
    re.compile(r"^From:\s.+", re.IGNORECASE),
    re.compile(r"^--\s*$"),
)


@dataclass(frozen=True)
class Referral:
    email: str
    name: str
    cue: str


def strip_quoted(text: str) -> str:
    """Drop quoted history (``> ...``), ``On ... wrote:`` blocks and signatures."""
    kept: list[str] = []
    for line in text.splitlines():
        if any(p.match(line.strip()) for p in QUOTE_CUTOFFS):
            break
        if line.lstrip().startswith(">"):
            continue
        kept.append(line)
    return "\n".join(kept)


def name_from_email(email: str) -> str:
    local = email.split("@")[0]
    parts = [p for p in re.split(r"[._\-+]", local) if p]
    if parts and all(p.isalpha() for p in parts) and len(parts) <= 3 and len(local) > 2:
        return " ".join(p.capitalize() for p in parts)
    return ""


class ReferralExtractor:
    """Detects "talk to Mark, mark@company.com" style hand-offs."""

    def extract(self, event: InboundReplyEvent) -> list[Referral]:
        text = strip_quoted(event.reply_text)
        cue = REFERRAL_CUES.search(text)
        if not cue:
            return []
        out: list[Referral] = []
        seen: set[str] = {event.lead_email.lower()}
        for m in EMAIL_RE.finditer(text):
            email = m.group(0).lower().rstrip(".")
            if email in seen or email.split("@")[0] in IGNORED_LOCALPARTS:
                continue
            seen.add(email)
            out.append(Referral(email=email, name=self._guess_name(text, m.start(), email), cue=cue.group(0).lower()))
        return out

    @staticmethod
    def _guess_name(text: str, email_pos: int, email: str) -> str:
        window = text[max(0, email_pos - 80): email_pos]
        matches = list(NAME_AFTER_CUE.finditer(window))
        if matches:
            return matches[-1].group(1)
        return name_from_email(email)

    def has_referral_intent(self, event: InboundReplyEvent) -> bool:
        """Referral cue without an email still counts ("you want our CRO")."""
        return bool(REFERRAL_CUES.search(strip_quoted(event.reply_text))) and bool(self.extract(event))


class CadenceSync:
    """Owns lead cadence transitions and the instant kill-switch."""

    def __init__(self, storage: Storage, bus: EventBus, dispatcher: OutboundDispatcher | None = None):
        self.storage = storage
        self.bus = bus
        self.dispatcher = dispatcher
        self.extractor = ReferralExtractor()

    def register_lead(self, lead_id: str, lead_email: str = "", company_domain: str = "") -> str:
        """Put a lead into the cold sequence (no-op if already tracked)."""
        existing = self.storage.get_cadence(lead_id)
        if existing:
            return existing["state"]
        return self.storage.set_cadence_state(
            lead_id, CadenceState.ACTIVE_SEQUENCE, "registered", lead_email, company_domain
        )

    def on_reply(self, event: InboundReplyEvent) -> tuple[IngestResult, float]:
        """Dedupe + persist + pause in ONE transaction; returns (result, kill-switch latency ms)."""
        t0 = time.perf_counter()
        result = self.storage.ingest_reply(event)
        latency_ms = (time.perf_counter() - t0) * 1000.0
        if not result.duplicate:
            self.bus.publish("reply.received", {
                "event_id": event.event_id, "lead_id": event.lead_id, "company_domain": event.company_domain,
            })
            if result.paused_by_this_event:
                self.bus.publish("cadence.paused", {
                    "lead_id": event.lead_id, "event_id": event.event_id,
                    "previous_state": result.previous_state, "kill_switch_ms": round(latency_ms, 3),
                })
        return result, latency_ms

    def should_send_cold_step(self, lead_id: str) -> bool:
        """The gate a sequencer must call before any cold follow-up."""
        if self.storage.get_config().global_pause:
            return False
        row = self.storage.get_cadence(lead_id)
        return row is None or row["state"] == CadenceState.ACTIVE_SEQUENCE.value

    def get_state(self, lead_id: str) -> str | None:
        row = self.storage.get_cadence(lead_id)
        return row["state"] if row else None

    def mark_booked(self, lead_id: str, lead_email: str = "", company_domain: str = "", reason: str = "calendar_booked") -> str:
        state = self.storage.set_cadence_state(lead_id, CadenceState.BOOKED, reason, lead_email, company_domain)
        self.bus.publish("cadence.booked", {"lead_id": lead_id})
        return state

    def mute(self, lead_id: str, reason: str = "muted") -> str:
        state = self.storage.set_cadence_state(lead_id, CadenceState.MUTED, reason)
        self.bus.publish("cadence.muted", {"lead_id": lead_id, "reason": reason})
        return state

    def queue_referrals(self, event: InboundReplyEvent) -> list[dict]:
        """Extract referred colleagues and queue one ``referral.discovered`` event per address."""
        queued: list[dict] = []
        if self.dispatcher is None:
            return queued
        for ref in self.extractor.extract(event):
            payload = {
                "event_type": REFERRAL_DISCOVERED,
                "referred_email": ref.email,
                "referred_name": ref.name,
                "referred_by_lead_id": event.lead_id,
                "referred_by_email": event.lead_email,
                "company_domain": event.company_domain,
                "original_signal": event.original_signal,
                "source_event_id": event.event_id,
            }
            emitted = self.dispatcher.emit(REFERRAL_DISCOVERED, payload, f"referral:{event.event_id}:{ref.email}")
            queued.append(emitted)
        return queued
