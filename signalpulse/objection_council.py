"""ObjectionAndAngleCouncil: 3-tier AI router + deterministic Hallucination Guard.

Tier 1 Gemini (GEMINI_API_KEY) -> Tier 2 OpenRouter (OPENROUTER_API_KEY) -> Tier 3 deterministic
playbook engine. With no API keys the council runs fully offline as ``simulated_council``.
"""

import json
import logging
import os
import re
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Callable

from signalpulse.cadence_sync import EMAIL_RE, Referral, ReferralExtractor, strip_quoted
from signalpulse.context_intel import TECH_SIGNATURES
from signalpulse.models import CompanyDossier, DealState, InboundReplyEvent, SystemConfig

log = logging.getLogger("signalpulse.council")

PROVIDER_GEMINI = "gemini"
PROVIDER_OPENROUTER = "openrouter"
PROVIDER_PLAYBOOK = "deterministic_playbook"
PROVIDER_SIMULATED = "simulated_council"

Transport = Callable[[str, dict, dict, float], dict]


class ProviderError(RuntimeError):
    """A live LLM tier failed (network, HTTP, malformed output)."""


# --------------------------------------------------------------------------- classification
@dataclass
class Classification:
    state: DealState
    confident: bool
    cues: list[str] = field(default_factory=list)
    competitor: str | None = None
    referrals: list[Referral] = field(default_factory=list)


_UNSUB_STRICT = re.compile(
    r"(unsubscribe|remove me|take me off|stop (?:emailing|contacting|messaging|sending)|do not (?:contact|email)|"
    r"don'?t (?:contact|email) me|opt[- ]?out|delete my (?:email|data|info)|remove (?:my|this) (?:email|address))",
    re.I,
)
_HARD_DECLINE = re.compile(r"(not interested|no thanks|no,? thank you|not a fit|not for us|please stop)", re.I)
_BOOK = re.compile(
    r"(let'?s (?:book|schedule|set up|hop on|jump on|talk|chat|do it)|book (?:a|some) (?:time|call|slot)|"
    r"send (?:me )?(?:over )?(?:your|a|the) (?:calendar|booking|scheduling|calendly|cal\.com)\s*(?:link)?|"
    r"(?:your|a) calendar link|when (?:are you|can we|could we|can you) (?:free|talk|meet|chat|connect|hop)|"
    r"(?:happy|glad|down) to (?:hop|jump|get) on a (?:call|quick call)|schedule (?:a|the) (?:call|demo|meeting)|"
    r"i'?m free (?:on|tomorrow|this|next|monday|tuesday|wednesday|thursday|friday)|set up (?:a )?(?:call|time|demo))",
    re.I,
)
_PRICE = re.compile(
    r"(how much|pricing|price|prices|cost|costs|rates?\b|quote|what does it cost|per month|per seat|"
    r"what'?s the budget|ballpark|fees?\b)",
    re.I,
)
_COMPETITOR = re.compile(
    r"(we (?:already )?use|we'?re (?:already )?(?:using|on|with)|already (?:using|have|work with)|happy with|"
    r"current (?:provider|vendor|tool|solution|setup|stack)|under contract|locked (?:in|into)|"
    r"(?:use|using|switched to|signed with|rely on)\s+[A-Z][A-Za-z]+)",
    re.I,
)
_TIMING = re.compile(
    r"(next (?:quarter|month|year|week)|not right now|not (?:a )?priority|reach out (?:again )?in|circle back|"
    r"after (?:the )?(?:holidays?|q[1-4]|summer|new year|launch|migration)|few months|check back|revisit|"
    r"bad timing|too busy|swamped|later (?:this|in the)|in (?:january|february|march|april|may|june|july|august|"
    r"september|october|november|december)|come back to (?:this|me))",
    re.I,
)
_VIDEO = re.compile(
    r"(video|loom|recording|walkthrough|walk-through|screen ?share|show me|send (?:me )?(?:more )?(?:info|details|"
    r"information|something)|tell me more|sounds interesting|curious|interested|see it in action|demo)",
    re.I,
)
_POSITIVE_BONUS = re.compile(r"(interested|great|sounds good|love|excited|perfect|definitely|absolutely|asap|this week)", re.I)


def extract_competitor(text: str) -> str | None:
    """Return a known sales-tool name mentioned in ``text`` (canonical spelling) or None."""
    low = text.lower()
    for tool, needles in TECH_SIGNATURES.items():
        for n in needles:
            if re.search(r"(?<![a-z0-9])" + re.escape(n) + r"(?![a-z0-9])", low):
                return tool
    return None


def classify_reply(event: InboundReplyEvent, extractor: ReferralExtractor | None = None) -> Classification:
    """Deterministic rule-based deal-state classifier (priority-ordered)."""
    extractor = extractor or ReferralExtractor()
    text = strip_quoted(event.reply_text).strip()
    referrals = extractor.extract(event)
    competitor = extract_competitor(text)

    def done(state: DealState, cue: str, confident: bool = True) -> Classification:
        return Classification(state, confident, [cue], competitor, referrals)

    if _UNSUB_STRICT.search(text):
        return done(DealState.UNSUBSCRIBE, "opt_out")
    timing = _TIMING.search(text)
    book = _BOOK.search(text)
    price = _PRICE.search(text)
    if _HARD_DECLINE.search(text) and not (timing or book or price):
        return done(DealState.UNSUBSCRIBE, "hard_decline")
    if book:
        return done(DealState.READY_TO_BOOK, book.group(0))
    if referrals:
        return done(DealState.REFERRAL, referrals[0].cue)
    if price:
        return done(DealState.ASKING_PRICE, price.group(0))
    comp = _COMPETITOR.search(text)
    if comp:
        return done(DealState.USING_COMPETITOR, comp.group(0))
    if timing:
        return done(DealState.TIMING_LATER, timing.group(0))
    video = _VIDEO.search(text)
    if video:
        return done(DealState.WANTS_VIDEO, video.group(0))
    return done(DealState.WANTS_VIDEO, "default_fallback", confident=False)


_BASE_INTENT = {
    DealState.READY_TO_BOOK: 94.0,
    DealState.ASKING_PRICE: 84.0,
    DealState.WANTS_VIDEO: 68.0,
    DealState.REFERRAL: 56.0,
    DealState.USING_COMPETITOR: 44.0,
    DealState.TIMING_LATER: 32.0,
    DealState.UNSUBSCRIBE: 0.0,
}


def score_intent(state: DealState, dossier: CompanyDossier, reply_text: str, confident: bool = True) -> float:
    """0-100 intent: state baseline, +/-8 from account urgency, small cue bonuses."""
    if state == DealState.UNSUBSCRIBE:
        return 0.0
    score = _BASE_INTENT[state]
    score += (dossier.urgency_score - 50.0) / 50.0 * 8.0
    score += min(len(_POSITIVE_BONUS.findall(reply_text)) * 2.0, 6.0)
    if not confident:
        score -= 12.0
    return round(max(1.0, min(99.0, score)), 1)


# --------------------------------------------------------------------------- hallucination guard
URL_RE = re.compile(r"https?://[^\s<>\"')]+", re.I)
BARE_DOMAIN_RE = re.compile(r"(?<![@\w.])([a-z0-9][a-z0-9\-]*\.(?:com|io|ai|co|net|org|app|dev|so|xyz))(?![\w])", re.I)
PRICE_RE = re.compile(r"\$\s?\d[\d,]*(?:\.\d+)?(?:\s?[kKmM])?\b|\b\d[\d,]*(?:\.\d+)?\s?(?:USD|dollars|bucks)\b", re.I)
ROLE_RE = re.compile(
    r"\b(?:VP|Vice President|Head|Director|Chief|CEO|CTO|CRO|CMO|COO|CFO|Founder|Co-?Founder|President|Owner|Manager)"
    r"\b(?:\s+of\s+[A-Z][\w&]+(?:\s[A-Z][\w&]+)?|\s+[A-Z][\w&]+)?"
)
PROPER_RE = re.compile(r"\b[A-Z][A-Za-z0-9]*\b")
SENTENCE_START_RE = re.compile(r"(?:^|[.!?:]\s+|\n\s*)$")
GENERIC_ALLOWED = {
    "I", "SDR", "SDRs", "BDR", "BDRs", "CRM", "ROI", "API", "RevOps", "SaaS", "B2B", "AI", "Q", "OK", "CC", "FYI",
    "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday",
    "January", "February", "March", "April", "May", "June", "July", "August", "September", "October",
    "November", "December",
}


def word_count(text: str) -> int:
    return len(re.findall(r"\S+", text))


def _norm_price(p: str) -> str:
    return re.sub(r"\s+", "", p).lower()


def _clean_url(u: str) -> str:
    return u.rstrip(".,;:!?)").rstrip("/").lower()


class HallucinationGuard:
    """Deterministic fact-check: every company/role/link/price claim must match verified data."""

    def __init__(self, config: SystemConfig):
        self.config = config

    def check_length(self, text: str) -> list[str]:
        n = word_count(text)
        return [f"too_long:{n}>={self.config.max_draft_words}"] if n >= self.config.max_draft_words else []

    def verify(
        self,
        text: str,
        event: InboundReplyEvent,
        dossier: CompanyDossier,
        extra_allowed_emails: tuple[str, ...] = (),
        extra_allowed_names: tuple[str, ...] = (),
    ) -> list[str]:
        """Return a list of violation codes (empty list == draft is clean)."""
        violations: list[str] = []
        if not text or not text.strip():
            return ["empty_draft"]
        violations += self.check_length(text)

        # booking link / URLs
        booking = _clean_url(self.config.booking_url)
        booking_host = re.sub(r"^https?://", "", booking).split("/")[0]
        for url in URL_RE.findall(text):
            if _clean_url(url) != booking:
                violations.append(f"unverified_link:{url.rstrip('.,;:!?)')}")
        scrubbed = URL_RE.sub(" ", text)

        # emails
        allowed_emails = {event.lead_email.lower(), *[e.lower() for e in extra_allowed_emails]}
        for email in EMAIL_RE.findall(scrubbed):
            if email.lower() not in allowed_emails:
                violations.append(f"unverified_email:{email.lower()}")
        scrubbed = EMAIL_RE.sub(" ", scrubbed)

        # bare domains
        allowed_hosts = {event.company_domain.lower(), booking_host}
        for dom in BARE_DOMAIN_RE.findall(scrubbed):
            if dom.lower() not in allowed_hosts:
                violations.append(f"unverified_domain:{dom.lower()}")
        scrubbed = BARE_DOMAIN_RE.sub(" ", scrubbed)

        # pricing
        allowed_prices = {_norm_price(a) for a in self.config.allowed_pricing_anchors}
        for price in PRICE_RE.findall(scrubbed):
            if _norm_price(price) not in allowed_prices:
                violations.append(f"unverified_price:{price.strip()}")
        scrubbed = PRICE_RE.sub(" ", scrubbed)

        # role title
        role = event.role_title.strip().lower()
        for m in ROLE_RE.finditer(scrubbed):
            found = m.group(0).strip().lower()
            if not role or (found not in role and role not in found):
                violations.append(f"role_mismatch:{m.group(0).strip()}")

        # company / person / product names: any mid-sentence proper noun must be verified
        allowed = self._allowed_tokens(event, dossier, extra_allowed_names)
        flat = re.sub(r"[\u2019']\w+", "", scrubbed)
        for m in PROPER_RE.finditer(flat):
            token = m.group(0)
            if SENTENCE_START_RE.search(flat[: m.start()]):
                continue
            if token.lower() in allowed or token in GENERIC_ALLOWED:
                continue
            code = f"unverified_entity:{token}"
            if code not in violations:
                violations.append(code)
        return violations

    def _allowed_tokens(self, event: InboundReplyEvent, dossier: CompanyDossier, extra_names: tuple[str, ...]) -> set[str]:
        sources = [
            event.lead_name, event.first_name, event.role_title, event.subject, event.original_signal,
            event.reply_text, dossier.company_name, dossier.pricing_model, self.config.sender_name,
            " ".join(self.config.known_entities), " ".join(dossier.detected_tech_stack), " ".join(extra_names),
        ]
        tokens: set[str] = set()
        for s in sources:
            for t in re.findall(r"[A-Za-z0-9]+", s or ""):
                tokens.add(t.lower())
        return tokens


# --------------------------------------------------------------------------- deterministic playbook (Tier 3)
def _pick(seed: str, n: int) -> int:
    return sum(ord(c) for c in seed) % n


def _anchor_for(dossier: CompanyDossier, anchors: list[str]) -> str:
    band = dossier.employee_band
    idx = 0 if band in ("1-10", "11-50") else 1 if band in ("51-200", "201-500") else 2
    return anchors[min(idx, len(anchors) - 1)]


@dataclass
class DraftContext:
    first: str
    company: str
    url: str
    sender: str
    anchor: str
    competitor: str
    referred: str
    role_lead: str


_TEMPLATES: dict[DealState, list[tuple[str, str]]] = {
    DealState.WANTS_VIDEO: [
        ("Hi {first}, absolutely. I'll send a 2-minute walkthrough showing how teams like {company} turn replies into "
         "booked calls without dropping the thread. If you'd rather see it live, grab 15 minutes here: {url}\n\nBest,\n{sender}",
         "Hi {first}, happy to send the video. So I show the right part, what matters more at {company}: faster reply "
         "handling or keeping warm leads from going cold?\n\nThanks,\n{sender}"),
        ("Hi {first}, on it. The video is short, about two minutes, and walks through one real reply from first answer to "
         "booked call. Want a live version instead? Pick a slot here: {url}\n\nBest,\n{sender}",
         "Hi {first}, sending the video over shortly. To tailor it, where do replies tend to stall at {company}, before "
         "the first answer or after it?\n\nThanks,\n{sender}"),
    ],
    DealState.ASKING_PRICE: [
        ("Hi {first}, fair question. Teams around the size of {company} typically start at {anchor}, with the exact figure "
         "depending on volume and inboxes. I can walk through what that includes in 15 minutes: {url}\n\nBest,\n{sender}",
         "Hi {first}, happy to share numbers. Pricing usually starts at {anchor}, but before I guess, how many replies does "
         "{company} handle in a typical week? That tells me whether that tier fits.\n\nThanks,\n{sender}"),
        ("Hi {first}, straight answer: most teams like {company} land at {anchor} to start. I can break down what's included "
         "on a quick call, grab a time here: {url}\n\nBest,\n{sender}",
         "Hi {first}, glad to be specific. Plans start at {anchor}.{role_lead} are you mostly after reply triage, or the "
         "full follow-through to a booked call?\n\nThanks,\n{sender}"),
    ],
    DealState.USING_COMPETITOR: [
        ("Hi {first}, understood, and I'm not suggesting a rip-and-replace of {competitor}. Many teams keep it and add us "
         "alongside to catch replies that slip through. Worth 15 minutes to compare? {url}\n\nBest,\n{sender}",
         "Hi {first}, thanks for being upfront about {competitor}. What's one thing you wish it handled better at "
         "{company}? If there's a gap, I'm happy to show how we cover it.\n\nThanks,\n{sender}"),
        ("Hi {first}, fair enough. Switching away from {competitor} is rarely worth it on its own, so the real question is "
         "whether we add something it lacks. I can show that in 15 minutes: {url}\n\nBest,\n{sender}",
         "Hi {first}, appreciate the context on {competitor}. If you could change one thing about how replies get handled "
         "at {company} today, what would it be?\n\nThanks,\n{sender}"),
    ],
    DealState.TIMING_LATER: [
        ("Hi {first}, no problem, timing matters. I'll step back for now. If it's useful, here's my calendar for whenever "
         "{company} is ready to revisit: {url}\n\nBest,\n{sender}",
         "Hi {first}, understood. So I follow up at a useful moment, what would need to change at {company} for this to "
         "become a priority, a hiring push or a quarter-end target?\n\nThanks,\n{sender}"),
        ("Hi {first}, totally fair. I'll pause outreach and leave this with you. Whenever the timing is right, you can "
         "book 15 minutes here: {url}\n\nBest,\n{sender}",
         "Hi {first}, thanks for the honest answer. When would you like me to check back, and is there anything specific "
         "at {company} I should watch for before then?\n\nThanks,\n{sender}"),
    ],
    DealState.REFERRAL: [
        ("Hi {first}, thank you for pointing me to {referred}. I'll reach out directly and mention you suggested it. If "
         "you'd like to be looped in, here's a link to a short call: {url}\n\nBest,\n{sender}",
         "Hi {first}, really appreciate the introduction to {referred}. Is there anything specific at {company} you'd like "
         "me to focus on when I reach out?\n\nThanks,\n{sender}"),
        ("Hi {first}, thanks for the pointer to {referred}. I'll send a short note with the context so you don't have to "
         "relay anything. Happy to share my calendar too: {url}\n\nBest,\n{sender}",
         "Hi {first}, thanks for connecting me with {referred}. Would it help if I kept you copied, or would you rather I "
         "take it from here?\n\nThanks,\n{sender}"),
    ],
    DealState.READY_TO_BOOK: [
        ("Hi {first}, great, let's get it on the calendar. Pick whatever 15-minute slot suits you here: {url}\n\nI'll send "
         "a short agenda beforehand so we use the time well.\n\nBest,\n{sender}",
         "Hi {first}, glad to. You can grab a time here: {url}\n\nAnything specific about {company} you'd like us to cover "
         "so I prepare the right examples?\n\nThanks,\n{sender}"),
        ("Hi {first}, perfect. Here's my calendar: {url}\n\nChoose any 15-minute slot and I'll come prepared with examples "
         "relevant to {company}.\n\nBest,\n{sender}",
         "Hi {first}, looking forward to it. Book a time here: {url}\n\nIf you tell me who else should join from {company}, "
         "I'll tailor the session.\n\nThanks,\n{sender}"),
    ],
    DealState.UNSUBSCRIBE: [
        ("Hi {first}, understood. I've removed you from our list and you won't hear from us again. Apologies for the "
         "interruption.\n\nBest,\n{sender}",
         "Hi {first}, done. You're off our list and won't receive further emails. Sorry to have bothered you."
         "\n\nBest,\n{sender}"),
    ],
}


class DeterministicPlaybookEngine:
    """Tier 3: template playbooks filled only with verified fields. Always available, always guard-clean."""

    def draft(
        self, state: DealState, event: InboundReplyEvent, dossier: CompanyDossier, config: SystemConfig,
        competitor: str | None = None, referral: Referral | None = None,
    ) -> tuple[str, str]:
        variants = _TEMPLATES[state]
        variant = variants[_pick(event.event_id, len(variants))]
        role = event.role_title.strip()
        ctx = DraftContext(
            first=event.first_name,
            company=dossier.company_name or event.company_domain,
            url=config.booking_url,
            sender=config.sender_name,
            anchor=_anchor_for(dossier, config.allowed_pricing_anchors),
            competitor=competitor or "your current tool",
            referred=(referral.name if referral and referral.name else "your colleague"),
            role_lead=(f" In your role as {role}," if role else " Quick question:"),
        )
        values = ctx.__dict__
        return variant[0].format(**values), variant[1].format(**values)


# --------------------------------------------------------------------------- live LLM tiers
def urllib_json_post(url: str, headers: dict, payload: dict, timeout: float) -> dict:
    """Default JSON-over-HTTPS transport; raises ProviderError on any failure."""
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json", **headers}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - fixed provider URLs
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise ProviderError(f"HTTP {exc.code}") from exc
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        raise ProviderError(f"{type(exc).__name__}: {exc}") from exc


class GeminiClient:
    name = PROVIDER_GEMINI

    def __init__(self, api_key: str, transport: Transport, model: str = "gemini-2.0-flash", timeout: float = 12.0):
        self.api_key, self.transport, self.model, self.timeout = api_key, transport, model, timeout

    def generate(self, system: str, user: str) -> str:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{self.model}:generateContent"
        payload = {
            "systemInstruction": {"parts": [{"text": system}]},
            "contents": [{"role": "user", "parts": [{"text": user}]}],
            "generationConfig": {"temperature": 0.4, "maxOutputTokens": 700, "responseMimeType": "application/json"},
        }
        data = self.transport(url, {"x-goog-api-key": self.api_key}, payload, self.timeout)
        try:
            return data["candidates"][0]["content"]["parts"][0]["text"]
        except (KeyError, IndexError, TypeError) as exc:
            raise ProviderError("malformed Gemini response") from exc


class OpenRouterClient:
    name = PROVIDER_OPENROUTER

    def __init__(self, api_key: str, transport: Transport, model: str = "meta-llama/llama-3.3-70b-instruct:free",
                 timeout: float = 15.0):
        self.api_key, self.transport, self.model, self.timeout = api_key, transport, model, timeout

    def generate(self, system: str, user: str) -> str:
        payload = {
            "model": self.model,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
            "temperature": 0.4,
            "max_tokens": 700,
            "response_format": {"type": "json_object"},
        }
        data = self.transport("https://openrouter.ai/api/v1/chat/completions",
                              {"Authorization": f"Bearer {self.api_key}"}, payload, self.timeout)
        try:
            return data["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError) as exc:
            raise ProviderError("malformed OpenRouter response") from exc


def build_prompts(
    event: InboundReplyEvent, dossier: CompanyDossier, config: SystemConfig, cls: Classification, anchor: str,
) -> tuple[str, str]:
    system = (
        "You are the Objection Council inside a B2B sales co-pilot. Write two reply drafts to a prospect. "
        "Draft A is Direct / Value-First. Draft B is Short Consultative (ends in one question). "
        f"Each draft MUST be under {config.max_draft_words} words, plain text, no markdown. "
        "Use ONLY the verified facts supplied. Never invent prices, links, names, roles, customers or statistics. "
        "Reply with a single JSON object: {\"deal_state\": str, \"draft_a\": str, \"draft_b\": str}."
    )
    facts = {
        "lead_first_name": event.first_name,
        "role_title": event.role_title or None,
        "company_name": dossier.company_name,
        "company_domain": dossier.company_domain,
        "employee_band": dossier.employee_band,
        "tech_stack": dossier.detected_tech_stack,
        "booking_url": config.booking_url,
        "allowed_prices": config.allowed_pricing_anchors,
        "suggested_price_anchor": anchor,
        "sender_name": config.sender_name,
        "detected_deal_state": cls.state.value,
        "competitor_mentioned": cls.competitor,
        "referred_contacts": [{"name": r.name, "email": r.email} for r in cls.referrals],
        "allowed_states": [s.value for s in DealState],
    }
    user = f"VERIFIED FACTS:\n{json.dumps(facts)}\n\nPROSPECT REPLY:\n{strip_quoted(event.reply_text)[:1500]}"
    return system, user


def parse_llm_json(raw: str) -> dict:
    text = raw.strip()
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.I)
    start, end = text.find("{"), text.rfind("}")
    if start == -1 or end <= start:
        raise ProviderError("no JSON object in model output")
    try:
        obj = json.loads(text[start: end + 1])
    except ValueError as exc:
        raise ProviderError("invalid JSON from model") from exc
    if not isinstance(obj, dict):
        raise ProviderError("model JSON is not an object")
    return obj


# --------------------------------------------------------------------------- the council
@dataclass
class CouncilDecision:
    deal_state: DealState
    intent_score: float
    draft_a: str
    draft_b: str
    guard_passed: bool
    violations: list[str]
    provider_used: str
    latency_ms: float
    log: list[str]
    referrals: list[Referral]


class ObjectionAndAngleCouncil:
    def __init__(
        self,
        gemini_api_key: str | None = None,
        openrouter_api_key: str | None = None,
        transport: Transport | None = None,
        gemini_model: str | None = None,
        openrouter_model: str | None = None,
        timeout: float | None = None,
        use_env: bool = True,
    ):
        env = os.environ if use_env else {}
        self.gemini_key = (gemini_api_key if gemini_api_key is not None else env.get("GEMINI_API_KEY", "")).strip()
        self.openrouter_key = (
            openrouter_api_key if openrouter_api_key is not None else env.get("OPENROUTER_API_KEY", "")
        ).strip()
        self.transport = transport or urllib_json_post
        self.playbook = DeterministicPlaybookEngine()
        self.extractor = ReferralExtractor()
        kw = {} if timeout is None else {"timeout": timeout}
        self.tiers: list = []
        if self.gemini_key:
            self.tiers.append(GeminiClient(self.gemini_key, self.transport,
                                           gemini_model or env.get("GEMINI_MODEL", "gemini-2.0-flash"), **kw))
        if self.openrouter_key:
            self.tiers.append(OpenRouterClient(
                self.openrouter_key, self.transport,
                openrouter_model or env.get("OPENROUTER_MODEL", "meta-llama/llama-3.3-70b-instruct:free"), **kw))

    @property
    def mode(self) -> str:
        return "live" if self.tiers else PROVIDER_SIMULATED

    @property
    def fallback_label(self) -> str:
        return PROVIDER_PLAYBOOK if self.tiers else PROVIDER_SIMULATED

    def deliberate(self, event: InboundReplyEvent, dossier: CompanyDossier, config: SystemConfig) -> CouncilDecision:
        t0 = time.perf_counter()
        guard = HallucinationGuard(config)
        cls = classify_reply(event, self.extractor)
        referral = cls.referrals[0] if cls.referrals else None
        allowed_emails = tuple(r.email for r in cls.referrals)
        allowed_names = tuple(r.name for r in cls.referrals if r.name) + ((cls.competitor,) if cls.competitor else ())
        anchor = _anchor_for(dossier, config.allowed_pricing_anchors)
        log_lines: list[str] = [f"classified:{cls.state.value}:{cls.cues[0] if cls.cues else ''}"]
        state = cls.state

        def finish(a: str, b: str, provider: str, st: DealState) -> CouncilDecision:
            violations = guard.verify(a, event, dossier, allowed_emails, allowed_names)
            violations += [f"B:{v}" for v in guard.verify(b, event, dossier, allowed_emails, allowed_names)]
            return CouncilDecision(
                deal_state=st,
                intent_score=score_intent(st, dossier, strip_quoted(event.reply_text), cls.confident),
                draft_a=a, draft_b=b, guard_passed=not violations, violations=violations,
                provider_used=provider, latency_ms=round((time.perf_counter() - t0) * 1000.0, 3),
                log=log_lines, referrals=cls.referrals,
            )

        if state != DealState.UNSUBSCRIBE:
            for tier in self.tiers:
                try:
                    raw = tier.generate(*build_prompts(event, dossier, config, cls, anchor))
                    parsed = parse_llm_json(raw)
                    a, b = parsed.get("draft_a"), parsed.get("draft_b")
                    if not isinstance(a, str) or not isinstance(b, str) or not a.strip() or not b.strip():
                        raise ProviderError("drafts missing from model output")
                    a, b = a.strip(), b.strip()
                    chosen = state
                    if not cls.confident:
                        try:
                            chosen = DealState(str(parsed.get("deal_state", "")).upper())
                            if chosen == DealState.UNSUBSCRIBE:
                                chosen = state
                        except ValueError:
                            chosen = state
                    decision = finish(a, b, tier.name, chosen)
                    if decision.guard_passed:
                        log_lines.append(f"tier:{tier.name}:accepted")
                        return decision
                    log_lines.append(f"tier:{tier.name}:rejected_by_guard:{';'.join(decision.violations[:4])}")
                except ProviderError as exc:
                    log_lines.append(f"tier:{tier.name}:failed:{exc}")
                except Exception as exc:  # never let a provider bug break the pipeline
                    log_lines.append(f"tier:{tier.name}:error:{type(exc).__name__}")

        a, b = self.playbook.draft(state, event, dossier, config, cls.competitor, referral)
        log_lines.append(f"tier:{self.fallback_label}:used")
        return finish(a, b, self.fallback_label, state)
