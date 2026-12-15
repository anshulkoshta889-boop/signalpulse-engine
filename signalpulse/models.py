"""Pydantic v2 schemas shared by every SignalPulse module."""

import re
import uuid
from datetime import datetime, timezone
from enum import Enum

from pydantic import BaseModel, Field, field_validator

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
DOMAIN_CLEAN_RE = re.compile(r"^(?:https?://)?(?:www\.)?", re.IGNORECASE)


def utcnow() -> datetime:
    """Timezone-aware current UTC time."""
    return datetime.now(timezone.utc)


def new_id(prefix: str) -> str:
    """Short unique identifier such as ``deal_3fa9c1d0b2e44a17``."""
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


class DealState(str, Enum):
    WANTS_VIDEO = "WANTS_VIDEO"
    ASKING_PRICE = "ASKING_PRICE"
    USING_COMPETITOR = "USING_COMPETITOR"
    TIMING_LATER = "TIMING_LATER"
    REFERRAL = "REFERRAL"
    READY_TO_BOOK = "READY_TO_BOOK"
    UNSUBSCRIBE = "UNSUBSCRIBE"


class DealStatus(str, Enum):
    PENDING_APPROVAL = "PENDING_APPROVAL"
    APPROVED_A = "APPROVED_A"
    APPROVED_B = "APPROVED_B"
    CUSTOM_EDITED = "CUSTOM_EDITED"
    MUTED = "MUTED"
    AUTO_STOPPED = "AUTO_STOPPED"


class CadenceState(str, Enum):
    ACTIVE_SEQUENCE = "ACTIVE_SEQUENCE"
    PAUSED_IN_CONVO = "PAUSED_IN_CONVO"
    BOOKED = "BOOKED"
    MUTED = "MUTED"


class DealAction(str, Enum):
    approve_a = "approve_a"
    approve_b = "approve_b"
    custom_edit = "custom_edit"
    inject_booking = "inject_booking"
    mute = "mute"


class InboundReplyEvent(BaseModel):
    """A triaged prospect reply (the RelayGuard ``reply.triaged`` contract)."""

    event_id: str = Field(default_factory=lambda: new_id("evt"))
    idempotency_key: str = ""
    lead_id: str = Field(min_length=1)
    lead_name: str = ""
    lead_email: str
    company_domain: str
    role_title: str = ""
    original_signal: str = ""
    inbox_id: str = "inbox_default"
    message_id: str = Field(min_length=1)
    subject: str = ""
    reply_text: str
    received_at_utc: datetime = Field(default_factory=utcnow)

    @field_validator("lead_email")
    @classmethod
    def _validate_email(cls, value: str) -> str:
        value = value.strip().lower()
        if not EMAIL_RE.match(value):
            raise ValueError("lead_email must be a valid email address")
        return value

    @field_validator("company_domain")
    @classmethod
    def _normalize_domain(cls, value: str) -> str:
        value = DOMAIN_CLEAN_RE.sub("", value.strip())
        value = value.split("/")[0].strip().lower()
        if not value or "." not in value:
            raise ValueError("company_domain must look like example.com")
        return value

    @field_validator("received_at_utc")
    @classmethod
    def _force_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    @property
    def dedupe_key(self) -> str:
        """Idempotency key, derived from inbox + message when not supplied."""
        return self.idempotency_key or f"{self.inbox_id}:{self.message_id}"

    @property
    def first_name(self) -> str:
        name = self.lead_name.strip()
        if name:
            return name.split()[0]
        local = self.lead_email.split("@")[0]
        token = re.split(r"[._\-+]", local)[0]
        return token.capitalize() if token.isalpha() else "there"


class CompanyDossier(BaseModel):
    """Structured company intelligence for a prospect."""

    company_domain: str
    company_name: str = ""
    employee_band: str = "11-50"
    pricing_model: str = "flat-tier"
    detected_tech_stack: list[str] = Field(default_factory=list)
    open_roles_summary: str = ""
    urgency_score: float = Field(default=0.0, ge=0, le=100)


class DealDraftPackage(BaseModel):
    """Everything an operator needs to approve a reply to a prospect."""

    deal_id: str = Field(default_factory=lambda: new_id("deal"))
    event_id: str
    lead_id: str = ""
    lead_email: str = ""
    deal_state: DealState
    intent_score: float = Field(default=0.0, ge=0, le=100)
    dossier: CompanyDossier
    draft_a_direct: str
    draft_b_consultative: str
    hallucination_check_passed: bool = False
    guard_violations: list[str] = Field(default_factory=list)
    council_log: list[str] = Field(default_factory=list)
    referred_emails: list[str] = Field(default_factory=list)
    status: DealStatus = DealStatus.PENDING_APPROVAL
    approved_body: str | None = None
    last_action: str | None = None
    provider_used: str = "simulated_council"
    latency_ms: float = 0.0
    created_at_utc: datetime = Field(default_factory=utcnow)
    updated_at_utc: datetime = Field(default_factory=utcnow)


class WorkerHeartbeat(BaseModel):
    worker_name: str
    status: str = "STARTING"
    last_heartbeat_utc: datetime = Field(default_factory=utcnow)
    processed_count: int = 0
    crash_count: int = 0
    restart_count: int = 0
    backoff_seconds: float = 0.0
    last_error: str | None = None


class SystemConfig(BaseModel):
    """Runtime configuration (persisted in the ledger, editable over the API)."""

    max_draft_words: int = Field(default=90, ge=20, le=400)
    allowed_pricing_anchors: list[str] = Field(
        default_factory=lambda: ["$1,250", "$2,500", "$3,500"], min_length=1
    )
    booking_url: str = "https://cal.com/demo/15min"
    relayguard_webhook_url: str = "http://127.0.0.1:8000/api/v1/events/approved-send"
    global_pause: bool = False
    sender_name: str = "Alex"
    known_entities: list[str] = Field(
        default_factory=lambda: [
            "HubSpot", "Apollo", "Salesforce", "Clay", "Outreach", "Salesloft",
            "Zapier", "Slack", "ZoomInfo", "Gong", "Instantly", "Smartlead",
            "Lemlist", "Pipedrive", "RelayGuard", "SignalPulse", "Loom",
        ]
    )


class BookingInfo(BaseModel):
    """Normalized Cal.com / Calendly booking."""

    email: str
    name: str = ""
    start_time: str | None = None
    end_time: str | None = None
    uid: str
    title: str = ""
    source: str = "cal.com"

    @field_validator("email")
    @classmethod
    def _lower_email(cls, value: str) -> str:
        return value.strip().lower()
