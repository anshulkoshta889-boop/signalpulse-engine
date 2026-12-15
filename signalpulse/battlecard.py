"""One-page Pre-Call Battlecard generator (Markdown), fully deterministic."""

from signalpulse.models import BookingInfo, CompanyDossier, DealDraftPackage, DealState, InboundReplyEvent, SystemConfig

TALK_TRACKS: dict[DealState, list[tuple[str, str]]] = {
    DealState.WANTS_VIDEO: [
        ("\"Can you just send something async?\"", "Offer the 2-minute walkthrough, then anchor on one live example from their own inbox."),
        ("\"I need to show this to my team.\"", "Ask who else decides and offer a shareable recording plus a 15-minute group session."),
    ],
    DealState.ASKING_PRICE: [
        ("\"What does it cost?\"", "Lead with the matching anchor, then tie it to the cost of one lost reply."),
        ("\"That's more than we budgeted.\"", "Drop to the next tier down and trade scope, never invent a discount."),
    ],
    DealState.USING_COMPETITOR: [
        ("\"We're happy with our current tool.\"", "Position as additive: it catches replies the current tool misses. No rip-and-replace."),
        ("\"We're under contract.\"", "Ask when it renews and offer a side-by-side pilot before then."),
    ],
    DealState.TIMING_LATER: [
        ("\"Not a priority this quarter.\"", "Find the trigger (hiring push, quota reset) and agree a concrete revisit date."),
        ("\"Too busy to evaluate.\"", "Offer a fifteen-minute scoped trial with a single success metric."),
    ],
    DealState.REFERRAL: [
        ("\"Talk to my colleague instead.\"", "Thank the referrer, mention them by name, and keep them informed."),
        ("\"I'm not the decision maker.\"", "Map the buying committee and ask for a warm intro."),
    ],
    DealState.READY_TO_BOOK: [
        ("\"Walk me through it.\"", "Run the agenda below; show value in the first five minutes."),
        ("\"What are next steps?\"", "Propose a pilot with a dated review before the call ends."),
    ],
    DealState.UNSUBSCRIBE: [("\"Remove me.\"", "Do not pitch. Confirm removal and close the thread.")],
}

STACK_NOTES = {
    "HubSpot": "HubSpot present: show the reply-to-CRM handoff, keep sequences where they are.",
    "Salesforce": "Salesforce present: stress clean activity logging and no field sprawl.",
    "Apollo": "Apollo present: position as the layer that acts on replies after Apollo sends.",
    "Clay": "Clay present: they enrich well; show how reply context feeds the same data.",
    "Outreach": "Outreach present: sequencing is covered; pitch reply handling and kill-switch safety.",
    "Salesloft": "Salesloft present: sequencing is covered; pitch reply handling and kill-switch safety.",
}

DISCOVERY = [
    "How many replies per week land in the inbox today, and who handles them?",
    "What happens to a warm reply that sits unanswered for 24 hours?",
    "Which tools touch a lead between first email and booked call?",
    "What would a good quarter look like for this team, in booked meetings?",
    "Who else needs to be comfortable before a decision is made?",
]


def build_battlecard(
    booking: BookingInfo,
    dossier: CompanyDossier,
    package: DealDraftPackage | None,
    event: InboundReplyEvent | None,
    config: SystemConfig,
) -> str:
    name = booking.name or (event.lead_name if event else "") or booking.email
    role = event.role_title if event and event.role_title else "role not provided"
    state = package.deal_state if package else DealState.READY_TO_BOOK
    intent = f"{package.intent_score:.0f}/100" if package else "n/a (direct booking)"
    signal = event.original_signal if event and event.original_signal else "No original signal on file."
    when = booking.start_time or "time not provided"

    lines = [
        f"# Pre-Call Battlecard: {name} ({dossier.company_name or dossier.company_domain})",
        f"*Booked via {booking.source} | {when} | {booking.title or '15-minute intro'}*",
        "",
        "## Snapshot",
        f"- **Contact:** {name} ({role}), {booking.email}",
        f"- **Company:** {dossier.company_name} ({dossier.company_domain}), {dossier.employee_band} employees",
        f"- **Pricing model:** {dossier.pricing_model}",
        f"- **Tech stack:** {', '.join(dossier.detected_tech_stack) or 'unknown'}",
        f"- **Hiring:** {dossier.open_roles_summary}",
        f"- **Account urgency:** {dossier.urgency_score:.0f}/100",
        "",
        "## Why they booked",
        f"- **Original signal:** {signal}",
        f"- **Reply stage:** {state.value} (intent {intent})",
    ]
    if event and event.reply_text.strip():
        excerpt = " ".join(event.reply_text.split())[:180]
        lines.append(f"- **Their words:** {excerpt}")
    lines += ["", "## Likely objections and responses"]
    for objection, answer in TALK_TRACKS[state][:2]:
        lines.append(f"- {objection} -> {answer}")
    notes = [STACK_NOTES[t] for t in dossier.detected_tech_stack if t in STACK_NOTES][:2]
    if notes:
        lines += ["", "## Competitive and stack notes"] + [f"- {n}" for n in notes]
    lines += ["", "## Discovery questions"] + [f"{i}. {q}" for i, q in enumerate(DISCOVERY, 1)]
    lines += [
        "",
        "## Pricing guardrails",
        f"- Approved anchors only: {', '.join(config.allowed_pricing_anchors)}",
        "- No custom discounts or unverified claims on the call.",
        "",
        "## 15-minute agenda",
        "1. (2 min) Confirm goals and current reply workflow",
        "2. (8 min) Live walkthrough tied to their stack",
        "3. (3 min) Pricing anchor and fit",
        "4. (2 min) Agree next step and owner",
        "",
        f"*Rebook link: {config.booking_url}*",
    ]
    return "\n".join(lines)
