"""Deterministic offline provider.

Lets the whole pipeline, the eval harness, and the dashboard be exercised end to
end with no credentials and no spend. Keyword-driven, so `make demo` produces
plausible, stable output rather than noise.
"""
from __future__ import annotations

import hashlib
import json
import re

from pipeline.label.providers.base import ModelProvider

SIGNALS = [
    (r"\bid\b|identity|verif|licen[cs]e|document.*reject", "identity_verification_failure",
     "caramel_flow", "identity"),
    (r"title|lien|payoff|dmv|registration", "title_delay", "caramel_flow", "title"),
    (r"payment|deposit.*(pending|unpaid)|refund|transfer|charge", "payment_status_opacity",
     "caramel_flow", "payment"),
    (r"ship|transport|deliver|pick ?up|carrier", "shipping_coordination", "caramel_flow",
     "shipping"),
    (r"listing|photo|mileage|description|specs", "listing_information_gap", "ebay_flow",
     "view_item"),
    (r"order (status|details)|still says", "order_status_confusion", "ebay_flow",
     "order_details"),
    (r"message|reach (him|her|them)|not responding", "m2m_communication_breakdown",
     "ebay_flow", "m2m"),
]

CHITCHAT = re.compile(
    r"introduc|just (checking|following up|reaching)|confirm.*(time|appointment)|"
    r"talk (to|with) you|voicemail|call you back",
    re.IGNORECASE,
)


def _conversation_only(prompt: str) -> str:
    """Strip the metadata header so keyword matching sees the conversation.

    Without this a header line like "voicemail: False" makes the chit-chat
    pattern fire on the word "voicemail" and every unit triages as outreach.
    """
    if "--- CONVERSATION ---" in prompt:
        prompt = prompt.split("--- CONVERSATION ---", 1)[1]
    if "--- ALL COMMUNICATIONS FOR THIS TRANSACTION ---" in prompt:
        prompt = prompt.split("--- ALL COMMUNICATIONS FOR THIS TRANSACTION ---", 1)[1]
    return prompt.split("--- END ---", 1)[0]


def _detect(text: str):
    low = (text or "").lower()
    for pattern, theme, surface, sub in SIGNALS:
        if re.search(pattern, low):
            return theme, surface, sub
    return None, "neither", None


class StubProvider(ModelProvider):
    name = "stub"

    def complete(self, system: str, user: str, max_tokens: int = 4096) -> str:
        body = _conversation_only(user)
        theme, surface, sub = _detect(body)
        is_triage = "ONLY job in this pass" in system

        if is_triage:
            if theme is None or CHITCHAT.search(body):
                payload = {
                    "interaction_class": "generic_outreach", "party_hint": "unclear",
                    "surface_hint": "neither", "one_line": "Routine outreach, no product signal.",
                    "confidence": 0.8,
                }
            else:
                payload = {
                    "interaction_class": "product_issue",
                    "party_hint": "buyer" if "buy" in body.lower() else "seller",
                    "surface_hint": surface,
                    "one_line": f"Customer reports friction related to {theme.replace('_', ' ')}.",
                    "confidence": 0.75,
                }
            return json.dumps(payload)

        quote = _first_customer_line(body)
        seed = int(hashlib.sha256(body.encode()).hexdigest()[:8], 16)
        return json.dumps({
            "interaction_class": "product_issue" if theme else "generic_outreach",
            "party": "buyer" if "buy" in body.lower() else "seller",
            "surface": surface,
            "sub_surface": sub,
            "themes": [theme] if theme else [],
            "transaction_summary": "Stub summary of the transaction across all communications.",
            "issue_summary": (
                f"Stub issue summary for {theme.replace('_', ' ')}." if theme
                else "No product friction observed."
            ),
            "verbatims": ([{
                "redacted_quote": quote, "source_id": "stub", "speaker": "CUSTOMER",
                "timestamp": None,
            }] if quote else []),
            "automation": {
                "type": "proactive_notification" if theme else "none",
                "description": "Notify the customer when this state changes." if theme else "",
                "trigger": f"state change on {sub}" if sub else "",
                "proposed_comms": "Update: your [ITEM] moved to the next step." if theme else "",
                "confidence": 0.6,
            },
            "severity": ["low", "medium", "high", "blocking"][seed % 4] if theme else "low",
            "confidence": 0.7,
        })


def _first_customer_line(text: str) -> str:
    """Return a real substring so verbatim validation exercises its happy path."""
    for line in text.splitlines():
        if "CUSTOMER:" in line:
            candidate = line.split("CUSTOMER:", 1)[1].strip()
            if len(candidate) > 15:
                return candidate[:200]
    return ""
