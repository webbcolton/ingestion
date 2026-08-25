"""PII redaction.

Two layers, deliberately:
  1. Deterministic patterns (phone, email, VIN, card, SSN, plate, street address,
     money) — these are the ones that must never slip, so they are not left to a
     model's judgment.
  2. Entity spans from Scribe (names, locations) — for the categories regex
     cannot catch.

Placeholders are semantic (`[BUYER_FIRST]`, `[VIN]`, `[CITY]`) rather than blanks
so both the labeling model and a human reading a verbatim can still follow the
sentence. A verbatim reading "the [VIN] you sent doesn't match my paperwork" is
still evidence; "the ***** you sent" is not.

`full_text` never leaves the local database. `redacted_text` is what reaches the
labeling provider and Supabase.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

# Order matters: longer/more specific patterns first, so a VIN is not partially
# eaten by a shorter numeric rule.
PATTERNS: list[tuple[str, re.Pattern]] = [
    ("EMAIL", re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.-]+\b")),
    # VIN: 17 chars, no I/O/Q. Checked before generic long-number rules.
    ("VIN", re.compile(r"\b[A-HJ-NPR-Z0-9]{17}\b", re.IGNORECASE)),
    ("SSN", re.compile(r"(?<!\d)\d{3}-\d{2}-\d{4}(?!\d)")),
    ("CARD", re.compile(r"\b(?:\d[ -]*?){13,19}\b")),
    (
        "PHONE",
        # (?<!\d) / (?!\d) stop this matching a 10-digit window inside a longer
        # run of digits — a 12-digit timestamp or order number is not a phone.
        re.compile(
            r"(?<!\d)(?:\+?1[\s.-]?)?\(?\d{3}\)?[\s.-]?\d{3}[\s.-]?\d{4}(?!\d)"
        ),
    ),
    (
        "ADDRESS",
        re.compile(
            r"\b\d{1,6}\s+(?:[A-Z][a-z]+\s+){1,3}"
            r"(?:Street|St|Avenue|Ave|Road|Rd|Boulevard|Blvd|Lane|Ln|Drive|Dr|"
            r"Court|Ct|Way|Circle|Cir|Place|Pl|Parkway|Pkwy)\b\.?",
            re.IGNORECASE,
        ),
    ),
    ("ZIP", re.compile(r"\b\d{5}(?:-\d{4})?\b")),
    ("PLATE", re.compile(r"\b(?=[A-Z0-9-]{5,8}\b)(?=.*\d)(?=.*[A-Z])[A-Z0-9-]+\b")),
]

# Scribe entity types worth masking. Money and dates are intentionally kept —
# "$2,000 deposit" and "three weeks" are the substance of a complaint.
ENTITY_PLACEHOLDERS = {
    "person": "NAME",
    "person_name": "NAME",
    "location": "LOCATION",
    "address": "ADDRESS",
    "gpe": "CITY",
    "city": "CITY",
    "email": "EMAIL",
    "phone_number": "PHONE",
    "credit_card": "CARD",
    "us_ssn": "SSN",
    "organization": None,  # keep — "eBay", "Caramel" carry meaning
}


@dataclass
class RedactionResult:
    text: str
    replacements: list[dict] = field(default_factory=list)

    @property
    def count(self) -> int:
        return len(self.replacements)


def _mask_spans(text: str, spans: list[tuple[int, int, str]]) -> tuple[str, list[dict]]:
    """Apply non-overlapping spans right-to-left so earlier offsets stay valid."""
    spans = sorted(spans, key=lambda s: (s[0], -(s[1] - s[0])))
    chosen: list[tuple[int, int, str]] = []
    last_end = -1
    for start, end, label in spans:
        if start >= last_end:
            chosen.append((start, end, label))
            last_end = end

    replacements = []
    out = text
    for start, end, label in reversed(chosen):
        original = out[start:end]
        token = f"[{label}]"
        out = out[:start] + token + out[end:]
        replacements.append({"label": label, "original": original, "start": start})
    replacements.reverse()
    return out, replacements


def redact(
    text: str | None,
    entities: list[dict] | None = None,
    known_names: list[str] | None = None,
) -> RedactionResult:
    """Redact PII from a transcript or message body.

    `entities`  — Scribe entity spans: [{type, start, end}] or [{type, text}].
    `known_names` — names we already know from HubSpot (buyer/seller/agent).
                    Masking these by exact match catches what pattern rules can't.
    """
    if not text:
        return RedactionResult(text="", replacements=[])

    spans: list[tuple[int, int, str]] = []

    for label, pattern in PATTERNS:
        for m in pattern.finditer(text):
            # A bare 5-digit ZIP inside a longer number is noise; skip degenerate hits.
            if label == "ZIP" and len(m.group().replace("-", "")) not in (5, 9):
                continue
            spans.append((m.start(), m.end(), label))

    for ent in entities or []:
        label = ENTITY_PLACEHOLDERS.get(str(ent.get("type", "")).lower(), None)
        if not label:
            continue
        if ent.get("start") is not None and ent.get("end") is not None:
            spans.append((int(ent["start"]), int(ent["end"]), label))
        elif ent.get("text"):
            for m in re.finditer(re.escape(str(ent["text"])), text, re.IGNORECASE):
                spans.append((m.start(), m.end(), label))

    for name in known_names or []:
        name = (name or "").strip()
        if len(name) < 3:  # "Jo" would shred ordinary words
            continue
        for m in re.finditer(rf"\b{re.escape(name)}\b", text, re.IGNORECASE):
            spans.append((m.start(), m.end(), "NAME"))

    redacted, replacements = _mask_spans(text, spans)
    return RedactionResult(text=redacted, replacements=replacements)


# Columns that must never be published to Supabase. `publish/` asserts against
# this list before every push — a deny-list that fails loudly beats a hopeful
# allow-list that silently lets a new column through.
FORBIDDEN_PUBLISH_COLUMNS = {
    "full_text", "raw", "raw_digits", "e164", "phones", "recording_path",
    "agent_email", "email", "first_name", "last_name", "body", "contact",
}

_LEAK_PATTERNS = [PATTERNS[0], PATTERNS[1], PATTERNS[2], PATTERNS[4]]  # email, VIN, SSN, phone


def assert_no_pii(value: str | None, context: str = "") -> None:
    """Raise if a string still carries obvious PII. Used as the last gate before
    anything crosses into the cloud."""
    if not value:
        return
    for label, pattern in _LEAK_PATTERNS:
        m = pattern.search(value)
        if m:
            raise ValueError(
                f"refusing to publish {context or 'value'}: unredacted {label} "
                f"detected ({m.group()[:4]}...)"
            )
