"""Labeling output contract and validation.

Validation is strict on purpose. A label outside the taxonomy is worse than no
label: it silently splits a theme into two and makes trends unreadable. Invalid
values are coerced to a safe default and counted, so the eval harness surfaces a
model that keeps drifting rather than quietly absorbing it.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from pipeline.taxonomy import load_taxonomy

TRIAGE_KEYS = {"is_substantive", "interaction_class", "party_hint", "surface_hint",
               "one_line", "confidence"}


@dataclass
class ValidationReport:
    coerced: list[str] = field(default_factory=list)
    dropped: list[str] = field(default_factory=list)

    @property
    def clean(self) -> bool:
        return not self.coerced and not self.dropped


def _pick(value, allowed: list[str], default, field_name: str, report: ValidationReport):
    if value in allowed:
        return value
    if value not in (None, "", "null"):
        report.coerced.append(f"{field_name}={value!r}->{default!r}")
    return default


def validate_triage(raw: dict) -> tuple[dict, ValidationReport]:
    tax = load_taxonomy()
    report = ValidationReport()

    interaction_class = _pick(
        raw.get("interaction_class"), tax.interaction_classes,
        "generic_outreach", "interaction_class", report,
    )
    # The model's boolean and its class must agree. The taxonomy is authoritative:
    # a class marked non-substantive cannot be flagged substantive and vice versa.
    is_substantive = interaction_class in tax.substantive_classes

    return {
        "is_substantive": is_substantive,
        "interaction_class": interaction_class,
        "party_hint": _pick(raw.get("party_hint"), tax.parties, "unclear", "party_hint", report),
        "surface_hint": _pick(
            raw.get("surface_hint"), tax.surfaces, "neither", "surface_hint", report
        ),
        "one_line": (raw.get("one_line") or "").strip()[:500],
        "confidence": _clamp(raw.get("confidence")),
    }, report


def validate_insight(raw: dict) -> tuple[dict, ValidationReport]:
    tax = load_taxonomy()
    report = ValidationReport()

    surface = _pick(raw.get("surface"), tax.surfaces, "neither", "surface", report)

    sub_surface = raw.get("sub_surface")
    valid_subs = tax.sub_surfaces_for(surface)
    if sub_surface not in valid_subs:
        if sub_surface not in (None, "", "null"):
            report.coerced.append(f"sub_surface={sub_surface!r} not valid for {surface}")
        sub_surface = None

    themes = [t for t in (raw.get("themes") or []) if t in tax.themes]
    for t in (raw.get("themes") or []):
        if t not in tax.themes:
            report.dropped.append(f"theme={t!r}")

    automation = raw.get("automation") or {}
    automation_type = _pick(
        automation.get("type"), tax.automation_types, "none", "automation.type", report
    )

    interaction_class = _pick(
        raw.get("interaction_class"), tax.interaction_classes,
        "product_issue", "interaction_class", report,
    )

    return {
        "interaction_class": interaction_class,
        "is_substantive": interaction_class in tax.substantive_classes,
        "party": _pick(raw.get("party"), tax.parties, "unclear", "party", report),
        "surface": surface,
        "sub_surface": sub_surface,
        "themes": themes,
        "issue_summary": (raw.get("issue_summary") or "").strip(),
        "transaction_summary": (raw.get("transaction_summary") or "").strip(),
        "verbatims": _clean_verbatims(raw.get("verbatims")),
        "automation": {
            "type": automation_type,
            "description": (automation.get("description") or "").strip(),
            "trigger": (automation.get("trigger") or "").strip(),
            "proposed_comms": (automation.get("proposed_comms") or "").strip(),
            "confidence": _clamp(automation.get("confidence")),
        },
        "severity": _pick(raw.get("severity"), tax.severities, "medium", "severity", report),
        "confidence": _clamp(raw.get("confidence")),
    }, report


def _clean_verbatims(raw) -> list[dict]:
    out = []
    for v in (raw or [])[:10]:
        if not isinstance(v, dict):
            continue
        quote = (v.get("redacted_quote") or v.get("quote") or "").strip()
        if not quote:
            continue
        out.append({
            "redacted_quote": quote,
            "source_id": str(v.get("source_id") or ""),
            "speaker": v.get("speaker") or "unknown",
            "timestamp": v.get("timestamp"),
        })
    return out


def _clamp(value) -> float:
    try:
        return max(0.0, min(1.0, float(value)))
    except (TypeError, ValueError):
        return 0.5
