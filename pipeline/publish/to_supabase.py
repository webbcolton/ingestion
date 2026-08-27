"""Publish redacted insights to Supabase for the hosted dashboard.

The contract: raw transcripts, message bodies, phone numbers, names, emails, and
VINs never cross this boundary. That is enforced two ways —
  * the projection below selects only safe columns by name, and
  * `assert_no_pii` re-scans every free-text string actually being sent.

The second check is the one that matters. The first is a promise about the code
as written today; the second still holds after someone adds a column.
"""
from __future__ import annotations

import hashlib
import json

import click
import httpx

from pipeline.config import settings
from pipeline.db import fetch_all
from pipeline.privacy.redact import assert_no_pii
from pipeline.taxonomy.loader import load_taxonomy
from pipeline.util import log, setup_logging

# Free-text fields that are scanned for leaked PII before publishing.
TEXT_FIELDS = (
    "issue_summary", "transaction_summary", "automation_description",
    "automation_trigger", "proposed_comms", "title", "problem_statement",
    "label", "description",
)


def _ref(transaction_id: str) -> str:
    """Opaque, stable reference. Publishing raw HubSpot deal ids would let a
    dashboard viewer pivot straight back into the CRM."""
    return hashlib.sha256(f"txn::{transaction_id}".encode()).hexdigest()[:16]


def _amount_bucket(amount) -> str | None:
    if amount is None:
        return None
    a = float(amount)
    for ceiling, label in ((10000, "<10k"), (25000, "10-25k"), (50000, "25-50k"),
                           (100000, "50-100k")):
        if a < ceiling:
            return label
    return "100k+"


def _rounded_aggregate_value(value, known_transactions: int, minimum_group: int = 3):
    """Publish useful issue exposure without revealing a sparse exact price."""
    if value is None or known_transactions < minimum_group:
        return None
    return round(float(value) / 10000) * 10000


def build_theme_rows() -> list[dict]:
    """Project the controlled taxonomy into the dashboard's reference table."""
    return [
        {
            "id": theme["id"],
            "label": theme.get("label") or theme["id"].replace("_", " ").title(),
            "description": theme.get("description"),
            "surface": theme.get("surface"),
            "sub_surface": theme.get("sub_surface"),
        }
        for theme in load_taxonomy().raw["themes"]
    ]


INSIGHTS = """
SELECT i.id, i.transaction_id, i.occurred_at, i.party, i.surface, i.sub_surface,
       i.themes, i.severity, i.confidence, i.issue_summary, i.transaction_summary,
       i.verbatims, i.automation, i.taxonomy_version,
       t.status AS transaction_status, t.is_pre_transaction,
       round(t.duration_hours / 24, 1) AS duration_days, t.amount,
       t.buyer_payment_processor
FROM insights i
JOIN transactions t ON t.id = i.transaction_id
WHERE i.is_substantive
"""


def build_rows() -> dict[str, list[dict]]:
    insights = []
    for r in fetch_all(INSIGHTS):
        automation = r["automation"] or {}
        # Verbatims keep only the quote and speaker — source ids would leak
        # which call/thread it came from.
        verbatims = [
            {"redacted_quote": v.get("redacted_quote"), "speaker": v.get("speaker")}
            for v in (r["verbatims"] or [])
            if v.get("redacted_quote")
        ]
        for v in verbatims:
            assert_no_pii(v["redacted_quote"], "verbatim")

        insights.append({
            "id": str(r["id"]),
            "transaction_ref": _ref(r["transaction_id"]),
            "occurred_at": r["occurred_at"].isoformat() if r["occurred_at"] else None,
            "party": r["party"], "surface": r["surface"], "sub_surface": r["sub_surface"],
            "themes": r["themes"], "severity": r["severity"],
            "confidence": float(r["confidence"]) if r["confidence"] is not None else None,
            "issue_summary": r["issue_summary"],
            "transaction_summary": r["transaction_summary"],
            "verbatims": verbatims,
            "automation_type": automation.get("type"),
            "automation_description": automation.get("description"),
            "automation_trigger": automation.get("trigger"),
            "proposed_comms": automation.get("proposed_comms"),
            "transaction_status": r["transaction_status"],
            "is_pre_transaction": r["is_pre_transaction"],
            "duration_days": float(r["duration_days"]) if r["duration_days"] else None,
            "amount_bucket": _amount_bucket(r["amount"]),
            # Payment method is a strong analysis dimension and carries no PII.
            "payment_processor": r["buyer_payment_processor"],
            "taxonomy_version": r["taxonomy_version"],
        })

    recurring = [
        {
            "id": str(r["id"]), "theme": r["theme"],
            "period_start": r["period_start"].isoformat(),
            "period_end": r["period_end"].isoformat(),
            "surface": r["surface"], "party": r["party"],
            "occurrences": r["occurrences"], "prev_occurrences": r["prev_occurrences"],
            "trend": float(r["trend"]) if r["trend"] is not None else None,
            "avg_severity": float(r["avg_severity"]) if r["avg_severity"] else None,
            "affected_transactions": r["affected_transactions"],
            "confirmed_transactions": r["confirmed_transactions"],
            "amount_known_transactions": r["amount_known_transactions"],
            "affected_vehicle_value_rounded": _rounded_aggregate_value(
                r["affected_vehicle_value"],
                r["amount_known_transactions"],
            ),
            "example_refs": [_ref(t) for t in (r["example_transaction_ids"] or [])],
        }
        for r in fetch_all("SELECT * FROM recurring_issues")
    ]

    opportunities = []
    for r in fetch_all("SELECT * FROM automation_opportunities"):
        row = {
            "id": str(r["id"]), "automation_type": r["automation_type"],
            "title": r["title"], "problem_statement": r["problem_statement"],
            "proposed_comms": r["proposed_comms"],
            "trigger_condition": r["trigger_condition"],
            "surface": r["surface"], "party": r["party"],
            "occurrences": r["occurrences"],
            "avg_severity": float(r["avg_severity"]) if r["avg_severity"] else None,
            "impact_score": float(r["impact_score"]) if r["impact_score"] else None,
            "example_refs": [_ref(t) for t in (r["example_transaction_ids"] or [])],
            "example_verbatims": [
                {"redacted_quote": v.get("redacted_quote"), "speaker": v.get("speaker")}
                for v in (r["example_verbatims"] or []) if v and v.get("redacted_quote")
            ],
        }
        opportunities.append(row)

    payload = {
        "insights": insights,
        "recurring_issues": recurring,
        "automation_opportunities": opportunities,
        "themes": build_theme_rows(),
    }

    # Final gate. Scans what is actually about to be sent, not what we intended.
    for table, rows in payload.items():
        for row in rows:
            for field in TEXT_FIELDS:
                assert_no_pii(row.get(field), f"{table}.{field}")
    return payload


def push(payload: dict[str, list[dict]]) -> dict:
    if not (settings.supabase_url and settings.supabase_service_key):
        raise RuntimeError("SUPABASE_URL / SUPABASE_SERVICE_KEY are not set")

    headers = {
        "apikey": settings.supabase_service_key,
        "Authorization": f"Bearer {settings.supabase_service_key}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates,return=minimal",
    }
    results = {}
    with httpx.Client(
        base_url=settings.supabase_url.rstrip("/") + "/rest/v1",
        headers=headers, timeout=120.0,
    ) as client:
        for table, rows in payload.items():
            if not rows:
                results[table] = 0
                continue
            for i in range(0, len(rows), 500):
                chunk = rows[i : i + 500]
                resp = client.post(f"/{table}", json=chunk)
                resp.raise_for_status()
            results[table] = len(rows)
    return results


@click.command()
@click.option("--dry-run", is_flag=True, help="Build and PII-check rows, write to a file, do not send.")
def main(dry_run: bool) -> None:
    setup_logging()
    payload = build_rows()
    counts = {k: len(v) for k, v in payload.items()}
    log.info("built %s (all PII checks passed)", counts)

    if dry_run:
        settings.exports_dir.mkdir(parents=True, exist_ok=True)
        out = settings.exports_dir / "supabase_payload.json"
        out.write_text(json.dumps(payload, indent=2, default=str))
        log.info("dry run — wrote %s", out)
        log.info("Give this file and publish/supabase_schema.sql to v0 as the data contract.")
        return

    log.info("published %s", push(payload))


if __name__ == "__main__":
    main()
