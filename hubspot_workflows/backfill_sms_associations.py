"""Review-first backfill for historical HubSpot SMS associations.

The ongoing SMS Association Bridge workflow only links the most recent SMS
per contact, and only within a 30-minute recency window. Everything older
than that window — the bulk of history — never got a transaction association.

This script finds those orphans and proposes associations. Reporting is the
default and never writes to HubSpot. Applying requires a reviewed JSONL file
whose individual rows have ``review_decision`` set to ``approve``.

It is driven from the LOCAL database rather than the HubSpot API: we already
ingest every COMMUNICATION into `hubspot_communications` and every transaction
into `hubspot_transactions`, so candidate selection and transaction matching
happen in SQL/Python at zero API cost. The API is called only to WRITE each
association. That turns ~4 reads per contact into ~0 reads plus one PUT per
association.

Matching reuses `_pick_transaction` from pipeline.ingest.threading, so the
backfill, the ongoing workflow, and the pipeline's own Path-2 resolution all
agree on which transaction a message belongs to.

PREREQUISITE: run a full communications sync first, or the script will only
see whatever slice of history is already local:

    python -m pipeline.ingest.hubspot_communications

Usage:
    python -m hubspot_workflows.backfill_sms_associations report --limit 500
    # Review the generated JSONL and mark selected rows "approve", then:
    python -m hubspot_workflows.backfill_sms_associations apply <report.jsonl>
"""
from __future__ import annotations

import csv
import json
import time
from datetime import timedelta
from pathlib import Path

import click

from pipeline.config import settings
from pipeline.db import connect, fetch_all
from pipeline.ingest.hubspot import CONTACT_PROPERTIES, UPSERT_CONTACT, HubSpotClient
from pipeline.ingest.threading import _load_contact_transactions
from pipeline.privacy.redact import redact
from pipeline.util import log, setup_logging, to_e164

TRANSACTION_OBJECT_TYPE = "2-221504511"
SMS_TO_TRANSACTION_TYPE_ID = 258

# HubSpot allows 100 requests / 10s. 0.15s between writes leaves headroom for
# anything else hitting the token concurrently. HubSpotClient._request already
# retries 429s and transport errors with exponential backoff.
RATE_LIMIT_DELAY = 0.15
PRE_CREATE_DAYS = 7
POST_CLOSE_DAYS = 30
MAX_OPEN_WINDOW_DAYS = 180
REPORT_FIELDS = (
    "sms_id", "occurred_at", "direction", "redacted_message", "contact_id",
    "candidate_transactions", "status", "recommended_transaction_id", "method",
    "confidence", "reason", "review_decision", "approved_transaction_id",
    "review_notes",
)

# SMS that already carry a transaction association locally are skipped. The
# rest are candidates, grouped by contact so we resolve each contact's
# transaction set once.
SELECT_ORPHANS = """
SELECT hs_communication_id, contact_ids[1] AS contact_id, occurred_at,
       direction, message
FROM hubspot_communications
WHERE channel_type = 'SMS'
  AND occurred_at IS NOT NULL
  AND (transaction_ids IS NULL OR array_length(transaction_ids, 1) IS NULL)
  AND contact_ids IS NOT NULL AND array_length(contact_ids, 1) > 0
ORDER BY contact_ids[1], occurred_at
"""


def _put_association(hs: HubSpotClient, sms_id: str, txn_id: str) -> None:
    """Create one SMS -> transaction association."""
    time.sleep(RATE_LIMIT_DELAY)
    hs._request(
        "PUT",
        f"/crm/v4/objects/communications/{sms_id}"
        f"/associations/{TRANSACTION_OBJECT_TYPE}/{txn_id}",
        json=[{
            "associationCategory": "USER_DEFINED",
            "associationTypeId": SMS_TO_TRANSACTION_TYPE_ID,
        }],
    )


def classify_match(candidates: list[dict], occurred_at) -> dict:
    """Classify a contact-only SMS without making a nearest-date guess."""
    base = {
        "status": "unresolved",
        "recommended_transaction_id": None,
        "method": None,
        "confidence": 0.0,
    }
    if not candidates:
        return {**base, "reason": "contact_has_no_transactions"}
    if occurred_at is None:
        return {**base, "reason": "sms_has_no_timestamp"}

    within = []
    for candidate in candidates:
        created = candidate.get("created_at")
        if created is None:
            continue
        completed = candidate.get("completed_at")
        window_start = created - timedelta(days=PRE_CREATE_DAYS)
        window_end = (
            completed + timedelta(days=POST_CLOSE_DAYS)
            if completed
            else created + timedelta(days=MAX_OPEN_WINDOW_DAYS)
        )
        if window_start <= occurred_at <= window_end:
            within.append(candidate)

    if len(within) == 1:
        method = "contact_sole_window" if len(candidates) == 1 else "contact_window"
        confidence = 0.95 if method == "contact_sole_window" else 0.9
        return {
            "status": "proposed",
            "recommended_transaction_id": str(within[0]["txn_id"]),
            "method": method,
            "confidence": confidence,
            "reason": "exactly_one_transaction_window_contains_sms",
        }
    if len(within) > 1:
        return {**base, "status": "ambiguous", "reason": "multiple_transaction_windows_match"}
    return {**base, "reason": "no_transaction_window_matches"}


def _candidate_summary(candidates: list[dict]) -> list[dict]:
    return [
        {
            "transaction_id": str(candidate["txn_id"]),
            "created_at": candidate["created_at"].isoformat()
            if candidate.get("created_at") else None,
            "completed_at": candidate["completed_at"].isoformat()
            if candidate.get("completed_at") else None,
            "party": candidate.get("party"),
            "match_basis": candidate.get("match_basis"),
        }
        for candidate in candidates
    ]


def _known_names() -> list[str]:
    rows = fetch_all(
        """SELECT first_name, last_name FROM hubspot_contacts
           WHERE first_name IS NOT NULL OR last_name IS NOT NULL"""
    )
    return [
        name
        for row in rows
        for name in (row["first_name"], row["last_name"])
        if name and len(name) > 2
    ]


def refresh_orphan_contacts() -> int:
    """Read only the contacts needed by the current orphan set."""
    contact_ids = sorted({
        str(row["contact_id"])
        for row in fetch_all(SELECT_ORPHANS)
        if row.get("contact_id")
    })
    if not contact_ids:
        return 0

    refreshed = 0
    with HubSpotClient() as hs, connect() as conn:
        for offset in range(0, len(contact_ids), 100):
            batch = contact_ids[offset : offset + 100]
            payload = hs._request(
                "POST",
                "/crm/v3/objects/contacts/batch/read",
                json={
                    "properties": CONTACT_PROPERTIES,
                    "inputs": [{"id": contact_id} for contact_id in batch],
                },
            )
            for contact in payload.get("results", []):
                properties = contact.get("properties") or {}
                phones = sorted({
                    phone
                    for value in (properties.get("phone"), properties.get("mobilephone"))
                    if (phone := to_e164(value))
                })
                with conn.cursor() as cur:
                    cur.execute(
                        UPSERT_CONTACT,
                        {
                            "id": contact["id"],
                            "first_name": properties.get("firstname"),
                            "last_name": properties.get("lastname"),
                            "email": properties.get("email"),
                            "phones": phones,
                            "properties": json.dumps(properties),
                        },
                    )
                refreshed += 1
    return refreshed


def build_report(limit: int = 0) -> tuple[list[dict], dict]:
    orphans = fetch_all(SELECT_ORPHANS)
    if limit > 0:
        orphans = orphans[:limit]
    contact_txns = _load_contact_transactions()
    known_names = _known_names()
    stats = {"proposed": 0, "ambiguous": 0, "unresolved": 0}
    report = []

    for row in orphans:
        candidates = contact_txns.get(str(row["contact_id"]), [])
        classification = classify_match(candidates, row["occurred_at"])
        stats[classification["status"]] += 1
        report.append(
            {
                "sms_id": str(row["hs_communication_id"]),
                "occurred_at": row["occurred_at"].isoformat(),
                "direction": row["direction"],
                "redacted_message": redact(
                    row["message"] or "",
                    known_names=known_names,
                ).text,
                "contact_id": str(row["contact_id"]),
                "candidate_transactions": _candidate_summary(candidates),
                **classification,
                "review_decision": None,
                "approved_transaction_id": None,
                "review_notes": "",
            }
        )
    return report, stats


@click.group()
def cli() -> None:
    """Generate and apply reviewed SMS-to-transaction associations."""


@cli.command()
@click.option("--limit", type=int, default=0, help="Report at most N SMS (0 = all).")
@click.option("--out", type=click.Path(), default=None, help="Output JSONL path.")
@click.option(
    "--refresh-contacts/--no-refresh-contacts",
    default=True,
    help="Read required contact phones from HubSpot before matching.",
)
def report(limit: int, out: str | None, refresh_contacts: bool) -> None:
    """Create a local review file. This command never writes to HubSpot."""
    setup_logging()
    if refresh_contacts:
        refreshed = refresh_orphan_contacts()
        log.info("refreshed %d orphan contacts locally", refreshed)
    rows, stats = build_report(limit)
    settings.exports_dir.mkdir(parents=True, exist_ok=True)
    path = Path(out) if out else settings.exports_dir / "sms_association_review.jsonl"
    with path.open("w") as fh:
        for row in rows:
            fh.write(json.dumps(row, default=str) + "\n")
    csv_path = path.with_suffix(".csv")
    with csv_path.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=REPORT_FIELDS)
        writer.writeheader()
        for row in rows:
            csv_row = dict(row)
            csv_row["candidate_transactions"] = json.dumps(
                row["candidate_transactions"],
                default=str,
            )
            writer.writerow(csv_row)
    log.info(
        "review report: %d SMS — %d proposed, %d ambiguous, %d unresolved",
        len(rows), stats["proposed"], stats["ambiguous"], stats["unresolved"],
    )
    log.info("wrote %s and %s; no HubSpot changes were made", path, csv_path)
    log.info(
        "Review rows and set review_decision='approve'. For ambiguous rows, "
        "also set approved_transaction_id to one of candidate_transactions."
    )


def _review_rows(path: Path):
    if path.suffix.lower() == ".csv":
        with path.open(newline="") as fh:
            for row in csv.DictReader(fh):
                row["candidate_transactions"] = json.loads(
                    row.get("candidate_transactions") or "[]"
                )
                yield row
        return
    with path.open() as fh:
        for line in fh:
            if line.strip():
                yield json.loads(line)


def _approved_rows(path: Path, limit: int = 0) -> list[tuple[str, str]]:
    approved = []
    first_data_line = 2 if path.suffix.lower() == ".csv" else 1
    for line_number, row in enumerate(_review_rows(path), first_data_line):
        if row.get("review_decision") != "approve":
            continue
        transaction_id = (
            row.get("approved_transaction_id")
            or row.get("recommended_transaction_id")
        )
        candidate_ids = {
            str(candidate["transaction_id"])
            for candidate in row.get("candidate_transactions", [])
        }
        if not transaction_id or str(transaction_id) not in candidate_ids:
            raise click.ClickException(
                f"line {line_number}: approved transaction must be one of "
                "candidate_transactions"
            )
        approved.append((str(row["sms_id"]), str(transaction_id)))
        if limit > 0 and len(approved) >= limit:
            break
    return approved


@cli.command(name="apply")
@click.argument("review_file", type=click.Path(exists=True, path_type=Path))
@click.option("--limit", type=int, default=0, help="Apply at most N approvals (0 = all).")
def apply_review(review_file: Path, limit: int) -> None:
    """Write only explicitly approved rows to HubSpot and the local mirror."""
    setup_logging()
    approved = _approved_rows(review_file, limit)
    if not approved:
        log.warning("no approved rows found; no HubSpot changes were made")
        return

    written = errors = 0
    started = time.time()
    with HubSpotClient() as hs, connect() as conn:
        for i, (sms_id, txn_id) in enumerate(approved, 1):
            try:
                _put_association(hs, sms_id, txn_id)
                with conn.cursor() as cur:
                    cur.execute(
                        """UPDATE hubspot_communications
                           SET transaction_ids = (
                               SELECT ARRAY(
                                   SELECT DISTINCT unnest(
                                       COALESCE(transaction_ids, ARRAY[]::text[])
                                       || ARRAY[%s]::text[]
                                   )
                               )
                           )
                           WHERE hs_communication_id = %s""",
                        (txn_id, sms_id),
                    )
                written += 1
            except Exception as exc:  # noqa: BLE001 - one bad row must not stop the run
                log.error("failed approved association: %s", exc)
                errors += 1
            if i % 250 == 0:
                rate = i / (time.time() - started)
                remaining = (len(approved) - i) / rate if rate else 0
                log.info(
                    "%d/%d written (%.1f/s, ~%.0f min remaining)",
                    i, len(approved), rate, remaining / 60,
                )
    log.info("approved backfill complete: %d written, %d errors", written, errors)


if __name__ == "__main__":
    cli()
