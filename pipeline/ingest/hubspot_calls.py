"""Ingest HubSpot call engagements to get a DETERMINISTIC transaction join.

Phase 0 discovery found that the Aircall<->HubSpot integration writes 133,796
call engagements whose `hs_call_body` embeds the Aircall call id:

    <div id="aircall-call-id"><span><strong>Call ID:</strong> 4082235053</span></div>

That is far better than the phone + time-window heuristic in `resolve/`. It gives
an exact mapping from an Aircall call to the CRM record it was logged against,
which removes the ambiguity of a repeat customer whose number matches several
transactions.

What these engagements do NOT contain (also confirmed in Phase 0): recording
URLs, transcripts, or message bodies. The body is a metadata stub. Audio still
comes from the Aircall API and transcription is still ours to run.
"""
from __future__ import annotations

import json
import re

import click

from pipeline.db import connect
from pipeline.ingest.hubspot import HubSpotClient
from pipeline.util import blank_to_none, log, setup_logging, to_e164

CALL_ID_PATTERNS = [
    re.compile(r'id="aircall-call-id".*?Call ID:</strong>\s*(\d+)', re.DOTALL),
    re.compile(r"Call ID:\s*</strong>\s*(\d+)"),
    re.compile(r"Call ID:\s*(\d+)"),
]
MISSED_REASON = re.compile(r'id="aircall-missed-call-reason".*?</strong>\s*([^<]+)', re.DOTALL)
CALLBACK_NUMBER = re.compile(r"Call back .*?(\+\d{7,15})")

CALL_PROPERTIES = [
    "hs_call_title", "hs_call_body", "hs_call_duration", "hs_call_direction",
    "hs_call_source", "hs_call_status", "hs_call_disposition", "hs_call_from_number",
    "hs_call_to_number", "hs_call_recording_url", "hs_call_has_transcript",
    "hs_timestamp", "hs_createdate",
]

TRANSACTION_OBJECT = "p8307521_transactions"


def parse_aircall_id(body: str | None) -> int | None:
    if not body:
        return None
    for pattern in CALL_ID_PATTERNS:
        m = pattern.search(body)
        if m:
            return int(m.group(1))
    return None


def parse_body(body: str | None) -> dict:
    if not body:
        return {}
    out: dict = {}
    m = MISSED_REASON.search(body)
    if m:
        out["missed_call_reason"] = m.group(1).strip()
    m = CALLBACK_NUMBER.search(body)
    if m:
        out["callback_e164"] = to_e164(m.group(1))
    return out


@click.command()
@click.option("--limit", default=0, help="Stop after N engagements (0 = all).")
def main(limit: int) -> None:
    setup_logging()
    seen = linked = no_id = 0

    with HubSpotClient() as hs, connect() as conn:
        for obj in hs.iter_objects(
            "calls", CALL_PROPERTIES,
            [TRANSACTION_OBJECT, "contacts"],
        ):
            seen += 1
            props = obj.get("properties", {})
            aircall_id = parse_aircall_id(props.get("hs_call_body"))
            if aircall_id is None:
                no_id += 1
                continue

            assoc = obj.get("associations") or {}
            transaction_ids = [
                t["id"] for t in
                (assoc.get(TRANSACTION_OBJECT) or {}).get("results", [])
            ]
            contact_ids = [c["id"] for c in (assoc.get("contacts") or {}).get("results", [])]
            extra = parse_body(props.get("hs_call_body"))

            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO hubspot_calls (hs_call_id, aircall_call_id,
                           transaction_ids, contact_ids, disposition, recording_url,
                           has_transcript, occurred_at, properties)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                       ON CONFLICT (hs_call_id) DO UPDATE SET
                           aircall_call_id = EXCLUDED.aircall_call_id,
                           transaction_ids = EXCLUDED.transaction_ids,
                           contact_ids = EXCLUDED.contact_ids,
                           disposition = EXCLUDED.disposition,
                           recording_url = EXCLUDED.recording_url,
                           has_transcript = EXCLUDED.has_transcript,
                           properties = EXCLUDED.properties,
                           synced_at = now()""",
                    (
                        obj["id"], aircall_id, transaction_ids, contact_ids,
                        props.get("hs_call_disposition"),
                        props.get("hs_call_recording_url"),
                        props.get("hs_call_has_transcript") == "true",
                        blank_to_none(props.get("hs_timestamp"))
                        or blank_to_none(props.get("hs_createdate")),
                        json.dumps({**props, **extra}),
                    ),
                )
            if transaction_ids:
                linked += 1

            if limit and seen >= limit:
                break

    log.info(
        "synced %d HubSpot call engagements: %d carry a transaction association, "
        "%d had no parseable Aircall id",
        seen, linked, no_id,
    )
    if seen and no_id / seen > 0.2:
        log.warning(
            "%.0f%% of engagements had no Aircall call id — check whether the "
            "integration changed its body format", no_id / seen * 100,
        )


if __name__ == "__main__":
    main()
