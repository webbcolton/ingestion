"""Assemble a transaction bundle: every communication for one transaction.

This is the unit the deep pass analyzes. A single call is a fragment — "did the
title come through yet?" means nothing alone, but read after three earlier calls
and a week of texts it is a clear picture of a stalled title with a customer
chasing it. Bundling is what makes the analysis about a transaction rather than
a phone call.

Only redacted text is bundled. Raw transcripts never reach a model provider.
"""
from __future__ import annotations

from pipeline.db import fetch_all, fetch_one

BUNDLE_SQL = """
SELECT tc.comm_type, tc.comm_id, tc.party, tc.occurred_at, tc.confidence,
       COALESCE(t.redacted_text, s.redacted_text) AS text,
       c.direction, c.duration, c.agent_name, c.is_voicemail, s.message_count
FROM transaction_communications tc
LEFT JOIN calls       c ON tc.comm_type = 'call'       AND c.id::text = tc.comm_id
LEFT JOIN transcripts t ON tc.comm_type = 'call'       AND t.call_id::text = tc.comm_id
LEFT JOIN sms_threads s ON tc.comm_type = 'sms_thread' AND s.id = tc.comm_id
WHERE tc.transaction_id = %s
ORDER BY tc.occurred_at
"""

CRM_SQL = """
SELECT t.id, t.source, t.status, t.is_pre_transaction, t.amount,
       t.started_at, t.completed_at, t.duration_hours,
       ht.transaction_status, ht.buyer_payment_processor, ht.buyer_payment_status
FROM transactions t
LEFT JOIN hubspot_transactions ht ON ht.id = t.hs_transaction_id
WHERE t.id = %s
"""


def build_bundle(transaction_id: str, include_non_substantive: bool = True) -> dict | None:
    """Render one transaction into a single prompt-ready block.

    Each communication is tagged with a `[source: ...]` id so the model can cite
    which one a verbatim came from, and so a quote can be traced back later.
    """
    comms = fetch_all(BUNDLE_SQL, (transaction_id,))
    comms = [c for c in comms if (c.get("text") or "").strip()]
    if not comms:
        return None

    if not include_non_substantive:
        keep = _substantive_ids(transaction_id)
        filtered = [c for c in comms if (c["comm_type"], c["comm_id"]) in keep]
        comms = filtered or comms  # never bundle nothing

    crm = fetch_one(CRM_SQL, (transaction_id,)) or {}
    if crm.get("duration_hours") is not None:
        crm["duration_days"] = round(float(crm["duration_hours"]) / 24, 1)

    blocks = []
    for c in comms:
        source_id = f"{c['comm_type']}:{c['comm_id']}"
        when = c["occurred_at"].strftime("%Y-%m-%d %H:%M") if c["occurred_at"] else "unknown"
        if c["comm_type"] == "call":
            kind = "VOICEMAIL" if c["is_voicemail"] else f"CALL ({c['direction'] or '?'})"
            detail = f"{c['duration'] or 0}s"
        else:
            kind = "SMS THREAD"
            detail = f"{c['message_count'] or 0} messages"
        party = f", party: {c['party']}" if c["party"] and c["party"] != "unknown" else ""
        blocks.append(
            f"[source: {source_id}] {kind} — {when} ({detail}{party})\n{c['text'].strip()}"
        )

    occurred = [c["occurred_at"] for c in comms if c["occurred_at"]]
    return {
        "transaction_id": transaction_id,
        "crm": {k: v for k, v in crm.items() if v is not None},
        "text": "\n\n".join(blocks),
        "comm_count": len(comms),
        "sources": [f"{c['comm_type']}:{c['comm_id']}" for c in comms],
        # The date a date-filter should match is when the customer actually
        # raised the issue, not when the transaction was created.
        "first_comm_at": min(occurred) if occurred else None,
        "last_comm_at": max(occurred) if occurred else None,
    }


def _substantive_ids(transaction_id: str) -> set[tuple[str, str]]:
    rows = fetch_all(
        """SELECT tr.comm_type, tr.comm_id FROM triage tr
           JOIN transaction_communications tc
             ON tc.comm_type = tr.comm_type AND tc.comm_id = tr.comm_id
           WHERE tc.transaction_id = %s AND tr.is_substantive""",
        (transaction_id,),
    )
    return {(r["comm_type"], r["comm_id"]) for r in rows}


def transactions_with_substantive_signal() -> list[str]:
    """Transactions worth the expensive deep pass: at least one substantive unit."""
    rows = fetch_all(
        """SELECT DISTINCT tc.transaction_id
           FROM transaction_communications tc
           JOIN triage tr ON tr.comm_type = tc.comm_type AND tr.comm_id = tc.comm_id
           WHERE tr.is_substantive
           ORDER BY tc.transaction_id"""
    )
    return [r["transaction_id"] for r in rows]


def untriaged_units(limit: int = 5000) -> list[dict]:
    """Calls and SMS threads that have not been through pass 1."""
    return fetch_all(
        """
        SELECT 'call' AS comm_type, c.id::text AS comm_id, t.redacted_text AS text,
               c.started_at AS occurred_at, c.direction, c.duration, c.is_voicemail,
               NULL::integer AS message_count
        FROM calls c
        JOIN transcripts t ON t.call_id = c.id
        LEFT JOIN triage tr ON tr.comm_type = 'call' AND tr.comm_id = c.id::text
        WHERE tr.comm_id IS NULL AND t.redacted_text IS NOT NULL
        UNION ALL
        SELECT 'sms_thread', s.id, s.redacted_text, s.started_at, NULL, NULL, false,
               s.message_count
        FROM sms_threads s
        LEFT JOIN triage tr ON tr.comm_type = 'sms_thread' AND tr.comm_id = s.id
        WHERE tr.comm_id IS NULL AND s.redacted_text IS NOT NULL
        ORDER BY occurred_at DESC
        LIMIT %s
        """,
        (limit,),
    )
