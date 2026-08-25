"""Group individual SMS/MMS into conversation threads.

This is the single biggest cost control in the pipeline. Triaging 25,290 raw
messages costs ~$233/month; threading them into ~3,200 conversations first and
triaging those costs ~$30. It is also the more correct unit: "ok sounds good" in
isolation is meaningless, but the thread it sits in is a real conversation.

A thread breaks when the same counterparty goes quiet longer than
`sms_thread_gap_hours` (default 24h).
"""
from __future__ import annotations

import hashlib

import click

from pipeline.config import settings
from pipeline.db import connect
from pipeline.privacy.redact import redact
from pipeline.util import log, setup_logging

SELECT_MESSAGES = """
SELECT id, e164, direction, body, media_count, agent_name, sent_at
FROM messages
WHERE e164 IS NOT NULL AND sent_at IS NOT NULL
ORDER BY e164, sent_at
"""

UPSERT_THREAD = """
INSERT INTO sms_threads (id, e164, started_at, ended_at, message_count, full_text,
                         redacted_text, updated_at)
VALUES (%(id)s, %(e164)s, %(started_at)s, %(ended_at)s, %(message_count)s,
        %(full_text)s, %(redacted_text)s, now())
ON CONFLICT (id) DO UPDATE SET
    ended_at = EXCLUDED.ended_at,
    message_count = EXCLUDED.message_count,
    full_text = EXCLUDED.full_text,
    redacted_text = EXCLUDED.redacted_text,
    updated_at = now()
"""


def render_thread(messages: list[dict]) -> str:
    """Render a thread as a readable conversation. Speaker labels matter: the
    model must be able to tell the agent from the customer."""
    lines = []
    for m in messages:
        who = "AGENT" if m["direction"] == "outbound" else "CUSTOMER"
        if m["direction"] == "outbound" and m.get("agent_name"):
            who = f"AGENT ({m['agent_name']})"
        stamp = m["sent_at"].strftime("%Y-%m-%d %H:%M") if m["sent_at"] else "?"
        body = (m.get("body") or "").strip()
        if not body and m.get("media_count"):
            body = f"<{m['media_count']} media attachment(s), no text>"
        lines.append(f"[{stamp}] {who}: {body}")
    return "\n".join(lines)


def build_threads(known_names: list[str] | None = None) -> dict:
    gap = settings.sms_thread_gap_hours * 3600
    stats = {"messages": 0, "threads": 0}

    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(SELECT_MESSAGES)
            rows = cur.fetchall()

        current: list[dict] = []
        current_e164: str | None = None

        def flush() -> None:
            nonlocal current
            if not current:
                return
            start, end = current[0]["sent_at"], current[-1]["sent_at"]
            # The thread id must not contain the phone number. It is written into
            # `transaction_communications.comm_id` and rendered into the [source:]
            # tag of every prompt, so a raw number here would ship PII to the
            # model provider. `sms_threads.e164` keeps the mapping locally.
            digest = hashlib.sha256(current_e164.encode()).hexdigest()[:12]
            thread_id = f"sms-{digest}-{start:%Y%m%d-%H%M}"
            full = render_thread(current)
            with conn.cursor() as cur:
                cur.execute(
                    UPSERT_THREAD,
                    {
                        "id": thread_id,
                        "e164": current_e164,
                        "started_at": start,
                        "ended_at": end,
                        "message_count": len(current),
                        "full_text": full,
                        "redacted_text": redact(full, known_names=known_names).text,
                    },
                )
                cur.executemany(
                    "UPDATE messages SET thread_id = %s WHERE id = %s",
                    [(thread_id, m["id"]) for m in current],
                )
            stats["threads"] += 1
            current = []

        for row in rows:
            stats["messages"] += 1
            if current_e164 != row["e164"]:
                flush()
                current_e164 = row["e164"]
            elif current and (row["sent_at"] - current[-1]["sent_at"]).total_seconds() > gap:
                flush()
            current.append(row)
        flush()

    return stats


@click.command()
def main() -> None:
    setup_logging()
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT array_agg(DISTINCT n) AS names FROM (
                   SELECT unnest(ARRAY[first_name, last_name]) AS n FROM hubspot_contacts
               ) s WHERE n IS NOT NULL AND length(n) > 2"""
        )
        row = cur.fetchone()
        known = row["names"] if row and row["names"] else []

    stats = build_threads(known_names=known)
    ratio = stats["messages"] / stats["threads"] if stats["threads"] else 0
    log.info(
        "threaded %d messages into %d threads (%.1f msgs/thread)",
        stats["messages"], stats["threads"], ratio,
    )


if __name__ == "__main__":
    main()
