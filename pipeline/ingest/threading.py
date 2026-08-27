"""Group individual SMS/MMS into conversation threads.

This is the single biggest cost control in the pipeline. Triaging 25,290 raw
messages costs ~$233/month; threading them into ~3,200 conversations first and
triaging those costs ~$30. It is also the more correct unit: "ok sounds good" in
isolation is meaningless, but the thread it sits in is a real conversation.

A thread breaks when the same counterparty goes quiet longer than
`sms_thread_gap_hours` (default 24h).

Two sources feed this module:
  1. Aircall webhook → `messages` table → `build_threads()`
  2. HubSpot COMMUNICATION objects → `hubspot_communications` table → `build_hs_threads()`

Both produce rows in `sms_threads` but with different identity columns:
  - Aircall threads carry `e164` (phone) for the phone-inference resolver.
  - HubSpot threads carry `hs_transaction_id` when the CRM association exists
    (confidence 1.0), or `e164` from the associated contact's phone when it
    doesn't (falls through to phone-inference resolver).
"""
from __future__ import annotations

import hashlib
from datetime import timedelta
from itertools import groupby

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


SELECT_HS_COMMS = """
SELECT hs_communication_id, direction, message, counterparty_name, agent_name,
       transaction_ids, contact_ids, occurred_at
FROM hubspot_communications
WHERE channel_type = 'SMS'
  AND message IS NOT NULL AND message != ''
  AND occurred_at IS NOT NULL
ORDER BY occurred_at
"""

UPSERT_HS_THREAD = """
INSERT INTO sms_threads (id, e164, started_at, ended_at, message_count, full_text,
                         redacted_text, updated_at, source, hs_transaction_id,
                         hs_txn_match_method)
VALUES (%(id)s, %(e164)s, %(started_at)s, %(ended_at)s, %(message_count)s,
        %(full_text)s, %(redacted_text)s, now(), 'hubspot', %(hs_transaction_id)s,
        %(hs_txn_match_method)s)
ON CONFLICT (id) DO UPDATE SET
    ended_at = EXCLUDED.ended_at,
    message_count = EXCLUDED.message_count,
    full_text = EXCLUDED.full_text,
    redacted_text = EXCLUDED.redacted_text,
    hs_transaction_id = EXCLUDED.hs_transaction_id,
    hs_txn_match_method = EXCLUDED.hs_txn_match_method,
    updated_at = now()
"""


def _render_hs_thread(messages: list[dict]) -> str:
    lines = []
    for m in messages:
        who = "AGENT" if m["direction"] == "outbound" else "CUSTOMER"
        if m["direction"] == "outbound" and m.get("agent_name"):
            who = f"AGENT ({m['agent_name']})"
        stamp = m["occurred_at"].strftime("%Y-%m-%d %H:%M") if m["occurred_at"] else "?"
        body = (m.get("message") or "").strip()
        lines.append(f"[{stamp}] {who}: {body}")
    return "\n".join(lines)


def _hs_thread_id(key: str, start) -> str:
    digest = hashlib.sha256(key.encode()).hexdigest()[:12]
    return f"hs-{digest}-{start:%Y%m%d-%H%M}"


def _load_contact_transactions() -> dict[str, list[dict]]:
    """contact_id -> transactions associated with that contact.

    Contacts are associated to transactions as buyer or seller. Almost all
    contacts with logged SMS have at least one transaction, so this lookup
    lets us set hs_transaction_id on contact-grouped threads without falling
    through to the phone-inference resolver.
    """
    from pipeline.db import fetch_all
    direct_rows = fetch_all(
        """SELECT unnest(contact_ids) AS contact_id,
                  id AS txn_id, created_at, buyer_first_paid_date
           FROM hubspot_transactions
           WHERE contact_ids IS NOT NULL AND array_length(contact_ids, 1) > 0"""
    )
    direct: dict[str, list[dict]] = {}
    for r in direct_rows:
        direct.setdefault(str(r["contact_id"]), []).append({
            "txn_id": r["txn_id"],
            "created_at": r["created_at"],
            "completed_at": r["buyer_first_paid_date"],
            "party": "unknown",
            "match_basis": "contact_association",
        })

    # The custom transaction record carries authoritative buyer and seller
    # phones. When a contact phone matches one of those fields, prefer that
    # narrower candidate set over broad/unlabeled CRM contact associations.
    phone_rows = fetch_all(
        """SELECT c.id AS contact_id, ht.id AS txn_id, ht.created_at,
                  ht.buyer_first_paid_date,
                  CASE
                    WHEN c.phones && COALESCE(ht.buyer_phones, ARRAY[]::text[])
                     AND c.phones && COALESCE(ht.seller_phones, ARRAY[]::text[])
                      THEN 'both'
                    WHEN c.phones && COALESCE(ht.buyer_phones, ARRAY[]::text[])
                      THEN 'buyer'
                    ELSE 'seller'
                  END AS party
           FROM hubspot_contacts c
           JOIN hubspot_transactions ht
             ON c.phones && COALESCE(ht.buyer_phones, ARRAY[]::text[])
             OR c.phones && COALESCE(ht.seller_phones, ARRAY[]::text[])
           WHERE c.phones IS NOT NULL AND array_length(c.phones, 1) > 0"""
    )
    by_phone: dict[str, list[dict]] = {}
    for r in phone_rows:
        by_phone.setdefault(str(r["contact_id"]), []).append({
            "txn_id": r["txn_id"],
            "created_at": r["created_at"],
            "completed_at": r["buyer_first_paid_date"],
            "party": r["party"],
            "match_basis": "party_phone",
        })

    return {
        contact_id: by_phone.get(contact_id) or candidates
        for contact_id, candidates in (direct | by_phone).items()
    }


def _load_transactions_by_id() -> dict[str, dict]:
    from pipeline.db import fetch_all

    rows = fetch_all(
        "SELECT id, created_at, buyer_first_paid_date FROM hubspot_transactions"
    )
    return {
        str(r["id"]): {
            "txn_id": str(r["id"]),
            "created_at": r["created_at"],
            "completed_at": r["buyer_first_paid_date"],
        }
        for r in rows
    }


def _pick_explicit_transaction(
    transaction_ids: list[str],
    occurred_at,
    transactions_by_id: dict[str, dict],
) -> tuple[str, str] | None:
    """Resolve a HubSpot record associated to more than one transaction.

    Association array order is not meaningful. Select only when exactly one of
    the explicitly associated transactions contains the message timestamp;
    otherwise fail closed so one SMS cannot inflate several transactions.
    """
    ids = list(dict.fromkeys(str(txn_id) for txn_id in transaction_ids))
    if len(ids) == 1:
        return ids[0], "crm_association"
    if occurred_at is None or any(txn_id not in transactions_by_id for txn_id in ids):
        return None

    pre = timedelta(days=7)
    post = timedelta(days=30)
    within = []
    for txn_id in ids:
        transaction = transactions_by_id[txn_id]
        start = transaction["created_at"]
        end = transaction["completed_at"]
        if start and occurred_at < start - pre:
            continue
        if end and occurred_at > end + post:
            continue
        within.append(txn_id)
    if len(within) == 1:
        return within[0], "crm_association_window"
    return None


def _pick_transaction(candidates: list[dict], occurred_at) -> tuple[str, str] | None:
    """Pick the most likely transaction for a message timestamp.

    Returns (transaction_id, match_method), or None when nothing plausible
    matches. The method records how much of the result was asserted versus
    inferred, so downstream rate calculations can be filtered by match
    quality instead of treating every result as ground truth:

        contact_sole     the contact has exactly one transaction; only the
                         contact association is doing any work, and that is
                         real, so this is near-certain
        contact_window   several transactions, but the timestamp lands in
                         exactly one window
        contact_recent   several windows contain the timestamp; took the most
                         recently created, which is a genuine guess
        contact_nearest  no window contains it; nearest within 180 days. The
                         weakest rule here, and the one most likely to attach
                         a message to the wrong transaction.
    """
    if not candidates or occurred_at is None:
        return None
    if len(candidates) == 1:
        return candidates[0]["txn_id"], "contact_sole"

    PRE = timedelta(days=7)
    POST = timedelta(days=30)
    within = []
    for c in candidates:
        start = (c["created_at"] - PRE) if c["created_at"] else None
        end = (c["completed_at"] + POST) if c["completed_at"] else None
        if start and occurred_at < start:
            continue
        if end and occurred_at > end:
            continue
        within.append(c)
    if len(within) == 1:
        return within[0]["txn_id"], "contact_window"
    if len(within) > 1:
        best = max(within, key=lambda c: c["created_at"] or occurred_at)
        return best["txn_id"], "contact_recent"
    nearest = min(candidates, key=lambda c: abs((occurred_at - (c["created_at"] or occurred_at)).total_seconds()))
    if abs((occurred_at - (nearest["created_at"] or occurred_at)).total_seconds()) < 180 * 86400:
        return nearest["txn_id"], "contact_nearest"
    return None


def _load_contact_phones() -> dict[str, str]:
    """contact_id -> first E.164 phone, for resolver fallback."""
    from pipeline.db import fetch_all
    rows = fetch_all(
        "SELECT id, phones[1] AS phone FROM hubspot_contacts "
        "WHERE phones IS NOT NULL AND array_length(phones, 1) > 0"
    )
    return {str(r["id"]): r["phone"] for r in rows}


def build_hs_threads(known_names: list[str] | None = None) -> dict:
    """Thread HubSpot COMMUNICATION SMS into sms_threads.

    Grouping priority:
      1. transaction_ids — one thread per unambiguous transaction per 24hr gap
      2. contact_ids[0] — look up contact's transactions, group by the best
         match, fall back to e164 from contact phones if no transaction found
      3. counterparty_name — fallback grouping for records with no associations
    """
    gap = settings.sms_thread_gap_hours * 3600
    stats = {
        "messages": 0, "threads": 0, "by_txn": 0, "by_contact": 0,
        "by_name": 0, "ambiguous_multi": 0,
    }
    contact_txns = _load_contact_transactions()
    contact_phones = _load_contact_phones()
    transactions_by_id = _load_transactions_by_id()

    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(SELECT_HS_COMMS)
            rows = cur.fetchall()

        stats["messages"] = len(rows)

        with_txn = []
        ambiguous_multi = []
        with_contact = []
        by_name = []
        for r in rows:
            txn_ids = r["transaction_ids"] or []
            contact_ids = r["contact_ids"] or []
            if txn_ids:
                picked = _pick_explicit_transaction(
                    txn_ids,
                    r["occurred_at"],
                    transactions_by_id,
                )
                if picked:
                    r["thread_txn_id"], r["thread_match_method"] = picked
                    with_txn.append(r)
                else:
                    ambiguous_multi.append(r)
            elif contact_ids:
                with_contact.append(r)
            else:
                by_name.append(r)

        def flush_group(messages: list[dict], key: str, txn_id: str | None,
                        e164: str | None, match_method: str | None = None) -> None:
            if not messages:
                return
            start, end = messages[0]["occurred_at"], messages[-1]["occurred_at"]
            thread_id = _hs_thread_id(key, start)
            full = _render_hs_thread(messages)
            with conn.cursor() as cur:
                cur.execute(UPSERT_HS_THREAD, {
                    "id": thread_id,
                    "e164": e164,
                    "started_at": start,
                    "ended_at": end,
                    "message_count": len(messages),
                    "full_text": full,
                    "redacted_text": redact(full, known_names=known_names).text,
                    "hs_transaction_id": txn_id,
                    "hs_txn_match_method": match_method if txn_id else None,
                })
            stats["threads"] += 1

        def gap_split(sorted_msgs: list[dict]) -> list[list[dict]]:
            groups: list[list[dict]] = []
            current: list[dict] = []
            for m in sorted_msgs:
                if current and (m["occurred_at"] - current[-1]["occurred_at"]).total_seconds() > gap:
                    groups.append(current)
                    current = []
                current.append(m)
            if current:
                groups.append(current)
            return groups

        # Path 1: group by transaction_id with 24hr gap
        with_txn.sort(key=lambda r: (r["thread_txn_id"], r["occurred_at"]))
        for txn_id, grp in groupby(with_txn, key=lambda r: r["thread_txn_id"]):
            for chunk in gap_split(list(grp)):
                method = (
                    "crm_association"
                    if all(m["thread_match_method"] == "crm_association" for m in chunk)
                    else "crm_association_window"
                )
                flush_group(chunk, f"txn:{txn_id}", txn_id, None, method)
                stats["by_txn"] += 1

        # Multiple explicit associations are rare but cannot be resolved by
        # trusting array order. Keep the redacted thread for review, but leave
        # it unlinked when no single transaction window wins.
        for r in ambiguous_multi:
            flush_group([r], f"ambiguous:{r['hs_communication_id']}", None, None)
            stats["ambiguous_multi"] += 1

        # Path 2: group by contact_id with 24hr gap, then resolve transaction
        # through the contact's CRM associations. Almost all contacts with
        # logged SMS have a transaction (buyer or seller role).
        with_contact.sort(key=lambda r: (r["contact_ids"][0], r["occurred_at"]))
        for contact_id, grp in groupby(with_contact, key=lambda r: r["contact_ids"][0]):
            cid = str(contact_id)
            txn_candidates = contact_txns.get(cid, [])
            phone = contact_phones.get(cid)
            for chunk in gap_split(list(grp)):
                mid_ts = chunk[len(chunk) // 2]["occurred_at"]
                picked = _pick_transaction(txn_candidates, mid_ts)
                if picked:
                    txn_id, method = picked
                    flush_group(chunk, f"txn:{txn_id}", txn_id, None, method)
                    stats["by_txn"] += 1
                else:
                    flush_group(chunk, f"contact:{contact_id}", None, phone)
                    stats["by_contact"] += 1

        # Path 3: group by counterparty_name with 24hr gap
        named = [r for r in by_name if r.get("counterparty_name")]
        unnamed = [r for r in by_name if not r.get("counterparty_name")]
        named.sort(key=lambda r: (r["counterparty_name"], r["occurred_at"]))
        for name, grp in groupby(named, key=lambda r: r["counterparty_name"]):
            for chunk in gap_split(list(grp)):
                flush_group(chunk, f"name:{name}", None, None)
                stats["by_name"] += 1

        # Unnamed with no associations get one thread per message
        for r in unnamed:
            flush_group([r], f"orphan:{r['hs_communication_id']}", None, None)
            stats["by_name"] += 1

    return stats


@click.command()
@click.option("--aircall-only", is_flag=True, help="Only thread Aircall messages, skip HubSpot.")
@click.option("--hubspot-only", is_flag=True, help="Only thread HubSpot SMS, skip Aircall.")
def main(aircall_only: bool, hubspot_only: bool) -> None:
    setup_logging()
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT array_agg(DISTINCT n) AS names FROM (
                   SELECT unnest(ARRAY[first_name, last_name]) AS n FROM hubspot_contacts
               ) s WHERE n IS NOT NULL AND length(n) > 2"""
        )
        row = cur.fetchone()
        known = row["names"] if row and row["names"] else []

    if not hubspot_only:
        stats = build_threads(known_names=known)
        ratio = stats["messages"] / stats["threads"] if stats["threads"] else 0
        log.info(
            "aircall: threaded %d messages into %d threads (%.1f msgs/thread)",
            stats["messages"], stats["threads"], ratio,
        )

    if not aircall_only:
        hs = build_hs_threads(known_names=known)
        log.info(
            "hubspot: threaded %d SMS into %d threads "
            "(%d by transaction, %d by contact, %d by name, %d ambiguous multi-transaction)",
            hs["messages"], hs["threads"], hs["by_txn"], hs["by_contact"], hs["by_name"],
            hs["ambiguous_multi"],
        )


if __name__ == "__main__":
    main()
