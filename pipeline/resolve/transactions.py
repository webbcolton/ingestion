"""Consolidate communications into transactions.

Calls and texts arrive keyed by phone number. Product insight needs them keyed by
*transaction* — one transaction routinely spans several calls and dozens of texts
across two parties (buyer and seller), and analyzing each contact separately is
what makes conversation analytics useless for product work.

Resolution order, most to least trustworthy:
  0. `crm_association` — HubSpot already associates this communication with a
     Caramel transaction record. Nothing to infer: the CRM states the answer.
     This is the primary path for SMS, since logged-SMS records carry a direct
     transaction association. Confidence 1.0.
  1. `hubspot_call_link` — the Aircall<->HubSpot integration logged this exact
     call against a transaction, and embedded the Aircall call id in the
     engagement body. Also an identity mapping. Confidence 1.0.
  2. `txn_contact_phone` — the phone belongs to a contact associated with a
     transaction whose open window contains the communication. Confidence 0.95.
  3. `time_window` — phone matches a transaction contact but the timestamp falls
     outside the transaction window; nearest wins, with confidence decaying by
     distance.
  4. `pseudo` — no transaction matched. We synthesize one from
     (phone, 30-day window) so the conversation is still analyzable rather than
     dropped, flagged clearly so it never masquerades as CRM truth.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import click

from pipeline.db import connect, fetch_all
from pipeline.util import log, setup_logging

PSEUDO_WINDOW_DAYS = 30
POST_CLOSE_GRACE = timedelta(days=30)
PRE_CREATE_GRACE = timedelta(days=7)
ASSOCIATION_CONFIDENCE = {
    "crm_association": 1.0,
    "crm_association_window": 0.95,
    "contact_sole": 0.95,
    "contact_window": 0.85,
    "contact_recent": 0.6,
    "contact_nearest": 0.4,
    "legacy_association": 0.5,
}


@dataclass
class Candidate:
    txn_id: str
    started_at: object
    completed_at: object
    role: str
    status: str | None
    is_pre_transaction: bool | None
    amount: object


def association_confidence(method: str | None) -> tuple[str, float]:
    method = method if method in ASSOCIATION_CONFIDENCE else "legacy_association"
    return method, ASSOCIATION_CONFIDENCE[method]


def load_comm_associations() -> dict[tuple[str, str], tuple[str, str, float]]:
    """(comm_type, comm_id) -> transaction id, method, and confidence.

    Only ``crm_association`` is HubSpot-asserted truth. Contact-based methods
    are useful inference, but must remain distinguishable in issue incidence
    and GMV reporting.
    """
    rows = fetch_all(
        """SELECT id AS comm_id, hs_transaction_id, hs_txn_match_method
           FROM sms_threads WHERE hs_transaction_id IS NOT NULL"""
    )
    associations = {}
    for r in rows:
        method, confidence = association_confidence(r["hs_txn_match_method"])
        associations[("sms_thread", r["comm_id"])] = (
            f"txn:{r['hs_transaction_id']}",
            method,
            confidence,
        )
    return associations


def load_transaction_facts() -> dict[str, Candidate]:
    """Caramel transaction records, keyed by the `txn:<id>` form used downstream."""
    rows = fetch_all(
        """SELECT id, transaction_status, created_at, buyer_first_paid_date,
                  COALESCE(vehicle_price, buyer_payment_amount) AS vehicle_value
           FROM hubspot_transactions"""
    )
    facts = {}
    for r in rows:
        status = r["transaction_status"]
        facts[f"txn:{r['id']}"] = Candidate(
            txn_id=r["id"],
            started_at=r["created_at"],
            completed_at=r["buyer_first_paid_date"],
            role="unknown",
            status=status,
            is_pre_transaction=(status or "").strip().lower() == "pre-transaction"
            if status else None,
            amount=r["vehicle_value"],
        )
    return facts


def load_call_links() -> dict[str, tuple[str, str]]:
    """aircall_call_id -> (txn_id, role). The exact mapping, where it exists.

    Phase 0 found 133,796 HubSpot call engagements carrying the Aircall call id,
    so for calls this replaces the phone/time-window heuristic entirely and
    removes the repeat-customer ambiguity it cannot resolve.
    """
    rows = fetch_all(
        """
        SELECT hc.aircall_call_id, hc.transaction_ids[1] AS txn_id
        FROM hubspot_calls hc
        WHERE hc.aircall_call_id IS NOT NULL
          AND array_length(hc.transaction_ids, 1) > 0
        """
    )
    return {str(r["aircall_call_id"]): (r["txn_id"], "unknown") for r in rows}


def load_phone_index() -> dict[str, list[Candidate]]:
    """phone -> candidate transactions, via HubSpot contact associations.

    Joins contacts to transactions through hubspot_transactions.contact_ids,
    which stores the direct CRM association.
    """
    rows = fetch_all(
        """
        SELECT c.phones, ht.id AS txn_id, ht.created_at, ht.buyer_first_paid_date,
               ht.transaction_status,
               COALESCE(ht.vehicle_price, ht.buyer_payment_amount) AS vehicle_value
        FROM hubspot_contacts c
        JOIN hubspot_transactions ht ON c.id = ANY(ht.contact_ids)
        WHERE c.phones IS NOT NULL AND array_length(c.phones, 1) > 0
        """
    )
    index: dict[str, list[Candidate]] = {}
    for r in rows:
        status = r["transaction_status"]
        cand = Candidate(
            txn_id=r["txn_id"],
            started_at=r["created_at"],
            completed_at=r["buyer_first_paid_date"],
            role="unknown",
            status=status,
            is_pre_transaction=(status or "").strip().lower() == "pre-transaction"
            if status else None,
            amount=r["vehicle_value"],
        )
        for phone in r["phones"] or []:
            index.setdefault(phone, []).append(cand)
    return index


def choose(candidates: list[Candidate], occurred_at) -> tuple[Candidate | None, str, float]:
    """Pick the transaction this communication most likely belongs to.

    The hard case is a repeat customer whose phone maps to several transactions.
    We prefer the transaction whose window actually contains the timestamp;
    failing that, the nearest one, with confidence falling off as the gap grows.
    """
    if not candidates or occurred_at is None:
        return None, "pseudo", 0.0

    containing = []
    for c in candidates:
        start = (c.started_at - PRE_CREATE_GRACE) if c.started_at else None
        end = (c.completed_at + POST_CLOSE_GRACE) if c.completed_at else None
        if start and occurred_at < start:
            continue
        if end and occurred_at > end:
            continue
        containing.append(c)

    if len(containing) == 1:
        return containing[0], "txn_contact_phone", 0.95
    if len(containing) > 1:
        best = max(containing, key=lambda c: c.started_at or occurred_at)
        return best, "txn_contact_phone", 0.6

    def distance(c: Candidate) -> float:
        ref = c.started_at or c.completed_at
        return abs((occurred_at - ref).total_seconds()) if ref else float("inf")

    nearest = min(candidates, key=distance)
    days = distance(nearest) / 86400
    if days > 180:
        return None, "pseudo", 0.0
    confidence = max(0.25, 0.75 - (days / 180) * 0.5)
    return nearest, "time_window", round(confidence, 2)


UPSERT_TXN = """
INSERT INTO transactions (id, source, hs_transaction_id, status, is_pre_transaction, amount,
                          started_at, completed_at, phones, updated_at)
VALUES (%(id)s, %(source)s, %(hs_transaction_id)s, %(status)s, %(is_pre_transaction)s, %(amount)s,
        %(started_at)s, %(completed_at)s, %(phones)s, now())
ON CONFLICT (id) DO UPDATE SET
    status = EXCLUDED.status,
    is_pre_transaction = EXCLUDED.is_pre_transaction,
    amount = EXCLUDED.amount,
    completed_at = EXCLUDED.completed_at,
    phones = (SELECT ARRAY(SELECT DISTINCT unnest(transactions.phones || EXCLUDED.phones))),
    updated_at = now()
"""

LINK = """
INSERT INTO transaction_communications (transaction_id, comm_type, comm_id, party,
                                        match_method, confidence, occurred_at)
VALUES (%(transaction_id)s, %(comm_type)s, %(comm_id)s, %(party)s, %(match_method)s,
        %(confidence)s, %(occurred_at)s)
ON CONFLICT (comm_type, comm_id) DO UPDATE SET
    transaction_id = EXCLUDED.transaction_id, party = EXCLUDED.party,
    match_method = EXCLUDED.match_method, confidence = EXCLUDED.confidence
"""


def resolve_all() -> dict:
    index = load_phone_index()
    call_links = load_call_links()
    comm_assoc = load_comm_associations()
    txn_facts = load_transaction_facts()
    stats = {
        "matched": 0, "crm_association": 0, "inferred_association": 0,
        "exact_call_link": 0, "pseudo": 0, "low_confidence": 0,
        "missing_association": 0, "unresolved": 0,
    }

    comms = fetch_all(
        """
        SELECT 'call' AS comm_type, id::text AS comm_id, e164, started_at AS occurred_at
        FROM calls WHERE e164 IS NOT NULL
        UNION ALL
        SELECT 'sms_thread', id, e164, started_at FROM sms_threads
        WHERE e164 IS NOT NULL OR hs_transaction_id IS NOT NULL
        ORDER BY occurred_at
        """
    )

    with connect() as conn:
        for comm in comms:
            association = comm_assoc.get((comm["comm_type"], comm["comm_id"]))
            if association:
                assoc_txn, method, confidence = association
                if assoc_txn not in txn_facts:
                    # A stated or inferred transaction id must never silently
                    # fall through and be reassigned by phone. Sync the missing
                    # transaction, then resolve again.
                    stats["missing_association"] += 1
                    stats["unresolved"] += 1
                    continue
                with conn.cursor() as cur:
                    cur.execute(
                        LINK,
                        {
                            "transaction_id": assoc_txn,
                            "comm_type": comm["comm_type"], "comm_id": comm["comm_id"],
                            "party": "unknown", "match_method": method,
                            "confidence": confidence, "occurred_at": comm["occurred_at"],
                        },
                    )
                stats["matched"] += 1
                if method == "crm_association":
                    stats["crm_association"] += 1
                else:
                    stats["inferred_association"] += 1
                if confidence < 0.7:
                    stats["low_confidence"] += 1
                continue

            link = call_links.get(comm["comm_id"]) if comm["comm_type"] == "call" else None
            if link:
                txn_id_str, role = link
                full_txn_id = f"txn:{txn_id_str}"
                if full_txn_id in txn_facts:
                    cand = txn_facts[full_txn_id]
                    cand.role = role
                    method, confidence = "hubspot_call_link", 1.0
                    stats["exact_call_link"] += 1
                else:
                    cand, method, confidence = choose(
                        index.get(comm["e164"], []), comm["occurred_at"]
                    )
            else:
                cand, method, confidence = choose(
                    index.get(comm["e164"], []) if comm["e164"] else [],
                    comm["occurred_at"],
                )

            if cand is None:
                if comm["occurred_at"] is None or not comm["e164"]:
                    stats["unresolved"] += 1
                    continue
                bucket = comm["occurred_at"].strftime("%Y%m")
                txn_id = f"pseudo:{comm['e164']}:{bucket}"
                row = {
                    "id": txn_id, "source": "pseudo", "hs_transaction_id": None,
                    "status": None, "is_pre_transaction": None, "amount": None,
                    "started_at": comm["occurred_at"], "completed_at": None,
                    "phones": [comm["e164"]],
                }
                party, method, confidence = "unknown", "pseudo", 0.3
                stats["pseudo"] += 1
            else:
                txn_id = f"txn:{cand.txn_id}"
                row = {
                    "id": txn_id, "source": "hubspot_transaction",
                    "hs_transaction_id": cand.txn_id,
                    "status": cand.status, "is_pre_transaction": cand.is_pre_transaction,
                    "amount": cand.amount, "started_at": cand.started_at,
                    "completed_at": cand.completed_at, "phones": [comm["e164"]] if comm["e164"] else [],
                }
                party = cand.role
                stats["matched"] += 1
                if confidence < 0.7:
                    stats["low_confidence"] += 1

            with conn.cursor() as cur:
                cur.execute(UPSERT_TXN, row)
                cur.execute(
                    LINK,
                    {
                        "transaction_id": txn_id, "comm_type": comm["comm_type"],
                        "comm_id": comm["comm_id"], "party": party,
                        "match_method": method, "confidence": confidence,
                        "occurred_at": comm["occurred_at"],
                    },
                )
    return stats


@click.command()
def main() -> None:
    setup_logging()
    stats = resolve_all()
    total = stats["matched"] + stats["pseudo"]
    rate = (stats["matched"] / total * 100) if total else 0
    exact = stats["crm_association"] + stats["exact_call_link"]
    phone_inferred = stats["matched"] - exact - stats["inferred_association"]
    log.info(
        "resolved %d communications: %d matched (%.1f%%) — %d by CRM association, "
        "%d by Aircall call link, %d by contact association inference, "
        "%d by phone inference; %d pseudo, %d low-confidence needing review, "
        "%d missing linked transactions, %d unresolved",
        total, stats["matched"], rate, stats["crm_association"],
        stats["exact_call_link"], stats["inferred_association"], phone_inferred,
        stats["pseudo"], stats["low_confidence"], stats["missing_association"],
        stats["unresolved"],
    )
    if total:
        log.info(
            "  %.1f%% resolved by stated association rather than inference",
            exact / total * 100,
        )


if __name__ == "__main__":
    main()
