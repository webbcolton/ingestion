"""Sync the Caramel transaction record — the real unit of analysis.

`DEAL` was the wrong join target. `p8307521_transactions` is the transaction:
"the transaction record for individual Caramel/Secure Purchase transactions."

Property names here are confirmed against the live portal, not guessed:

  transaction_status            Pre-Transaction | Active | Inactive | Completed
  buyer_first_paid_date         completion / GMV recognition — the completion flag
  transaction_created_timestamp when Caramel created it — the true start
  buyer_payment_processor       wire | clerq | cashiers_check | zelle

Duration is buyer_first_paid_date minus transaction_created_timestamp. HubSpot's
`closedate` is deliberately unused: it is a sales-pipeline field that moves for
reasons unrelated to whether the buyer paid.
"""
from __future__ import annotations

import json

import click

from pipeline.db import connect
from pipeline.ingest.hubspot import HubSpotClient
from pipeline.util import log, setup_logging

TRANSACTION_OBJECT = "p8307521_transactions"

PROPERTIES = [
    "transaction_status", "transaction_status_caramel",
    "transaction_created_timestamp",
    "buyer_first_paid_date", "seller_first_paid_date",
    "buyer_payment_status", "buyer_payment_processor", "buyer_payment_amount",
    "buyer_payment_date", "buyer_payment_confirmed_date",
    "buyer_stage_payment_done_date", "buyer_stage_protection_done_date",
    "seller_stage_pre_transaction_date", "owner_known_at_pretransaction",
    "hs_object_id", "hs_createdate", "hs_lastmodifieddate",
]

PRE_TRANSACTION = "pre-transaction"

UPSERT_HS = """
INSERT INTO hubspot_transactions (
    id, transaction_status, transaction_status_caramel, created_at,
    buyer_first_paid_date, seller_first_paid_date, buyer_payment_status,
    buyer_payment_processor, buyer_payment_amount, deal_ids, contact_ids, properties
) VALUES (
    %(id)s, %(status)s, %(status_caramel)s, %(created_at)s, %(buyer_paid)s,
    %(seller_paid)s, %(pay_status)s, %(processor)s, %(amount)s, %(deal_ids)s,
    %(contact_ids)s, %(properties)s
)
ON CONFLICT (id) DO UPDATE SET
    transaction_status = EXCLUDED.transaction_status,
    transaction_status_caramel = EXCLUDED.transaction_status_caramel,
    buyer_first_paid_date = EXCLUDED.buyer_first_paid_date,
    seller_first_paid_date = EXCLUDED.seller_first_paid_date,
    buyer_payment_status = EXCLUDED.buyer_payment_status,
    buyer_payment_processor = EXCLUDED.buyer_payment_processor,
    buyer_payment_amount = EXCLUDED.buyer_payment_amount,
    deal_ids = EXCLUDED.deal_ids, contact_ids = EXCLUDED.contact_ids,
    properties = EXCLUDED.properties, synced_at = now()
"""

# Project into the analysis-facing `transactions` table.
UPSERT_TXN = """
INSERT INTO transactions (
    id, source, hs_transaction_id, deal_id, status, is_pre_transaction, amount,
    started_at, completed_at, buyer_payment_status, buyer_payment_processor,
    phones, updated_at
) VALUES (
    %(txn_id)s, 'hubspot_transaction', %(id)s, %(deal_id)s, %(status)s,
    %(is_pre)s, %(amount)s, %(created_at)s, %(buyer_paid)s, %(pay_status)s,
    %(processor)s, ARRAY[]::text[], now()
)
ON CONFLICT (id) DO UPDATE SET
    source = 'hubspot_transaction',
    hs_transaction_id = EXCLUDED.hs_transaction_id,
    deal_id = EXCLUDED.deal_id,
    status = EXCLUDED.status,
    is_pre_transaction = EXCLUDED.is_pre_transaction,
    amount = EXCLUDED.amount,
    started_at = EXCLUDED.started_at,
    completed_at = EXCLUDED.completed_at,
    buyer_payment_status = EXCLUDED.buyer_payment_status,
    buyer_payment_processor = EXCLUDED.buyer_payment_processor,
    updated_at = now()
"""


def _num(v):
    try:
        return float(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


def is_pre_transaction(status: str | None) -> bool | None:
    """None when unknown, so 'we don't know' stays distinct from 'no'."""
    if not status:
        return None
    return status.strip().lower() == PRE_TRANSACTION


@click.command()
@click.option("--limit", default=0, help="Stop after N records (0 = all).")
def main(limit: int) -> None:
    setup_logging()
    seen = pre = completed = 0

    with HubSpotClient() as hs, connect() as conn:
        for obj in hs.iter_objects(
            TRANSACTION_OBJECT, PROPERTIES, ["contacts", "deals"]
        ):
            seen += 1
            p = obj.get("properties", {})
            assoc = obj.get("associations") or {}
            deal_ids = [d["id"] for d in (assoc.get("deals") or {}).get("results", [])]
            contact_ids = [c["id"] for c in (assoc.get("contacts") or {}).get("results", [])]

            status = p.get("transaction_status")
            buyer_paid = p.get("buyer_first_paid_date")
            row = {
                "id": obj["id"],
                "status": status,
                "status_caramel": p.get("transaction_status_caramel"),
                "created_at": p.get("transaction_created_timestamp") or p.get("hs_createdate"),
                "buyer_paid": buyer_paid,
                "seller_paid": p.get("seller_first_paid_date"),
                "pay_status": p.get("buyer_payment_status"),
                "processor": p.get("buyer_payment_processor"),
                "amount": _num(p.get("buyer_payment_amount")),
                "deal_ids": deal_ids,
                "contact_ids": contact_ids,
                "properties": json.dumps(p),
            }
            with conn.cursor() as cur:
                cur.execute(UPSERT_HS, row)
                cur.execute(UPSERT_TXN, {
                    **row,
                    "txn_id": f"txn:{obj['id']}",
                    "deal_id": deal_ids[0] if deal_ids else None,
                    "is_pre": is_pre_transaction(status),
                })

            pre += bool(is_pre_transaction(status))
            completed += bool(buyer_paid)
            if limit and seen >= limit:
                break

    log.info(
        "synced %d Caramel transactions: %d pre-transaction, %d completed "
        "(buyer paid date set)",
        seen, pre, completed,
    )


if __name__ == "__main__":
    main()
