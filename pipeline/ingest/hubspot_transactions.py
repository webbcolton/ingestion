"""Sync the Caramel transaction record — the real unit of analysis.

`DEAL` was the wrong join target. `p8307521_transactions` is the transaction:
"the transaction record for individual Caramel/Secure Purchase transactions."

Property names here are confirmed against the live portal, not guessed:

  transaction_status_caramel    pre-transaction | active | inactive | completed
  buyer_first_paid_date         completion / GMV recognition — the completion flag
  transaction_created_timestamp when Caramel created it — the true start
  buyer_payment_processor       wire | clerq | cashiers_check | zelle
  vehicle_price                 authoritative value used for issue exposure

Duration is buyer_first_paid_date minus transaction_created_timestamp. HubSpot's
`closedate` is deliberately unused: it is a sales-pipeline field that moves for
reasons unrelated to whether the buyer paid.
"""
from __future__ import annotations

import json

import click

from pipeline.db import connect
from pipeline.ingest.hubspot import HubSpotClient
from pipeline.util import blank_to_none, log, setup_logging, to_e164

TRANSACTION_OBJECT = "p8307521_transactions"

PROPERTIES = [
    "transaction_status", "transaction_status_caramel",
    "transaction_created_timestamp",
    "buyer_first_paid_date", "seller_first_paid_date",
    "buyer_payment_status", "buyer_payment_processor", "buyer_payment_amount",
    "vehicle_price", "gmv_generated",
    "buyer_primary_phone", "buyer_secondary_phone",
    "seller_primary_phone", "seller_secondary_phone",
    "buyer_payment_date", "buyer_payment_confirmed_date",
    "buyer_stage_payment_done_date", "buyer_stage_protection_done_date",
    "seller_stage_pre_transaction_date", "owner_known_at_pretransaction",
    "hs_object_id", "hs_createdate", "hs_lastmodifieddate",
]

PRE_TRANSACTION = "pre-transaction"
STATUS_LABELS = {
    "pre-transaction": "Pre-Transaction",
    "active": "Active",
    "inactive": "Inactive",
    "completed": "Completed",
}

UPSERT_HS = """
INSERT INTO hubspot_transactions (
    id, transaction_status, transaction_status_caramel, created_at,
    buyer_first_paid_date, seller_first_paid_date, buyer_payment_status,
    buyer_payment_processor, buyer_payment_amount, vehicle_price, gmv_generated,
    buyer_phones, seller_phones, deal_ids, contact_ids, properties
) VALUES (
    %(id)s, %(status)s, %(status_caramel)s, %(created_at)s, %(buyer_paid)s,
    %(seller_paid)s, %(pay_status)s, %(processor)s, %(payment_amount)s,
    %(vehicle_price)s, %(gmv_generated)s, %(buyer_phones)s, %(seller_phones)s,
    %(deal_ids)s, %(contact_ids)s, %(properties)s
)
ON CONFLICT (id) DO UPDATE SET
    transaction_status = EXCLUDED.transaction_status,
    transaction_status_caramel = EXCLUDED.transaction_status_caramel,
    buyer_first_paid_date = EXCLUDED.buyer_first_paid_date,
    seller_first_paid_date = EXCLUDED.seller_first_paid_date,
    buyer_payment_status = EXCLUDED.buyer_payment_status,
    buyer_payment_processor = EXCLUDED.buyer_payment_processor,
    buyer_payment_amount = EXCLUDED.buyer_payment_amount,
    vehicle_price = EXCLUDED.vehicle_price,
    gmv_generated = EXCLUDED.gmv_generated,
    buyer_phones = EXCLUDED.buyer_phones,
    seller_phones = EXCLUDED.seller_phones,
    deal_ids = EXCLUDED.deal_ids, contact_ids = EXCLUDED.contact_ids,
    properties = EXCLUDED.properties, synced_at = now()
"""

# Project into the analysis-facing `transactions` table.
UPSERT_TXN = """
INSERT INTO transactions (
    id, source, hs_transaction_id, status, is_pre_transaction, amount,
    started_at, completed_at, buyer_payment_status, buyer_payment_processor,
    phones, updated_at
) VALUES (
    %(txn_id)s, 'hubspot_transaction', %(id)s, %(status)s,
    %(is_pre)s, %(amount)s, %(created_at)s, %(buyer_paid)s, %(pay_status)s,
    %(processor)s, ARRAY[]::text[], now()
)
ON CONFLICT (id) DO UPDATE SET
    source = 'hubspot_transaction',
    hs_transaction_id = EXCLUDED.hs_transaction_id,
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


def _phones(*values) -> list[str]:
    return sorted({phone for value in values if (phone := to_e164(value))})


_ts = blank_to_none  # kept as a local alias; see pipeline.util.blank_to_none


def is_pre_transaction(status: str | None) -> bool | None:
    """None when unknown, so 'we don't know' stays distinct from 'no'."""
    if not status:
        return None
    return status.strip().lower() == PRE_TRANSACTION


def canonical_status(primary: str | None, caramel: str | None) -> str | None:
    """Prefer the legacy display field when populated, otherwise use the live
    Caramel lifecycle field and normalize it for dashboard filtering."""
    value = blank_to_none(primary) or blank_to_none(caramel)
    if value is None:
        return None
    return STATUS_LABELS.get(value.strip().lower(), value.strip())


@click.command()
@click.option("--limit", default=0, help="Stop after N records (0 = all).")
def main(limit: int) -> None:
    setup_logging()
    seen = pre = completed = 0

    with HubSpotClient() as hs, connect() as conn:
        for obj in hs.iter_objects(
            TRANSACTION_OBJECT, PROPERTIES, ["contacts"]
        ):
            seen += 1
            p = obj.get("properties", {})
            assoc = obj.get("associations") or {}
            contact_ids = [c["id"] for c in (assoc.get("contacts") or {}).get("results", [])]

            status = canonical_status(
                p.get("transaction_status"),
                p.get("transaction_status_caramel"),
            )
            buyer_paid = _ts(p.get("buyer_first_paid_date"))
            vehicle_price = _num(p.get("vehicle_price"))
            payment_amount = _num(p.get("buyer_payment_amount"))
            row = {
                "id": obj["id"],
                "status": status,
                "status_caramel": p.get("transaction_status_caramel"),
                "created_at": _ts(p.get("transaction_created_timestamp"))
                              or _ts(p.get("hs_createdate")),
                "buyer_paid": buyer_paid,
                "seller_paid": _ts(p.get("seller_first_paid_date")),
                "pay_status": p.get("buyer_payment_status"),
                "processor": p.get("buyer_payment_processor"),
                "payment_amount": payment_amount,
                "vehicle_price": vehicle_price,
                "gmv_generated": _num(p.get("gmv_generated")),
                "amount": vehicle_price if vehicle_price is not None else payment_amount,
                "buyer_phones": _phones(
                    p.get("buyer_primary_phone"),
                    p.get("buyer_secondary_phone"),
                ),
                "seller_phones": _phones(
                    p.get("seller_primary_phone"),
                    p.get("seller_secondary_phone"),
                ),
                "deal_ids": [],
                "contact_ids": contact_ids,
                "properties": json.dumps(p),
            }
            with conn.cursor() as cur:
                cur.execute(UPSERT_HS, row)
                cur.execute(UPSERT_TXN, {
                    **row,
                    "txn_id": f"txn:{obj['id']}",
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
