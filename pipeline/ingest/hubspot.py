"""HubSpot sync: deals, contacts, and deal<->contact associations.

HubSpot supplies the facts the model should never guess:
  * transaction status (paid / cancelled / open)
  * whether it began as a pre-transaction
  * how long it took to complete
  * which phone belongs to the buyer vs the seller

It is also the candidate backfill source for SMS bodies, since Aircall has no
historical message API. `probe_sms()` answers that question against the real
portal rather than assuming either way.
"""
from __future__ import annotations

import json

import click
import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from pipeline.config import settings
from pipeline.db import connect
from pipeline.util import log, setup_logging, to_e164

DEAL_PROPERTIES = [
    "dealname", "dealstage", "pipeline", "amount", "createdate", "closedate",
    "hubspot_owner_id", "transaction_type", "latest_transaction", "dealerstatus",
    "buyer_firstname", "seller_firstname", "hs_is_closed", "hs_is_closed_won",
    "hs_lastmodifieddate",
]
CONTACT_PROPERTIES = [
    "firstname", "lastname", "email", "phone", "mobilephone", "hs_object_id",
]

# --------------------------------------------------------------------------
# Portal-specific mappings.
#
# Phase 0 established two things that are easy to get wrong:
#
#   * `transaction_type` is NOT the pre-transaction flag. Its real vocabulary is
#     the product tier — full (2,543), lite (1,839), c2c oppt (116), plus 27,181
#     "Unassigned" and a tail of junk hash values. Using it as a pre-transaction
#     signal would have been silently wrong on every row.
#   * The transaction lifecycle lives in "Transaction Status - Caramel"
#     (pre-transaction / active / inactive), and completion is marked by the
#     BUYER PAID DATE being set — not by `closedate`, which is a sales-pipeline
#     field and moves for unrelated reasons.
#
# Internal property names are resolved at runtime from these candidates, because
# a label like "Transaction Status - Caramel" can be stored under several
# different internal names. `--discover` prints what actually exists.
# --------------------------------------------------------------------------
STATUS_PROPERTY_CANDIDATES = [
    "transaction_status___caramel", "transaction_status_caramel",
    "caramel_transaction_status", "transaction_status",
]
PAID_DATE_PROPERTY_CANDIDATES = [
    "buyer_paid_date", "date_buyer_paid", "buyer_payment_date",
    "paid_date", "buyer_paid_timestamp",
]

PRE_TRANSACTION_VALUES = {"pre-transaction", "pre transaction", "pretransaction",
                          "pre_transaction"}


class HubSpotClient:
    def __init__(self) -> None:
        if not settings.hubspot_access_token:
            raise RuntimeError("HUBSPOT_ACCESS_TOKEN is not set")
        self._client = httpx.Client(
            base_url=settings.hubspot_base_url,
            headers={"Authorization": f"Bearer {settings.hubspot_access_token}"},
            timeout=httpx.Timeout(60.0, connect=15.0),
        )

    def close(self):
        self._client.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    @retry(
        retry=retry_if_exception_type((httpx.TransportError, httpx.HTTPStatusError)),
        wait=wait_exponential(multiplier=2, min=2, max=60),
        stop=stop_after_attempt(5),
        reraise=True,
    )
    def _request(self, method: str, path: str, **kw) -> dict:
        resp = self._client.request(method, path, **kw)
        resp.raise_for_status()
        return resp.json()

    def iter_objects(self, obj: str, properties: list[str], associations: list[str] | None = None):
        after = None
        while True:
            params = {"limit": 100, "properties": ",".join(properties)}
            if associations:
                params["associations"] = ",".join(associations)
            if after:
                params["after"] = after
            payload = self._request("GET", f"/crm/v3/objects/{obj}", params=params)
            yield from payload.get("results", [])
            after = (payload.get("paging") or {}).get("next", {}).get("after")
            if not after:
                return


def _resolve(candidates: list[str], available: set[str]) -> str | None:
    """Pick the first candidate property that actually exists in the portal."""
    return next((c for c in candidates if c in available), None)


def _is_pre_transaction(props: dict, status_prop: str | None) -> bool | None:
    """Pre-transaction comes from the Caramel transaction status, not the
    product tier. Returns None when the status is absent, so 'unknown' stays
    distinguishable from 'not a pre-transaction'."""
    if not status_prop:
        return None
    value = (props.get(status_prop) or "").strip().lower()
    if not value:
        return None
    return value in PRE_TRANSACTION_VALUES


def _completed_at(props: dict, paid_prop: str | None):
    """A transaction is complete when the buyer paid date is known.

    `closedate` is deliberately not used: it is a sales-pipeline field that moves
    for reasons unrelated to whether the buyer actually paid, so deriving
    duration from it would report confidently wrong numbers.
    """
    if paid_prop and props.get(paid_prop):
        return props[paid_prop]
    return None


UPSERT_DEAL = """
INSERT INTO hubspot_deals (id, pipeline, stage, amount, created_at, closed_at,
                           owner_id, transaction_type, is_pre_transaction, properties, synced_at)
VALUES (%(id)s, %(pipeline)s, %(stage)s, %(amount)s, %(created_at)s, %(closed_at)s,
        %(owner_id)s, %(transaction_type)s, %(is_pre_transaction)s, %(properties)s, now())
ON CONFLICT (id) DO UPDATE SET
    stage = EXCLUDED.stage, amount = EXCLUDED.amount, closed_at = EXCLUDED.closed_at,
    transaction_type = EXCLUDED.transaction_type,
    is_pre_transaction = EXCLUDED.is_pre_transaction,
    properties = EXCLUDED.properties, synced_at = now()
"""

UPSERT_CONTACT = """
INSERT INTO hubspot_contacts (id, first_name, last_name, email, phones, properties, synced_at)
VALUES (%(id)s, %(first_name)s, %(last_name)s, %(email)s, %(phones)s, %(properties)s, now())
ON CONFLICT (id) DO UPDATE SET
    first_name = EXCLUDED.first_name, last_name = EXCLUDED.last_name,
    email = EXCLUDED.email, phones = EXCLUDED.phones,
    properties = EXCLUDED.properties, synced_at = now()
"""


def _num(v):
    try:
        return float(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


def discover_properties(hs: HubSpotClient) -> tuple[str | None, str | None, set[str]]:
    """Find the real internal names for the status and buyer-paid-date fields."""
    payload = hs._request("GET", "/crm/v3/properties/deals")
    available = {p["name"] for p in payload.get("results", [])}
    status_prop = _resolve(STATUS_PROPERTY_CANDIDATES, available)
    paid_prop = _resolve(PAID_DATE_PROPERTY_CANDIDATES, available)

    if not status_prop:
        matches = sorted(
            p["name"] for p in payload.get("results", [])
            if "status" in p["name"].lower() or "caramel" in (p.get("label") or "").lower()
        )
        log.warning(
            "could not resolve the Caramel transaction-status property. "
            "Candidates in this portal: %s", matches[:20],
        )
    if not paid_prop:
        matches = sorted(
            p["name"] for p in payload.get("results", [])
            if "paid" in p["name"].lower() or "paid" in (p.get("label") or "").lower()
        )
        log.warning(
            "could not resolve the buyer-paid-date property. "
            "Candidates in this portal: %s", matches[:20],
        )
    return status_prop, paid_prop, available


@click.command()
@click.option("--probe-sms", is_flag=True, help="Phase 0: check whether HubSpot holds SMS bodies.")
@click.option("--discover", is_flag=True, help="Resolve portal property names and exit.")
def main(probe_sms: bool, discover: bool) -> None:
    setup_logging()
    with HubSpotClient() as hs:
        if probe_sms:
            probe(hs)
            return

        status_prop, paid_prop, _ = discover_properties(hs)
        log.info("resolved status property: %s", status_prop or "NOT FOUND")
        log.info("resolved buyer-paid-date property: %s", paid_prop or "NOT FOUND")
        if discover:
            return

        properties = DEAL_PROPERTIES + [p for p in (status_prop, paid_prop) if p]
        deals = contacts = links = 0
        with connect() as conn:
            for d in hs.iter_objects("deals", properties, ["contacts"]):
                p = d.get("properties", {})
                with conn.cursor() as cur:
                    cur.execute(
                        UPSERT_DEAL,
                        {
                            "id": d["id"],
                            "pipeline": p.get("pipeline"),
                            "stage": p.get("dealstage"),
                            "amount": _num(p.get("amount")),
                            "created_at": p.get("createdate"),
                            # Completion is the buyer paid date, not closedate.
                            "closed_at": _completed_at(p, paid_prop),
                            "owner_id": p.get("hubspot_owner_id"),
                            "transaction_type": p.get("transaction_type"),
                            "is_pre_transaction": _is_pre_transaction(p, status_prop),
                            "properties": json.dumps(p),
                        },
                    )
                deals += 1
                assoc = ((d.get("associations") or {}).get("contacts") or {}).get("results", [])
                for a in assoc:
                    with conn.cursor() as cur:
                        cur.execute(
                            """INSERT INTO hubspot_deal_contacts (deal_id, contact_id, role)
                               VALUES (%s, %s, 'unknown') ON CONFLICT DO NOTHING""",
                            (d["id"], a["id"]),
                        )
                    links += 1

            for c in hs.iter_objects("contacts", CONTACT_PROPERTIES):
                p = c.get("properties", {})
                phones = [
                    e for e in {to_e164(p.get("phone")), to_e164(p.get("mobilephone"))} if e
                ]
                with conn.cursor() as cur:
                    cur.execute(
                        UPSERT_CONTACT,
                        {
                            "id": c["id"],
                            "first_name": p.get("firstname"),
                            "last_name": p.get("lastname"),
                            "email": p.get("email"),
                            "phones": phones,
                            "properties": json.dumps(p),
                        },
                    )
                contacts += 1

        log.info("synced %d deals, %d contacts, %d associations", deals, contacts, links)


def probe(hs: HubSpotClient) -> None:
    """Phase 0 discovery.

    Answers the one question that can change project scope: does HubSpot hold
    Aircall SMS bodies, and how far back? If it does, we recover message history
    that Aircall itself cannot return. If it doesn't, SMS insight starts at zero
    and grows only from the webhook forward.
    """
    log.info("--- Phase 0: HubSpot SMS probe ---")
    for obj in ("communications", "notes", "calls"):
        try:
            payload = hs._request(
                "POST",
                f"/crm/v3/objects/{obj}/search",
                json={
                    "limit": 5,
                    "sorts": [{"propertyName": "hs_createdate", "direction": "DESCENDING"}],
                    "properties": [
                        "hs_communication_channel_type", "hs_communication_body",
                        "hs_note_body", "hs_call_body", "hs_call_title",
                        "hs_call_recording_url", "hs_createdate",
                    ],
                },
            )
            results = payload.get("results", [])
            log.info("%-15s total=%s sampled=%d", obj, payload.get("total"), len(results))
            for r in results[:2]:
                props = {k: v for k, v in (r.get("properties") or {}).items() if v}
                preview = {
                    k: (str(v)[:90] + "...") if len(str(v)) > 90 else v
                    for k, v in props.items()
                }
                log.info("    %s", preview)
        except httpx.HTTPStatusError as exc:
            log.warning("%-15s not accessible: %s", obj, exc.response.status_code)

    log.info(
        "Interpretation: if `communications` rows carry hs_communication_channel_type=SMS "
        "with a populated body, SMS history is recoverable from HubSpot. If not, the "
        "webhook is the only source and every day it is down is unrecoverable."
    )


if __name__ == "__main__":
    main()
