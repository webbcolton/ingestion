"""HubSpot sync: contacts and SMS probe.

HubSpot supplies the contact roster (phones, names) used by the transaction
resolver to link calls and texts to Caramel transactions. Transaction data
itself comes from `hubspot_transactions.py` which syncs the real
`p8307521_transactions` custom object.

The SMS probe answers whether HubSpot holds Aircall SMS bodies (it does,
as COMMUNICATION objects), which makes HubSpot a backfill source for
message history.
"""
from __future__ import annotations

import json
from collections import Counter

import click
import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from pipeline.config import settings
from pipeline.db import connect
from pipeline.util import log, setup_logging, to_e164

CONTACT_PROPERTIES = [
    "firstname", "lastname", "email", "phone", "mobilephone", "hs_object_id",
]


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


@click.command()
@click.option("--probe-sms", is_flag=True, help="Phase 0: check whether HubSpot holds SMS bodies.")
def main(probe_sms: bool) -> None:
    setup_logging()
    with HubSpotClient() as hs:
        if probe_sms:
            probe(hs)
            return

        contacts = 0
        with connect() as conn:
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

        log.info("synced %d contacts", contacts)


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
            populated = Counter(
                key
                for result in results
                for key, value in (result.get("properties") or {}).items()
                if value
            )
            log.info("    populated fields: %s", dict(populated))
        except httpx.HTTPStatusError as exc:
            log.warning("%-15s not accessible: %s", obj, exc.response.status_code)

    log.info(
        "Interpretation: if `communications` rows carry hs_communication_channel_type=SMS "
        "with a populated body, SMS history is recoverable from HubSpot. If not, the "
        "webhook is the only source and every day it is down is unrecoverable."
    )


if __name__ == "__main__":
    main()
