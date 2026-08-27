"""Ingest HubSpot COMMUNICATION objects — where logged SMS actually lives.

An earlier discovery pass concluded SMS was absent from HubSpot. That was wrong.
It was based on the MCP connector's object surface, which refuses the type
outright ("Requested object type is not supported"). The REST API has no such
restriction: `/crm/v3/objects/communications` (object `0-18`) is where HubSpot
stores SMS, WhatsApp, and LinkedIn messages, surfaced in the UI as "Logged SMS".

These records matter twice over:
  * They carry the message BODY, which makes SMS history backfillable — Aircall
    itself offers no historical message endpoint.
  * They associate directly to the Caramel transaction record, so SMS needs no
    phone-number matching to reach the right transaction bucket.

`--probe` reports volume, date range, and body-population rate WITHOUT writing
anything. Run that first: it is what establishes whether HubSpot holds the whole
SMS story or only part of it.
"""
from __future__ import annotations

import json
import re
from collections import Counter

import click

from pipeline.db import connect
from pipeline.ingest.hubspot import HubSpotClient
from pipeline.util import blank_to_none, log, setup_logging

TRANSACTION_OBJECT = "p8307521_transactions"

COMMUNICATION_PROPERTIES = [
    "hs_communication_channel_type",   # SMS | WHATS_APP | LINKEDIN_MESSAGE
    "hs_communication_body",
    "hs_communication_logged_from",
    "hs_body_preview",
    "hs_timestamp",
    "hs_createdate",
    "hs_lastmodifieddate",
    "hubspot_owner_id",
]

# Bodies arrive as HTML fragments from the integration.
_TAG = re.compile(r"<[^>]+>")
_WS = re.compile(r"[ \t]+")
# The integration prefixes the body with a header line, e.g.
#   "SMS Received from Charles Atherton on Gavan Bruderer"
_HEADER = re.compile(
    r"^\s*(?:SMS|MMS)\s+(Received|Sent)\s+from\s+(.+?)\s+(?:on|to)\s+(.+?)\s*$",
    re.IGNORECASE | re.MULTILINE,
)
_MESSAGE = re.compile(r"Message:\s*(.*?)(?:\n\s*Status:|\Z)", re.IGNORECASE | re.DOTALL)
_STATUS = re.compile(r"Status:\s*([A-Za-z ]+)", re.IGNORECASE)


def html_to_text(raw: str | None) -> str:
    if not raw:
        return ""
    text = re.sub(r"<br\s*/?>|</div>|</p>", "\n", raw, flags=re.IGNORECASE)
    text = _TAG.sub("", text)
    text = (
        text.replace("&nbsp;", " ").replace("&amp;", "&")
        .replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", '"')
        .replace("&#39;", "'")
    )
    text = _WS.sub(" ", text)
    return "\n".join(line.strip() for line in text.splitlines() if line.strip())


def parse_communication(body_html: str | None) -> dict:
    """Pull direction, counterparty, agent, and the actual message out of the body.

    Falls back to the whole text as the message when the header format does not
    match, so an integration format change degrades to "we still have the text"
    rather than losing the record.
    """
    # Always return the same keys, whatever the input. Callers index this
    # dict directly, and a shape that changes with the body format is a bug
    # waiting for the first integration change.
    out: dict = {
        "raw_text": "", "message": "", "direction": None,
        "counterparty": None, "agent": None, "status": None,
    }

    text = html_to_text(body_html)
    if not text:
        return out
    out["raw_text"] = text

    header = _HEADER.search(text)
    if header:
        verb, party_a, party_b = header.group(1), header.group(2), header.group(3)
        received = verb.lower() == "received"
        out["direction"] = "inbound" if received else "outbound"
        # "SMS Received from <customer> on <agent>" / "SMS Sent from <agent> on <customer>"
        out["counterparty"] = party_a if received else party_b
        out["agent"] = party_b if received else party_a

    message = _MESSAGE.search(text)
    status = _STATUS.search(text)
    if message:
        out["message"] = message.group(1).strip()
    else:
        # No "Message:" label — treat everything after the header as the body.
        start = header.end() if header else 0
        end = status.start() if status and status.start() >= start else len(text)
        out["message"] = text[start:end].strip()

    if status:
        out["status"] = status.group(1).strip()

    return out


UPSERT = """
INSERT INTO hubspot_communications (
    hs_communication_id, channel_type, direction, body_text, message, status,
    counterparty_name, agent_name, logged_from, transaction_ids, contact_ids,
    occurred_at, properties
) VALUES (
    %(id)s, %(channel_type)s, %(direction)s, %(body_text)s, %(message)s, %(status)s,
    %(counterparty)s, %(agent)s, %(logged_from)s, %(transaction_ids)s, %(contact_ids)s,
    %(occurred_at)s, %(properties)s
)
ON CONFLICT (hs_communication_id) DO UPDATE SET
    channel_type = EXCLUDED.channel_type, direction = EXCLUDED.direction,
    body_text = EXCLUDED.body_text, message = EXCLUDED.message,
    status = EXCLUDED.status, counterparty_name = EXCLUDED.counterparty_name,
    agent_name = EXCLUDED.agent_name, transaction_ids = EXCLUDED.transaction_ids,
    contact_ids = EXCLUDED.contact_ids, occurred_at = EXCLUDED.occurred_at,
    properties = EXCLUDED.properties,
    synced_at = now()
"""


def _iter(hs: HubSpotClient):
    return hs.iter_objects(
        "communications", COMMUNICATION_PROPERTIES,
        ["contacts", TRANSACTION_OBJECT],
    )


def _assoc(obj: dict, key: str) -> list[str]:
    return [a["id"] for a in ((obj.get("associations") or {}).get(key) or {}).get("results", [])]


def _strip_nul(value):
    """Remove NUL characters, which Postgres cannot store in text or jsonb.

    A handful of HubSpot message bodies carry a literal \\u0000 -- truncated
    prefill text is the usual source. Postgres rejects the whole INSERT when
    one appears, so a single bad record would otherwise abort the entire sync.
    Scrubbing the property dict before anything derives from it covers both
    the jsonb column and every text column parsed out of the body.
    """
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, dict):
        return {k: _strip_nul(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_strip_nul(v) for v in value]
    return value


@click.command()
@click.option("--probe", is_flag=True,
              help="Report volume, date range, and body coverage. Writes nothing.")
@click.option("--limit", default=0, help="Stop after N records (0 = all).")
def main(probe: bool, limit: int) -> None:
    setup_logging()

    if probe:
        run_probe(limit or 1000)
        return

    seen = with_txn = with_body = 0
    with HubSpotClient() as hs, connect() as conn:
        for obj in _iter(hs):
            seen += 1
            props = _strip_nul(obj.get("properties", {}))
            parsed = parse_communication(props.get("hs_communication_body"))
            txn_ids = _assoc(obj, TRANSACTION_OBJECT)
            contact_ids = _assoc(obj, "contacts")

            if parsed.get("message"):
                with_body += 1
            if txn_ids:
                with_txn += 1

            with conn.cursor() as cur:
                cur.execute(UPSERT, {
                    "id": obj["id"],
                    "channel_type": props.get("hs_communication_channel_type"),
                    "direction": parsed.get("direction"),
                    "body_text": parsed.get("raw_text"),
                    "message": parsed.get("message"),
                    "status": parsed.get("status"),
                    "counterparty": parsed.get("counterparty"),
                    "agent": parsed.get("agent"),
                    "logged_from": props.get("hs_communication_logged_from"),
                    "transaction_ids": txn_ids,
                    "contact_ids": contact_ids,
                    "occurred_at": blank_to_none(props.get("hs_timestamp"))
                                   or blank_to_none(props.get("hs_createdate")),
                    "properties": json.dumps(props),
                })
            if limit and seen >= limit:
                break

    log.info(
        "synced %d communications: %d with a message body (%.0f%%), "
        "%d associated to a transaction (%.0f%%)",
        seen, with_body, (with_body / seen * 100) if seen else 0,
        with_txn, (with_txn / seen * 100) if seen else 0,
    )


def run_probe(sample: int) -> None:
    """Answer the question the earlier discovery pass got wrong, with numbers."""
    log.info("--- probing HubSpot communications (no writes) ---")
    channels: Counter = Counter()
    directions: Counter = Counter()
    logged_from: Counter = Counter()
    seen = with_body = with_txn = with_contact = 0
    earliest = latest = None
    with HubSpotClient() as hs:
        for obj in _iter(hs):
            seen += 1
            props = obj.get("properties", {})
            channel = props.get("hs_communication_channel_type") or "UNKNOWN"
            channels[channel] += 1
            logged_from[props.get("hs_communication_logged_from") or "UNKNOWN"] += 1

            parsed = parse_communication(props.get("hs_communication_body"))
            if parsed.get("message"):
                with_body += 1
            directions[parsed.get("direction") or "unknown"] += 1

            if _assoc(obj, TRANSACTION_OBJECT):
                with_txn += 1
            if _assoc(obj, "contacts"):
                with_contact += 1

            ts = props.get("hs_timestamp") or props.get("hs_createdate")
            if ts:
                earliest = ts if earliest is None or ts < earliest else earliest
                latest = ts if latest is None or ts > latest else latest

            if seen >= sample:
                break

    if not seen:
        log.warning(
            "no communication records returned. Either the portal has none, or the "
            "token lacks the `sales-email-read` scope."
        )
        return

    log.info("sampled %d records", seen)
    log.info("  channel types      : %s", dict(channels))
    log.info("  direction parsed   : %s", dict(directions))
    log.info("  logged from        : %s", dict(logged_from))
    log.info("  date range         : %s .. %s", earliest, latest)
    log.info("  message body found : %d (%.0f%%)", with_body, with_body / seen * 100)
    log.info("  linked to txn      : %d (%.0f%%)", with_txn, with_txn / seen * 100)
    log.info("  linked to contact  : %d (%.0f%%)", with_contact, with_contact / seen * 100)

    sms = channels.get("SMS", 0)
    log.info("")
    log.info("INTERPRETATION")
    if sms == 0:
        log.info(
            "  No SMS-channel records in the sample. HubSpot is NOT an SMS backfill "
            "source and the Aircall webhook is the only path — start it immediately."
        )
    elif with_body / seen < 0.5:
        log.info(
            "  SMS records exist but %.0f%% lack a parseable body. Check whether the "
            "integration's body format changed before relying on this as a backfill.",
            100 - with_body / seen * 100,
        )
    else:
        log.info(
            "  HubSpot holds SMS with message bodies. Compare the monthly rate implied "
            "by the date range against your known ~25,290/month: a close match means a "
            "full backfill, a large shortfall means HubSpot logs only some texts and the "
            "webhook still matters for the rest."
        )


if __name__ == "__main__":
    main()
