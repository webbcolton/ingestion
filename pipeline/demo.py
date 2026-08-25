"""Seed synthetic data and exercise the full pipeline with no credentials.

`make demo` runs ingest -> thread -> transcribe(stub) -> resolve -> label -> analyze
against this fixture set, so every stage is verifiable before a single real API
key exists. The conversations below deliberately cover the hard cases: real
product friction, pure logistics noise that must be filtered out, and a repeat
customer whose phone maps to two deals.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import click

from pipeline.db import connect
from pipeline.privacy.redact import redact
from pipeline.util import log, setup_logging, to_e164

NOW = datetime.now(UTC)

DEALS = [
    ("9001", "closedwon", 28500, 41, 12, "standard", False),
    ("9002", "contractsent", 15750, 30, None, "pre-transaction", True),
    ("9003", "closedlost", 42000, 22, 19, "standard", False),
    ("9004", "closedwon", 19250, 15, 3, "pre-transaction", True),
    ("9005", "contractsent", 33000, 8, None, "standard", False),
]

CONTACTS = [
    ("c1", "Marcus", "Delgado", "+14155550182", "9001", "buyer"),
    ("c2", "Priya", "Raman", "+14155550199", "9001", "seller"),
    ("c3", "Dwayne", "Okafor", "+13105550143", "9002", "buyer"),
    ("c4", "Sofia", "Marchetti", "+12065550177", "9003", "buyer"),
    ("c5", "Marcus", "Delgado", "+14155550182", "9004", "buyer"),  # repeat: 2 deals
    ("c6", "Tom", "Brennan", "+16175550111", "9005", "seller"),
]

# (call_id, phone, direction, duration, days_ago, is_voicemail, transcript)
CALLS = [
    (1001, "+14155550182", "inbound", 412, 38, False, """\
[2s] CUSTOMER: Hi, I'm calling about the Silverado I'm buying, VIN 1GCVKREC5FZ904831.
[9s] AGENT: Sure, let me pull that up. This is regarding the identity verification?
[15s] CUSTOMER: Yeah. I uploaded my license three times and it keeps rejecting it.
[24s] CUSTOMER: There's no error message, it just kicks me back to the start every time.
[33s] AGENT: I see the failed attempts on my end. Let me submit it manually for you.
[44s] CUSTOMER: I've been trying since Tuesday. I almost gave up and went somewhere else.
[52s] AGENT: I understand, I'm sorry about that. I'll push it through today."""),
    (1002, "+13105550143", "inbound", 287, 26, False, """\
[3s] CUSTOMER: I put down a $2,000 deposit four days ago and the order still says unpaid.
[12s] AGENT: Let me check the payment status for you.
[19s] CUSTOMER: My bank shows it left my account. Why does your site still say unpaid?
[28s] AGENT: I can see it here on my side, it posted. The status page just hasn't updated.
[37s] CUSTOMER: So it's fine, it just doesn't tell me that? I called because I was worried."""),
    (1003, "+12065550177", "inbound", 356, 20, False, """\
[4s] CUSTOMER: It's been three weeks and the title still hasn't transferred.
[13s] AGENT: Let me look. It looks like we're waiting on the lienholder payoff.
[22s] CUSTOMER: Nobody told me that. I've called twice just to find out what's happening.
[31s] CUSTOMER: If I'd known it was the bank I would have called them myself.
[40s] AGENT: That's fair. I'll follow up with them and let you know."""),
    (1004, "+16175550111", "outbound", 95, 6, False, """\
[2s] AGENT: Hi Tom, this is Dana from Caramel, just reaching out to introduce myself.
[8s] CUSTOMER: Oh hey, thanks.
[11s] AGENT: I'll be your point of contact. Just wanted to confirm we're good for Thursday.
[18s] CUSTOMER: Yep, Thursday works. Talk to you then."""),
    (1005, "+14155550182", "inbound", 22, 14, True, """\
[1s] CUSTOMER: Hey it's [NAME], just checking on the shipping date, call me back."""),
    (1006, "+12065550177", "inbound", 198, 17, False, """\
[3s] CUSTOMER: I'm trying to message the seller through eBay and he's not responding.
[12s] AGENT: Have you tried the member-to-member messaging?
[18s] CUSTOMER: That's what I mean. I sent three messages, nothing. Can you reach him?
[27s] AGENT: Let me try calling him directly."""),
]

# (phone, direction, minutes_ago_offset, body)
SMS = [
    ("+14155550182", "outbound", 40 * 1440, "Hi Marcus, this is Dana from Caramel. I'll be helping with your purchase."),
    ("+14155550182", "inbound", 40 * 1440 - 30, "Sounds good, thanks"),
    ("+14155550182", "inbound", 37 * 1440, "Any update on the ID verification? Still getting rejected"),
    ("+14155550182", "outbound", 37 * 1440 - 20, "Pushing it through manually now, sorry for the trouble"),
    ("+13105550143", "inbound", 25 * 1440, "Still says unpaid on my end, is the deposit going through?"),
    ("+13105550143", "outbound", 25 * 1440 - 15, "It posted on our side, the status page lags. You're all set."),
    ("+12065550177", "inbound", 19 * 1440, "Any word from the lienholder on the payoff?"),
    ("+12065550177", "outbound", 19 * 1440 - 60, "Called them this morning, waiting on the release letter"),
    ("+12065550177", "inbound", 18 * 1440, "Ok. This is taking way longer than I expected"),
    ("+16175550111", "outbound", 6 * 1440, "Confirming Thursday at 2pm for the walkthrough"),
    ("+16175550111", "inbound", 6 * 1440 - 45, "Works for me"),
]


# Caramel transaction records — the real unit of analysis. Status values are the
# live enum: Pre-Transaction | Active | Inactive | Completed.
TRANSACTIONS = [
    # (id, status, created_days_ago, buyer_paid_days_ago, amount, processor, deal_id)
    ("5xk3HUFW29ettgbQDCX1V1", "Completed", 41, 12, 28500, "wire", "9001"),
    ("7bqmZTKW31ppfrGDCX2A9", "Pre-Transaction", 30, None, 15750, None, "9002"),
    ("9cdnYRLX44qqgsHEDY3B7", "Inactive", 22, None, 42000, "zelle", "9003"),
    ("2fghWPMY55rrhtIFEZ4C5", "Completed", 15, 3, 19250, "clerq", "9004"),
    ("4jklVONZ66sskuJGFA5D3", "Active", 8, None, 33000, None, "9005"),
]

# Logged SMS from HubSpot, associated straight to a transaction — no phone match.
HS_COMMUNICATIONS = [
    ("hsc-1", "5xk3HUFW29ettgbQDCX1V1", "inbound", 37,
     "Any update on the ID verification? Still getting rejected"),
    ("hsc-2", "5xk3HUFW29ettgbQDCX1V1", "outbound", 37,
     "Pushing it through manually now, sorry for the trouble"),
    ("hsc-3", "9cdnYRLX44qqgsHEDY3B7", "inbound", 19,
     "I'm ready to make the payment. Can you get the seller on a conference call "
     "to figure out where the difficulties remain?"),
]


def seed() -> dict:
    counts = {"deals": 0, "contacts": 0, "calls": 0, "transcripts": 0,
              "messages": 0, "transactions": 0, "hs_comms": 0}
    with connect() as conn, conn.cursor() as cur:
        for did, stage, amount, created_days, closed_days, ttype, is_pre in DEALS:
            cur.execute(
                """INSERT INTO hubspot_deals (id, pipeline, stage, amount, created_at,
                       closed_at, transaction_type, is_pre_transaction, properties)
                   VALUES (%s,'default',%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT (id) DO UPDATE SET stage = EXCLUDED.stage""",
                (did, stage, amount, NOW - timedelta(days=created_days),
                 (NOW - timedelta(days=closed_days)) if closed_days else None,
                 ttype, is_pre, json.dumps({"dealname": f"Vehicle purchase {did}"})),
            )
            counts["deals"] += 1

        for cid, first, last, phone, deal_id, role in CONTACTS:
            cur.execute(
                """INSERT INTO hubspot_contacts (id, first_name, last_name, email, phones, properties)
                   VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (id) DO NOTHING""",
                (cid, first, last, f"{first.lower()}@example.com",
                 [to_e164(phone)], json.dumps({})),
            )
            cur.execute(
                """INSERT INTO hubspot_deal_contacts (deal_id, contact_id, role)
                   VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""",
                (deal_id, cid, role),
            )
            counts["contacts"] += 1

        names = [c[1] for c in CONTACTS] + [c[2] for c in CONTACTS]

        for cid, phone, direction, duration, days_ago, is_vm, transcript in CALLS:
            started = NOW - timedelta(days=days_ago)
            cur.execute(
                """INSERT INTO calls (id, direction, status, started_at, answered_at, ended_at,
                       duration, raw_digits, e164, agent_name, has_recording, recording_path,
                       is_voicemail, raw)
                   VALUES (%s,%s,'done',%s,%s,%s,%s,%s,%s,'Dana Whitfield',true,%s,%s,'{}')
                   ON CONFLICT (id) DO NOTHING""",
                (cid, direction, started, None if is_vm else started,
                 started + timedelta(seconds=duration), duration, phone, to_e164(phone),
                 f"demo://{cid}.mp3", is_vm),
            )
            cur.execute(
                """INSERT INTO transcripts (call_id, engine, language, utterances, full_text,
                       redacted_text, entities, audio_seconds, cost_usd)
                   VALUES (%s,'demo','en','[]',%s,%s,'[]',%s,0)
                   ON CONFLICT (call_id) DO UPDATE SET redacted_text = EXCLUDED.redacted_text""",
                (cid, transcript, redact(transcript, known_names=names).text, duration),
            )
            counts["calls"] += 1
            counts["transcripts"] += 1

        for tid, status, created_days, paid_days, amount, processor, deal_id in TRANSACTIONS:
            created = NOW - timedelta(days=created_days)
            paid = (NOW - timedelta(days=paid_days)) if paid_days else None
            cur.execute(
                """INSERT INTO hubspot_transactions (id, transaction_status, created_at,
                       buyer_first_paid_date, buyer_payment_status,
                       buyer_payment_processor, buyer_payment_amount, deal_ids, properties)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'{}')
                   ON CONFLICT (id) DO UPDATE SET transaction_status = EXCLUDED.transaction_status""",
                (tid, status, created, paid,
                 "succeeded" if paid else "not_initiated", processor, amount, [deal_id]),
            )
            cur.execute(
                """INSERT INTO transactions (id, source, hs_transaction_id, deal_id, status,
                       is_pre_transaction, amount, started_at, completed_at,
                       buyer_payment_status, buyer_payment_processor, phones)
                   VALUES (%s,'hubspot_transaction',%s,%s,%s,%s,%s,%s,%s,%s,%s,ARRAY[]::text[])
                   ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status""",
                (f"txn:{tid}", tid, deal_id, status, status == "Pre-Transaction",
                 amount, created, paid, "succeeded" if paid else "not_initiated", processor),
            )
            counts["transactions"] += 1

        # HubSpot-logged SMS: threaded per transaction via the CRM association.
        by_txn: dict[str, list] = {}
        for cid, tid, direction, days_ago, body in HS_COMMUNICATIONS:
            cur.execute(
                """INSERT INTO hubspot_communications (hs_communication_id, channel_type,
                       direction, message, status, transaction_ids, occurred_at, properties)
                   VALUES (%s,'SMS',%s,%s,'Received',%s,%s,'{}')
                   ON CONFLICT (hs_communication_id) DO NOTHING""",
                (cid, direction, body, [tid], NOW - timedelta(days=days_ago)),
            )
            by_txn.setdefault(tid, []).append((direction, days_ago, body))
            counts["hs_comms"] += 1

        for tid, items in by_txn.items():
            items.sort(key=lambda x: -x[1])
            rendered = "\n".join(
                f"[{(NOW - timedelta(days=d)):%Y-%m-%d %H:%M}] "
                f"{'AGENT' if dr == 'outbound' else 'CUSTOMER'}: {b}"
                for dr, d, b in items
            )
            start = NOW - timedelta(days=items[0][1])
            thread_id = f"hs-{tid[:12]}-{start:%Y%m%d-%H%M}"
            cur.execute(
                """INSERT INTO sms_threads (id, e164, started_at, ended_at, message_count,
                       full_text, redacted_text, source, hs_transaction_id)
                   VALUES (%s,NULL,%s,%s,%s,%s,%s,'hubspot',%s)
                   ON CONFLICT (id) DO UPDATE SET redacted_text = EXCLUDED.redacted_text""",
                (thread_id, start, NOW - timedelta(days=items[-1][1]), len(items),
                 rendered, redact(rendered, known_names=names).text, tid),
            )

        for i, (phone, direction, mins_ago, body) in enumerate(SMS):
            cur.execute(
                """INSERT INTO messages (id, direction, raw_digits, e164, body, status,
                       agent_name, sent_at, source, raw)
                   VALUES (%s,%s,%s,%s,%s,'delivered',%s,%s,'demo','{}')
                   ON CONFLICT (id) DO NOTHING""",
                (f"demo-sms-{i}", direction, phone, to_e164(phone), body,
                 "Dana Whitfield" if direction == "outbound" else None,
                 NOW - timedelta(minutes=mins_ago)),
            )
            counts["messages"] += 1
    return counts


@click.command()
@click.option("--reset", is_flag=True, help="Clear all data before seeding.")
def main(reset: bool) -> None:
    setup_logging()
    if reset:
        with connect() as conn, conn.cursor() as cur:
            # Derive the table list rather than hand-maintaining one. A literal
            # list silently goes stale the moment a migration adds a table, which
            # leaves --reset partially resetting and produces confusing drift.
            cur.execute(
                """SELECT tablename FROM pg_tables
                   WHERE schemaname = 'public' AND tablename <> 'schema_migrations'"""
            )
            tables = [r["tablename"] for r in cur.fetchall()]
            cur.execute(
                f"TRUNCATE {', '.join(f'public.{t}' for t in tables)} CASCADE"
            )
        log.info("cleared existing data")
    log.info("seeded: %s", seed())


if __name__ == "__main__":
    main()
