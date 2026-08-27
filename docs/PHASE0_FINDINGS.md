# Phase 0 discovery — findings

Portal 8307521. Revised 2026-08-25 after an initial pass reached a wrong
conclusion; the correction is documented first because the original was acted on.

## Correction: SMS *is* in HubSpot

**The first version of this document said SMS was not recoverable from HubSpot.
That was wrong.**

The error: three probes were run — a schema search for a `COMMUNICATION` object,
a scan of `NOTE` bodies, and a check of the Conversations inbox — and all three
came back negative. But the first probe was negative for the wrong reason.
Querying the type directly returns:

```
Requested object type is not supported
```

That is the **MCP connector** refusing the object type, not HubSpot reporting
absence. The connector's object surface was mistaken for the portal's contents.

What actually exists: `COMMUNICATION` objects (`0-18`), rendered in the HubSpot UI
as **"Logged SMS"**, carrying the full message body:

```
SMS Received from <customer> on <agent>
Message: Gavin, I'm ready to make the payment. Can you get Randy and the
         seller on a conference call to figure out where the difficulties remain?
Status: Received
```

Each is associated with **both a Contact and a Caramel transaction**.

Two consequences:

1. **SMS history is very likely backfillable.** Aircall has no historical message
   endpoint, but HubSpot does hold the bodies. This reduces — though does not
   eliminate — the urgency of the webhook, which was previously described as the
   only source at "~5,900 messages lost per week". That figure was built on the
   wrong premise.
2. **SMS needs no phone matching.** The transaction association is stated on the
   record.

The pipeline reads the REST API with a service key (or legacy private app
token), which has no such type restriction. Required scope: `sales-email-read`.

**Still to confirm:** whether HubSpot logs *all* texts or only some. Run
`python -m pipeline.ingest.hubspot_communications --probe` and compare the implied
monthly rate against the known ~25,290/month. A close match means a full backfill;
a large shortfall means HubSpot captures only part and the webhook remains
essential for the rest.

## Correction: `p8307521_transactions` is the transaction, not `DEAL`

Per its own description:

> "This is the transaction record for individual Caramel/Secure Purchase
> transactions. This is associated to tickets, contacts, sellers, and deals."

The original model keyed transactions on `DEAL`, which is a sales-pipeline artifact
sitting alongside the real record. Now corrected: `transactions.source =
'hubspot_transaction'`, keyed `txn:<caramel id>`.

Confirmed property names (previously guessed, and guessed wrong):

| Concept | Property | Values / meaning |
|---|---|---|
| Lifecycle / pre-transaction | `transaction_status_caramel` | `pre-transaction` · `active` · `inactive` · `completed` (`transaction_status` is currently empty) |
| Completion | `buyer_first_paid_date` | "when the buyer first paid (GMV recognition)" |
| True start | `transaction_created_timestamp` | "when transaction was created in Caramel's system" |
| Payment | `buyer_payment_status`, `buyer_payment_processor` | `not_initiated`/`pending`/`succeeded`; `wire`/`clerq`/`cashiers_check`/`zelle` |

Duration = `buyer_first_paid_date` − `transaction_created_timestamp`. HubSpot's
`closedate` is deliberately unused: it moves for sales-pipeline reasons unrelated
to payment, so durations derived from it would be confidently wrong.

`transaction_type` is **not** a lifecycle field — it is the product tier
(`full` 2,543 · `lite` 1,839 · `c2c oppt` 116 · `Unassigned` 27,181). An earlier
version of this pipeline used it as the pre-transaction flag, which would have
made every such value wrong.

Related: the ~30 apparent junk values in `transaction_type`
(`3nxqgptbkpywa79k827kbr`, …) share the exact 22-character format of a Caramel
transaction id. They are transaction IDs written into the wrong field — a small
CRM data-quality issue, not corruption.

## Confirmed: an exact Aircall→CRM join for calls

All **133,796** call engagements come from the Aircall integration
(`hs_call_source: INTEGRATIONS_PLATFORM`) and embed the Aircall call id:

```html
<div id="aircall-call-id"><span><strong>Call ID:</strong> 4082235053</span></div>
```

Implemented in `pipeline/ingest/hubspot_calls.py`; used by the resolver as
`hubspot_call_link` at confidence 1.0.

These engagements carry **no** recording URLs and no transcripts, so audio still
comes from the Aircall API and transcription remains ours to run (ElevenLabs
Scribe v2). That part of the plan is unchanged.

## Resolution precedence, as built

1. `crm_association` (1.0) — HubSpot states the transaction. Primary path for SMS.
2. `hubspot_call_link` (1.0) — Aircall id → HubSpot call → transaction.
3. `deal_contact_phone` (0.6–0.95) — phone → contact → deal, time-window scored.
4. `time_window` (0.25–0.75) → 5. `pseudo` (0.3).

The first two are stated facts; the rest are inference. The resolver reports what
share came from each, so the ratio is visible rather than assumed.

## Other

- **Conversations inbox** holds Email channels only (`support@`, `support-1@`) —
  no SMS channel. Thread *content* currently returns HubSpot internal server
  errors, consistent with the disabled "Customer conversation data" AI setting.
  These support inboxes are a possible third input alongside calls and SMS, still
  unsized.
- **"Customer conversation data" AI setting is disabled**, blocking SQL-level
  access to call objects and conversation content. Does not affect a service key
  or private app token.

## Still open

1. **SMS completeness** — the `--probe` run above.
2. **Support-email volume** — gated on the AI setting.
3. **Aircall recording horizon** — ~6 months documented; needs an API call to confirm.
