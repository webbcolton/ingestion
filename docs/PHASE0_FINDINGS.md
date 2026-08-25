# Phase 0 discovery — findings

Run against HubSpot portal 8307521 on 2026-08-25. The probe ended early when the
HubSpot token expired; what remains open is listed at the bottom.

## The headline: SMS is not in HubSpot

**There is no `COMMUNICATION` object in this portal.** The full object-type
listing contains no SMS/messaging object at all, and the two places SMS content
could plausibly hide do not contain it:

| Object | Total | What's actually in it |
|---|---|---|
| `NOTE` | 1,146 | Human CRM notes ("Seller doesn't use SP, reaching out to buyer", "2010 Toyota Yaris") and Integrity Warranty form submissions. A full-text search for "SMS" returns **one** record — an agent writing *"LVM and SMS for initial outreach on 6/17"*, i.e. a note *about* a text, not the text. |
| `CALL` | 133,796 | Aircall-sourced metadata stubs. No message content. |

**Conclusion: HubSpot cannot backfill SMS history.** The combined
HubSpot-plus-export approach you hoped for does not work, because neither half
has the message bodies. The webhook is the only source, and it only captures
forward.

This makes standing up the listener the highest-value thing you can do today —
roughly **840 messages/day** at your volume, unrecoverable once missed.

## The find: HubSpot gives an exact Aircall→deal join

All 133,796 call engagements come from the Aircall integration
(`hs_call_source: INTEGRATIONS_PLATFORM`) and embed the **Aircall call ID** in
the body:

```html
<div id="aircall-call-id"><span><strong>Call ID:</strong> 4082235053</span></div>
<div id="aircall-missed-call-reason"><strong>Missed Call Reason:</strong> Nobody was available</div>
```

Each engagement is associated with its deal and contacts. That is an **identity
mapping** from an Aircall call to a CRM record — strictly better than the phone +
time-window heuristic the plan originally specified, and it resolves the case
that heuristic genuinely cannot: a repeat customer whose number matches several
deals.

Implemented as `pipeline/ingest/hubspot_calls.py`, and wired into the resolver as
match method `hubspot_call_link` at confidence 1.0, ahead of all phone matching.

**What these engagements do not have:** recording URLs and transcripts are both
empty. Audio still comes from the Aircall API, and transcription is still ours to
run. No change to the ElevenLabs plan.

## Correction: `transaction_type` is not the pre-transaction flag

The plan assumed it was. It is not — it is the product tier:

| Value | Deals |
|---|---|
| Unassigned | 27,181 |
| full | 2,543 |
| lite | 1,839 |
| c2c oppt | 116 |
| full c2c oppt | 39 |
| lite c2c oppt | 33 |
| ~30 random hash values (`3nxqgptbkpywa79k827kbr`, …) | 1 each |

Had this shipped as written, every `is_pre_transaction` value would have been
silently wrong. Per your correction, the real mapping is:

- **Pre-transaction / active / inactive** → the *Transaction Status – Caramel*
  property.
- **Completion** → the **buyer paid date** being set. Notably *not* `closedate`,
  which is a sales-pipeline field that moves for unrelated reasons; deriving
  duration from it would produce confidently wrong numbers.

Both are now resolved at runtime from candidate name lists, with
`--discover` reporting what actually exists. Worth noting separately: those ~30
junk `transaction_type` values are a small data-quality problem in the CRM,
unrelated to this pipeline.

## Also found

- **`p8307521_transactions` is a custom object**, alongside `p8307521_opportunities`,
  `p8307521_cases`, `p8307521_financing`, `p8307521_ebay_seller`, `p8307521_contract`,
  and `p8307521_concierge_leads`. All currently read-blocked
  (`REQUIRES_REAUTHORIZATION`). If the real transaction record lives there rather
  than on `DEAL`, the sync should point at it — worth checking before the backfill.
- **HubSpot's "Customer conversation data" AI setting is disabled**, which blocks
  SQL-level access to call objects. It did not block the record search used here,
  and it does not affect a private-app token, so it is not a blocker for the
  pipeline.

## Still open

1. **Exact internal names** for the Caramel status and buyer-paid-date properties
   — `python -m pipeline.ingest.hubspot --discover` resolves these once you have a
   token.
2. **Whether `p8307521_transactions` is the real transaction record**, and whether
   it should replace `DEAL` as the join target.
3. **How far back Aircall recordings actually go** — the ~6-month retention is
   documented, but the true horizon needs an API call.
