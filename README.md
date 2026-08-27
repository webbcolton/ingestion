# Aircall Conversation Insights

Turns Aircall call recordings and text messages into product insight: recurring
issues, buyer-vs-seller attribution, eBay-flow-vs-Caramel-flow attribution, and
ranked automation opportunities — each backed by redacted verbatim evidence.

Conversations are consolidated **per transaction**, not per contact. One
transaction routinely spans several calls and dozens of texts across two parties,
and analyzing each contact separately is what makes conversation analytics
useless for product work.

## Two things to know before you start

**1. Aircall has no historical SMS endpoint — but HubSpot logs SMS bodies.**
Aircall itself delivers messages only by webhook, from the moment you subscribe.
HubSpot stores them as `COMMUNICATION` objects ("Logged SMS") with the full body
and a direct transaction association, which makes a backfill possible. Confirm the
depth before relying on it:

```bash
python -m pipeline.ingest.hubspot_communications --probe
```

Compare the implied monthly rate against your ~25,290/month. A close match means a
full backfill; a large shortfall means HubSpot logs only some texts and the
webhook covers the rest. Either way the webhook is what captures messages in real
time, so start it early:

```bash
make db-up migrate
make webhook                       # then expose it:
cloudflared tunnel --url http://localhost:8080
```

Point an Aircall webhook at `<tunnel>/aircall/webhook` subscribed to
`message.received`, `message.sent`, `call.ended`. Calls backfill fine over REST;
messages do not.

**2. Recording URLs expire in ~10 minutes.** The backfill downloads audio in the
same pass that lists each call. There is no "fetch it later" path, and Aircall
only retains ~6 months of recordings.

## Quick start

```bash
make venv db-up migrate
make demo          # full pipeline on fixtures, stub model, no API keys, no spend
make test
```

`make demo` exercises every stage and prints real output. Use it to see the shape
of the system before wiring credentials.

## Running for real

Copy `.env.example` to `.env` and fill in credentials, then:

```bash
make backfill      # historical calls + recordings + transcription
make pipeline      # incremental run
make publish       # push the redacted result after installing the Supabase schema
```

## Pipeline stages

| Stage | Command | What it does |
|---|---|---|
| Calls | `pipeline.ingest.calls` | Backfills call metadata; downloads recordings inline; checkpoints per window so an interrupted run resumes |
| Webhook | `pipeline.ingest.webhook` | The only source of SMS. Persists raw payloads before parsing, so a projection bug never costs a message |
| HubSpot | `pipeline.ingest.hubspot` | Deals and contacts |
| Transactions | `pipeline.ingest.hubspot_transactions` | The Caramel transaction record — status, pre-transaction flag, buyer paid date, payment processor |
| Communications | `pipeline.ingest.hubspot_communications` | Logged SMS bodies, associated straight to transactions |
| Threading | `pipeline.ingest.threading` | Groups messages into conversations (~25k messages → ~3.2k threads) |
| Transcription | `pipeline.transcribe.scribe` | ElevenLabs Scribe v2, diarized. Skips calls <30s unless voicemail |
| Redaction | `pipeline.privacy.redact` | Two-layer PII masking with semantic placeholders |
| HubSpot calls | `pipeline.ingest.hubspot_calls` | Exact Aircall-call-id → deal mapping from the integration's engagements |
| Resolution | `pipeline.resolve.transactions` | Stated CRM associations first, phone inference only as fallback |
| Labeling | `pipeline.label.run` | Two-pass: cheap triage on everything, deep analysis on what carries signal |
| Aggregation | `pipeline.analyze.aggregate` | Recurring issues with trend; ranked automation opportunities |
| Publish | `pipeline.publish.to_supabase` | Redacted-only push for the hosted dashboard |

## Privacy model

Local Postgres is the system of record and the only place PII lives.

- `full_text` (raw transcripts, message bodies) **never** leaves the local DB.
- `redacted_text` is what reaches the labeling model and Supabase.
- Semantic placeholders (`[NAME]`, `[VIN]`, `[PHONE]`) keep verbatims readable as
  evidence — *"the [VIN] you sent doesn't match my paperwork"* still works;
  `the ***** you sent` does not.
- Money and elapsed time are deliberately **not** redacted. "$2,000 deposit,
  three weeks" is the substance of the complaint.
- `publish/` re-scans every string it is about to send and refuses on a hit. That
  gate is a deny-list on purpose: it still holds after someone adds a column.

Honest boundary: raw audio goes to ElevenLabs for transcription, so this is not a
claim that no PII ever leaves the machine. It is what keeps PII out of the stored
cloud dataset and out of the labeling provider.

## Calibrating the model

This is where the time goes, and it is the difference between output you trust
and output you skim.

```bash
make calibrate                                              # stratified sample
$EDITOR data/exports/review_sample.jsonl                    # fill in gold_* fields
.venv/bin/python -m pipeline.label.sample load data/exports/review_sample.jsonl
make evaluate                                               # score + confusion matrix
```

Then edit `pipeline/taxonomy/taxonomy.yaml` — sharpen a description, add a
negative example — and re-run. The prompt is generated from that file, so the
change takes effect immediately and the eval tells you whether it helped.

**Gate before backfilling: ≥85% on `is_substantive` and `surface`.** Everything
downstream filters on those two, so errors there contaminate every theme, trend,
and opportunity. `insights.taxonomy_version` and `prompt_version` record which
version produced each row, so you can tell a real trend from a prompt artifact.

## Model providers

`MODEL_PROVIDER` selects the backend; prompts, schema, and validation are identical.

- `stub` — deterministic, offline. Powers `make demo` and the tests.
- `cursor` — `cursor-agent -p --output-format json`. Works with your Cursor
  subscription today.
- `openai` — direct GPT-5.6 Sol.

A caveat worth knowing: `cursor-agent` is an agentic coding CLI, not an inference
endpoint. Every invocation spawns an agent loop with seconds of process overhead,
no prompt caching, and no structured-output guarantee. It is well suited to the
calibration loop (tens to hundreds of items) and poorly suited to ~6,000
items/month. **Calibrate on `cursor`, switch to `openai` for the backfill.**

## Cost

| | Monthly | 6-month backfill |
|---|---|---|
| Scribe v2 (403 audio hrs @ $0.22) | ~$89 | ~$530 |
| Labeling (GPT-5.6 Sol, two-pass) | ~$87 | ~$520 |
| **Total** | **~$180** | **~$1,050** |

Threading SMS before triage is what keeps this bounded — triaging 25,290 raw
messages would cost ~$233/month instead of ~$30.

## Running locally

See [`docs/LOCAL_SETUP.md`](docs/LOCAL_SETUP.md) — clone, `make venv db-up migrate`,
then `make demo` to verify the whole pipeline before adding any credentials.

## Dashboard

See [`docs/DASHBOARD_SPEC.md`](docs/DASHBOARD_SPEC.md). Build the Supabase schema
and publish a sample **first**, then point v0 at the live schema — it generates
substantially better output against real tables than against a prose description.
