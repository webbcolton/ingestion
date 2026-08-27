# Running this on your machine

Everything here is designed to run locally — the cloud session was only used to
build it. Local is the intended home: the database holds customer PII and should
not live anywhere else.

## 1. Prerequisites

- **Docker Desktop** (for Postgres) — or a local Postgres 16+ with the `pgvector`
  extension if you already run one.
- **Python 3.11+** — `python3 --version`
- **`cloudflared`** for exposing the webhook — `brew install cloudflared`

## 2. Clone and install

```bash
git clone https://github.com/webbcolton/ingestion.git
cd ingestion
git checkout claude/aircall-insights-dashboard-y2t9q5

make venv          # creates .venv and installs dependencies
make db-up         # starts Postgres in Docker
make migrate       # applies the schema
```

> **"Cache entry deserialization failed" during `make venv`?** Harmless. The step
> upgrades pip inside the venv, and the newer pip cannot read cache entries written
> by your older system pip, so it re-downloads instead. The install still completes
> and the warnings stop on the next run. To silence it now:
> `.venv/bin/pip cache purge`.

## 3. Confirm it works before touching credentials

```bash
make demo          # seeds fixtures, runs every stage, prints real output
make test          # 28 tests
```

Run these in order — `make test` needs a seeded database, and 10 of the 42 tests
skip with a clear message if you run it before `make demo`.

`make demo` uses the stub model provider — no API keys, no network, no spend. If
this prints insights, the whole pipeline is wired correctly and anything that
fails later is a credential or data problem, not a code problem.

## 4. Credentials

```bash
cp .env.example .env
```

| Variable | Where to get it |
|---|---|
| `AIRCALL_API_ID` / `AIRCALL_API_TOKEN` | Aircall Dashboard → Integrations → API Keys |
| `AIRCALL_WEBHOOK_TOKEN` | Any random string; set the same value on the webhook subscription |
| `HUBSPOT_ACCESS_TOKEN` | HubSpot → Settings → Integrations → **Service Keys**. Scopes below |
| `ELEVENLABS_API_KEY` | ElevenLabs → Profile → API Keys |
| `MODEL_PROVIDER` | `cursor` while calibrating, `openai` for the backfill |

### HubSpot credential and scopes (all read-only)

Create a **Service Key** (Settings → Integrations → Service Keys). HubSpot
recommends these over private apps for system-to-system integrations. A legacy
private app token works identically if your portal doesn't offer service keys —
both are sent as `Authorization: Bearer <token>`, so no code changes either way.

| Scope | Needed for |
|---|---|
| `crm.objects.contacts.read` | Contacts, associations, **and call engagements** |
| `crm.objects.deals.read` | Deals |
| `crm.schemas.deals.read` | Property discovery |
| `crm.objects.custom.read` · `crm.schemas.custom.read` | `p8307521_transactions` |
| `sales-email-read` | `communications` — the logged SMS bodies |

> **There is no `crm.objects.calls.read` in most portals.** That is expected, not a
> misconfiguration — call engagements are gated by `crm.objects.contacts.read`.
>
> **If a scope you expect is missing from the picker:** a service key can only be
> granted scopes the creating user already has. Check your own permissions before
> assuming the portal lacks the scope.
>
> **Service keys don't support webhook subscriptions.** That does not affect this
> project — the SMS listener receives *Aircall* webhooks, not HubSpot ones.

## 5. Start the SMS webhook first

This is the one genuinely time-sensitive step. Aircall cannot return historical
messages, so every day the listener is down is permanently lost data — about
**840 messages a day** at your volume.

Terminal 1:
```bash
make webhook
```

Terminal 2:
```bash
cloudflared tunnel --url http://localhost:8080
```

Copy the `https://….trycloudflare.com` URL it prints. In Aircall → Integrations →
Webhooks, create a webhook pointing at `<that URL>/aircall/webhook`, subscribed to:

- `message.received`
- `message.sent`
- `call.ended`

Verify:
```bash
curl localhost:8080/health          # then send a test SMS to an Aircall number
```

> The free `trycloudflare.com` URL changes on restart. For anything beyond a
> trial, use a named tunnel (`cloudflared tunnel create aircall-webhook`) so the
> URL is stable and you are not silently dropping messages after a reboot.

## 6. Probe the SMS backfill

This is the one open question that changes scope. Run it before the full backfill:

```bash
.venv/bin/python -m pipeline.ingest.hubspot_communications --probe
```

It reports volume, date range, body-population rate, and how many records carry a
transaction association — without writing anything. Compare the implied monthly
rate against your known ~25,290/month to tell a full backfill from a partial one.

### Review missing SMS associations

After syncing transactions and communications, generate a review-first report:

```bash
make association-report
```

This refreshes only the required contacts, matches authoritative buyer/seller
phones, and writes both `data/exports/sms_association_review.csv` (for Numbers
or Excel) and a machine-readable `.jsonl` copy. It does not change HubSpot. It
proposes a match only when exactly one transaction window fits; overlapping
and nearest-date candidates remain ambiguous or unresolved.

Applying associations is intentionally separate. Set `review_decision` to
`approve` on reviewed rows (and select `approved_transaction_id` for an
ambiguous row), then run:

```bash
.venv/bin/python -m hubspot_workflows.backfill_sms_associations apply \
  data/exports/sms_association_review.csv
```

Only explicitly approved rows are written.

## 7. Backfill

```bash
.venv/bin/python -m pipeline.ingest.hubspot                 # deals + contacts
.venv/bin/python -m pipeline.ingest.hubspot_transactions   # the Caramel transaction record
.venv/bin/python -m pipeline.ingest.hubspot_communications # logged SMS bodies
.venv/bin/python -m pipeline.ingest.hubspot_calls          # the exact Aircall<->CRM link
.venv/bin/python -m pipeline.ingest.calls --days 180  # calls + recordings (~6 mo max)
.venv/bin/python -m pipeline.transcribe.scribe --dry-run   # shows cost before spending
.venv/bin/python -m pipeline.transcribe.scribe
.venv/bin/python -m pipeline.resolve.transactions
```

Start with `--days 7` to sanity-check the shape of real data before committing to
the full ~$530 transcription run.

Every stage is resumable. If a backfill dies, re-run the same command — it skips
completed windows via `work_state`.

## 8. Calibrate, then label

```bash
make calibrate                                     # stratified sample
$EDITOR data/exports/review_sample.jsonl           # fill in gold_* fields
.venv/bin/python -m pipeline.label.sample load data/exports/review_sample.jsonl
make evaluate                                      # accuracy + confusion matrix
```

Iterate on `pipeline/taxonomy/taxonomy.yaml` until the eval gate passes (≥85% on
`is_substantive` and `surface`), then run the labeling passes for real.

## Notes

- **Disk**: 403 audio hours/month is roughly 15–25 GB/month of MP3. Budget ~150 GB
  for a 6-month backfill, and decide a retention policy before you accumulate it.
- **`.env`, `data/recordings/`, and `data/exports/` are gitignored.** Keep it that
  way — they hold customer audio and PII.
- **Backups**: the local Postgres is the system of record and Docker volumes are
  easy to destroy accidentally. `pg_dump` somewhere safe once you have real data.
