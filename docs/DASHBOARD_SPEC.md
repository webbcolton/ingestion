# Dashboard spec (for v0)

Hand v0 three things, in this order. It generates far better output against a
live schema than against prose:

1. `pipeline/publish/supabase_schema.sql` — the tables
2. `data/exports/supabase_payload.json` — real (redacted) sample rows, from
   `make demo`
3. This document

Connect the Supabase integration in v0 so it reads the real schema directly.

## Data contract

All data is already redacted. Verbatims contain placeholders like `[NAME]`,
`[VIN]`, `[PHONE]` — render them as-is; they are meaningful to the reader.

| Table | Grain | Use for |
|---|---|---|
| `insights` | one row per transaction | detail views, filtering, verbatim evidence |
| `recurring_issues` | theme × period × surface × party | the overview trend view |
| `automation_opportunities` | ranked opportunity | the automation view |
| `themes` | reference | filter labels and descriptions |

## Global filters

Persist in the URL so a filtered view is shareable.

- **Date range** — on `insights.occurred_at` (when the conversation happened, not
  when the deal was created). Presets: 7d / 30d / 90d / custom.
- **Theme** — multi-select from `themes`.
- **Surface** — `ebay_flow` · `caramel_flow` · `both` · `neither`; when a single
  surface is picked, reveal a sub-surface filter.
- **Party** — `buyer` · `seller` · `dealer` · `both` · `unclear`.
- **Transaction status** — `Pre-Transaction` · `Active` · `Inactive` · `Completed`.
- **Payment processor** — `wire` · `clerq` · `cashiers_check` · `zelle`. Worth a
  filter of its own: payment-method-specific friction is exactly the kind of
  pattern this dashboard exists to surface.
- **Pre-transaction** — tri-state: any / yes / no.
- **Severity** — `blocking` · `high` · `medium` · `low`.

## Views

### 1. Overview
- KPI row: substantive conversations, distinct transactions affected, blocking
  issues, affected vehicle value, median transaction duration (days).
- Trend: stacked area of occurrences by theme over time.
- **Top recurring issues** table: theme, surface, party, distinct affected
  transactions, confirmed transactions, affected vehicle value, value coverage, trend arrow
  (`recurring_issues.trend`, a signed ratio vs the prior period), avg severity.
  Row click → Issue detail.
- Split bars: eBay flow vs Caramel flow, and buyer vs seller.

### 2. Issue detail
- Header: theme, surface → sub-surface, affected transaction count, affected
  vehicle value, value coverage, trend.
- **Verbatim evidence** — the most important element on the page. Quote cards
  showing `redacted_quote` with the speaker label. These are validated to appear
  verbatim in the source, so present them as real quotes.
- Affected transactions table: `transaction_ref`, status, pre-transaction,
  duration days, amount bucket, severity.
- Both summaries per transaction: `transaction_summary` (what happened overall)
  and `issue_summary` (the specific friction).

### 3. Automation opportunities
Ranked by `impact_score` (occurrences × severity × confidence).
- Card per opportunity: title, type badge, occurrences, impact score.
- Expanded: `problem_statement`, `trigger_condition`, and `proposed_comms`
  rendered as a draft message — this is the concrete deliverable a PM acts on.
- Supporting verbatims from `example_verbatims`.

### 4. Ask (natural language)
A single input over the redacted dataset, with a hybrid backend:

- **Quantitative** ("how many buyer title issues in July") → text-to-SQL against
  a read-only Postgres role restricted to the four tables above. **Show the
  generated SQL** next to the answer — an unexpected number must be debuggable,
  not mysterious.
- **Qualitative** ("what are sellers saying about deposits") → semantic search
  over `issue_summary`, then synthesis with citations back to `transaction_ref`.

Guardrails: read-only role, statement timeout, `LIMIT` injected, table allow-list.
Never send raw user text into SQL without the model producing a parameterized
query, and never expose the service key to the browser — the route handler runs
server-side.

## Design notes

- Trend arrows need a neutral state; with one period of history `trend` is null.
  Render "—", not "0%".
- `duration_days` is null for transactions that never completed. That is
  meaningful (still open), not missing data — label it "in progress".
- Empty states matter here: a filter combination with no results is common and
  should say which filter to relax.
- Severity is ordinal — use a sequential ramp, not categorical colors.
- “Affected vehicle value” is the sum of authoritative `vehicle_price` for
  distinct transactions carrying the issue. It measures value exposed to the
  issue, not GMV proven lost because of it. Show coverage as
  `amount_known_transactions / affected_transactions`.
- “Confirmed transactions” is the conservative subset with at least one
  HubSpot-asserted SMS association or exact Aircall-to-HubSpot call link. Show
  it alongside the broader affected count so inferred associations never look
  like ground truth.
- Shared Supabase data rounds affected vehicle value to the nearest $10k and
  suppresses groups with fewer than three known values. Exact totals stay local.
