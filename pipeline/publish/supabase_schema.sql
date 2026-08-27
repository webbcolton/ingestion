-- Schema for the SHARED Supabase project. Redacted data only.
--
-- Deliberately narrow: no phone numbers, emails, names, VINs, raw transcripts,
-- or message bodies. Everything here is safe to expose to a hosted dashboard.
-- Give v0 this file — it generates a far better UI against a real schema than
-- against a prose description.

create table if not exists insights (
    id                  uuid primary key,
    transaction_ref     text not null,          -- opaque; not a HubSpot deal id
    occurred_at         timestamptz not null,
    party               text,                   -- buyer | seller | dealer | both | unclear
    surface             text,                   -- ebay_flow | caramel_flow | both | neither
    sub_surface         text,
    themes              text[],
    severity            text,
    confidence          numeric,
    issue_summary       text,
    transaction_summary text,
    verbatims           jsonb,                  -- [{redacted_quote, speaker}]
    automation_type     text,
    automation_description text,
    automation_trigger  text,
    proposed_comms      text,
    -- transaction context, from the CRM
    transaction_status  text,      -- Pre-Transaction | Active | Inactive | Completed
    is_pre_transaction  boolean,
    duration_days       numeric,    -- buyer_first_paid_date - transaction_created_timestamp
    payment_processor   text,       -- wire | clerq | cashiers_check | zelle
    amount_bucket       text,                   -- bucketed, not exact, to limit re-identification
    taxonomy_version    text,
    published_at        timestamptz not null default now()
);
create index if not exists insights_occurred_idx on insights (occurred_at desc);
create index if not exists insights_surface_idx  on insights (surface, party);
create index if not exists insights_themes_idx   on insights using gin (themes);

create table if not exists recurring_issues (
    id            uuid primary key,
    theme         text not null,
    period_start  date not null,
    period_end    date not null,
    surface       text,
    party         text,
    occurrences   integer not null, -- retained for compatibility; equals affected_transactions
    affected_transactions integer not null,
    confirmed_transactions integer not null,
    amount_known_transactions integer not null,
    affected_vehicle_value_rounded numeric, -- nearest $10k; null for groups under 3
    prev_occurrences integer,
    trend         numeric,
    avg_severity  numeric,
    example_refs  text[],
    published_at  timestamptz not null default now()
);
alter table recurring_issues
    add column if not exists affected_transactions integer not null default 0;
alter table recurring_issues
    add column if not exists confirmed_transactions integer not null default 0;
alter table recurring_issues
    add column if not exists amount_known_transactions integer not null default 0;
alter table recurring_issues
    add column if not exists affected_vehicle_value_rounded numeric;

create table if not exists automation_opportunities (
    id                uuid primary key,
    automation_type   text not null,
    title             text not null,
    problem_statement text,
    proposed_comms    text,
    trigger_condition text,
    surface           text,
    party             text,
    occurrences       integer not null,
    avg_severity      numeric,
    impact_score      numeric,
    example_refs      text[],
    example_verbatims jsonb,
    published_at      timestamptz not null default now()
);

create table if not exists themes (
    id          text primary key,
    label       text,
    description text,
    surface     text,
    sub_surface text
);

-- RLS on, read-only for the dashboard's anon key. The pipeline writes with the
-- service key, which bypasses RLS.
alter table insights                 enable row level security;
alter table recurring_issues         enable row level security;
alter table automation_opportunities enable row level security;
alter table themes                   enable row level security;

do $$
begin
  if not exists (select 1 from pg_policies where tablename = 'insights' and policyname = 'anon_read') then
    create policy anon_read on insights                 for select using (true);
    create policy anon_read on recurring_issues         for select using (true);
    create policy anon_read on automation_opportunities for select using (true);
    create policy anon_read on themes                   for select using (true);
  end if;
end $$;
