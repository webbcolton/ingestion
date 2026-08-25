-- Labeling output, taxonomy, gold labels, and aggregation.

-- Pass 1: cheap triage over every call and SMS thread. `is_substantive` is the
-- gate that separates generic outreach from real product signal; everything
-- downstream filters on it.
CREATE TABLE IF NOT EXISTS triage (
    comm_type         text NOT NULL CHECK (comm_type IN ('call','sms_thread')),
    comm_id           text NOT NULL,
    is_substantive    boolean NOT NULL,
    interaction_class text NOT NULL,
    party_hint        text,
    surface_hint      text,
    one_line          text,
    confidence        numeric,
    model             text,
    prompt_version    text,
    created_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (comm_type, comm_id)
);
CREATE INDEX IF NOT EXISTS triage_substantive_idx
    ON triage (interaction_class) WHERE is_substantive;

-- Pass 2: deep analysis, one row per transaction.
CREATE TABLE IF NOT EXISTS insights (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id      text NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
    interaction_class   text,
    is_substantive      boolean NOT NULL DEFAULT true,
    party               text,      -- buyer | seller | dealer | both | unclear
    surface             text,      -- ebay_flow | caramel_flow | both | neither
    sub_surface         text,      -- view_item | m2m | deposit | identity | title | ...
    themes              text[],
    issue_summary       text,
    transaction_summary text,
    verbatims           jsonb,     -- [{redacted_quote, source_id, speaker, timestamp}]
    automation          jsonb,     -- {type, description, trigger, proposed_comms, confidence}
    severity            text,
    confidence          numeric,
    model               text,
    prompt_version      text,
    taxonomy_version    text,
    embedding           vector(1536),
    cluster_id          integer,
    occurred_at         timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    UNIQUE (transaction_id, prompt_version, taxonomy_version)
);
CREATE INDEX IF NOT EXISTS insights_occurred_idx ON insights (occurred_at DESC);
CREATE INDEX IF NOT EXISTS insights_surface_idx  ON insights (surface, party);
CREATE INDEX IF NOT EXISTS insights_themes_idx   ON insights USING gin (themes);

-- Your hand-labels. The ground truth the eval harness scores against.
CREATE TABLE IF NOT EXISTS gold_labels (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    unit_type      text NOT NULL CHECK (unit_type IN ('call','sms_thread','transaction')),
    unit_id        text NOT NULL,
    is_substantive boolean,
    interaction_class text,
    party          text,
    surface        text,
    sub_surface    text,
    themes         text[],
    notes          text,           -- why you labeled it this way; feeds few-shot examples
    labeled_by     text,
    labeled_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (unit_type, unit_id)
);

-- Eval runs, so prompt/taxonomy changes are measurable rather than vibes.
CREATE TABLE IF NOT EXISTS eval_runs (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    prompt_version   text,
    taxonomy_version text,
    model            text,
    n_units          integer,
    scores           jsonb,       -- per-field accuracy, per-theme P/R, confusion matrix
    created_at       timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------- aggregation
CREATE TABLE IF NOT EXISTS recurring_issues (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    theme          text NOT NULL,
    period_start   date NOT NULL,
    period_end     date NOT NULL,
    surface        text,
    party          text,
    occurrences    integer NOT NULL,
    prev_occurrences integer,
    trend          numeric,
    avg_severity   numeric,
    example_transaction_ids text[],
    computed_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (theme, period_start, period_end, surface, party)
);

CREATE TABLE IF NOT EXISTS automation_opportunities (
    id                 uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    automation_type    text NOT NULL,
    title              text NOT NULL,
    problem_statement  text,
    proposed_comms     text,
    trigger_condition  text,
    surface            text,
    party              text,
    occurrences        integer NOT NULL,
    avg_severity       numeric,
    impact_score       numeric,
    example_transaction_ids text[],
    example_verbatims  jsonb,
    computed_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS automation_opps_score_idx
    ON automation_opportunities (impact_score DESC);

-- Emergent clusters: themes the taxonomy does not yet name. These are the
-- candidates you promote into taxonomy.yaml.
CREATE TABLE IF NOT EXISTS emergent_clusters (
    cluster_id     integer PRIMARY KEY,
    label          text,
    keywords       text[],
    size           integer,
    centroid       vector(1536),
    sample_transaction_ids text[],
    matched_theme  text,          -- null = genuinely new
    computed_at    timestamptz NOT NULL DEFAULT now()
);
