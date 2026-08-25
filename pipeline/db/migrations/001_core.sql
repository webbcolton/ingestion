-- Core ingestion tables. Everything here may contain PII and stays local.

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- ---------------------------------------------------------------- raw capture
-- Webhook payloads land here FIRST, before projection into typed tables, so a
-- parsing bug never loses data. SMS has no historical API: this is the only
-- source of message history and it is unrecoverable if dropped.
CREATE TABLE IF NOT EXISTS webhook_events (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event         text,
    resource      text,
    payload       jsonb NOT NULL,
    received_at   timestamptz NOT NULL DEFAULT now(),
    processed     boolean NOT NULL DEFAULT false,
    process_error text
);
CREATE INDEX IF NOT EXISTS webhook_events_unprocessed_idx
    ON webhook_events (received_at) WHERE NOT processed;

-- ---------------------------------------------------------------------- calls
CREATE TABLE IF NOT EXISTS calls (
    id                  bigint PRIMARY KEY,               -- Aircall call id
    direction           text CHECK (direction IN ('inbound','outbound')),
    status              text,
    missed_call_reason  text,
    started_at          timestamptz,
    answered_at         timestamptz,
    ended_at            timestamptz,
    duration            integer,                          -- seconds
    raw_digits          text,                             -- counterparty number, as given
    e164                text,                             -- normalized join key
    agent_id            bigint,
    agent_name          text,
    agent_email         text,
    number_id           bigint,
    number_name         text,
    number_digits       text,
    tags                jsonb,
    has_recording       boolean NOT NULL DEFAULT false,
    recording_path      text,                             -- local file; URLs expire in 10 min
    recording_fetched_at timestamptz,
    recording_error     text,
    is_voicemail        boolean NOT NULL DEFAULT false,
    raw                 jsonb,
    ingested_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS calls_started_at_idx ON calls (started_at DESC);
CREATE INDEX IF NOT EXISTS calls_e164_idx       ON calls (e164);
CREATE INDEX IF NOT EXISTS calls_pending_rec_idx
    ON calls (id) WHERE has_recording AND recording_path IS NULL;

-- ------------------------------------------------------------------- messages
-- Aircall exposes NO batch/historical endpoint for SMS. Rows arrive from the
-- webhook listener, or from HubSpot engagements where those carry message bodies.
CREATE TABLE IF NOT EXISTS messages (
    id           text PRIMARY KEY,
    direction    text CHECK (direction IN ('inbound','outbound')),
    raw_digits   text,
    e164         text,
    body         text,
    media_count  integer NOT NULL DEFAULT 0,              -- MMS attachments
    status       text,
    number_id    bigint,
    agent_name   text,
    sent_at      timestamptz,
    source       text NOT NULL DEFAULT 'aircall_webhook', -- or 'hubspot'
    raw          jsonb,
    ingested_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS messages_sent_at_idx ON messages (sent_at DESC);
CREATE INDEX IF NOT EXISTS messages_e164_idx    ON messages (e164);

-- SMS threads are the triage unit: threading 25k messages into ~3k threads is
-- what keeps the pass-1 labeling cost bounded.
CREATE TABLE IF NOT EXISTS sms_threads (
    id            text PRIMARY KEY,                       -- sms-{sha256(e164)[:12]}-{start} (never the raw number)
    e164          text NOT NULL,
    started_at    timestamptz NOT NULL,
    ended_at      timestamptz NOT NULL,
    message_count integer NOT NULL DEFAULT 0,
    full_text     text,                                   -- rendered transcript, PII intact
    redacted_text text,
    updated_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS sms_threads_e164_idx    ON sms_threads (e164);
CREATE INDEX IF NOT EXISTS sms_threads_started_idx ON sms_threads (started_at DESC);

ALTER TABLE messages ADD COLUMN IF NOT EXISTS thread_id text REFERENCES sms_threads(id);
CREATE INDEX IF NOT EXISTS messages_thread_idx ON messages (thread_id);

-- ---------------------------------------------------------------- transcripts
CREATE TABLE IF NOT EXISTS transcripts (
    call_id       bigint PRIMARY KEY REFERENCES calls(id) ON DELETE CASCADE,
    engine        text NOT NULL DEFAULT 'elevenlabs_scribe_v2',
    language      text,
    utterances    jsonb,        -- [{speaker, role, start, end, text}] — diarized
    full_text     text,         -- PII intact, LOCAL ONLY
    redacted_text text,         -- safe to send to a model or to Supabase
    entities      jsonb,        -- Scribe entity spans, drives redaction
    audio_seconds numeric,
    cost_usd      numeric,
    fetched_at    timestamptz NOT NULL DEFAULT now()
);

-- Resumable work queue. Both the call backfill and the transcription pass
-- checkpoint here so a killed run resumes instead of restarting.
CREATE TABLE IF NOT EXISTS work_state (
    job          text NOT NULL,
    key          text NOT NULL,
    status       text NOT NULL DEFAULT 'done' CHECK (status IN ('done','error','skipped')),
    detail       jsonb,
    error        text,
    completed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job, key)
);
