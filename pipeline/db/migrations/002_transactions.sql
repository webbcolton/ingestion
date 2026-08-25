-- HubSpot mirror + the transaction bucket that calls and texts consolidate into.

CREATE TABLE IF NOT EXISTS hubspot_deals (
    id                text PRIMARY KEY,
    pipeline          text,
    stage             text,
    stage_label       text,
    amount            numeric,
    created_at        timestamptz,
    closed_at         timestamptz,
    owner_id          text,
    transaction_type  text,
    is_pre_transaction boolean,       -- resolved in Phase 0 from the real property
    properties        jsonb,          -- everything else, so nothing is lost
    synced_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS hubspot_deals_created_idx ON hubspot_deals (created_at DESC);

CREATE TABLE IF NOT EXISTS hubspot_contacts (
    id         text PRIMARY KEY,
    first_name text,
    last_name  text,
    email      text,
    phones     text[],          -- all known numbers, E.164
    properties jsonb,
    synced_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS hubspot_contacts_phones_idx ON hubspot_contacts USING gin (phones);

CREATE TABLE IF NOT EXISTS hubspot_deal_contacts (
    deal_id    text NOT NULL REFERENCES hubspot_deals(id) ON DELETE CASCADE,
    contact_id text NOT NULL REFERENCES hubspot_contacts(id) ON DELETE CASCADE,
    role       text,            -- buyer | seller | dealer | unknown
    PRIMARY KEY (deal_id, contact_id)
);

-- --------------------------------------------------------------- transactions
-- The unit of analysis. Backed by a HubSpot deal where one matched, otherwise a
-- pseudo-transaction synthesized from (phone, time window) so the conversation
-- is still analyzable.
CREATE TABLE IF NOT EXISTS transactions (
    id                 text PRIMARY KEY,
    source             text NOT NULL CHECK (source IN ('hubspot_deal','pseudo')),
    deal_id            text REFERENCES hubspot_deals(id),
    status             text,           -- from HubSpot: paid, cancelled, open, ...
    is_pre_transaction boolean,
    amount             numeric,
    started_at         timestamptz,
    completed_at       timestamptz,
    duration_hours     numeric GENERATED ALWAYS AS (
        CASE WHEN completed_at IS NOT NULL AND started_at IS NOT NULL
             THEN EXTRACT(EPOCH FROM (completed_at - started_at)) / 3600.0
        END) STORED,
    phones             text[],
    updated_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS transactions_started_idx ON transactions (started_at DESC);
CREATE INDEX IF NOT EXISTS transactions_phones_idx  ON transactions USING gin (phones);

-- Which communications belong to which transaction, and how confident we are.
CREATE TABLE IF NOT EXISTS transaction_communications (
    transaction_id text NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
    comm_type      text NOT NULL CHECK (comm_type IN ('call','sms_thread')),
    comm_id        text NOT NULL,
    party          text,            -- buyer | seller | dealer | unknown, from HubSpot roles
    match_method   text NOT NULL,   -- deal_contact_phone | time_window | pseudo
    confidence     numeric NOT NULL DEFAULT 1.0,
    occurred_at    timestamptz,
    PRIMARY KEY (comm_type, comm_id)
);
CREATE INDEX IF NOT EXISTS txn_comms_txn_idx ON transaction_communications (transaction_id);
CREATE INDEX IF NOT EXISTS txn_comms_lowconf_idx
    ON transaction_communications (confidence) WHERE confidence < 0.7;
