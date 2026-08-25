-- Re-key transactions onto the Caramel transaction record, and add the
-- COMMUNICATION store where logged SMS lives.
--
-- Two corrections to the original model:
--
--   1. `DEAL` is not the transaction. `p8307521_transactions` is — per its own
--      description, "the transaction record for individual Caramel/Secure
--      Purchase transactions". Deals are a sales-pipeline artifact that happens
--      to sit alongside it.
--   2. SMS is in HubSpot after all, as COMMUNICATION objects ("Logged SMS"),
--      carrying both the message body and a direct association to the
--      transaction — so SMS needs no phone matching to find its bucket.

-- ------------------------------------------------- Caramel transaction mirror
CREATE TABLE IF NOT EXISTS hubspot_transactions (
    id                        text PRIMARY KEY,   -- 22-char Caramel transaction id
    transaction_status        text,               -- Pre-Transaction|Active|Inactive|Completed
    transaction_status_caramel text,              -- free-text source variant
    created_at                timestamptz,        -- transaction_created_timestamp
    buyer_first_paid_date     timestamptz,        -- completion / GMV recognition
    seller_first_paid_date    timestamptz,
    buyer_payment_status      text,               -- not_initiated|pending|succeeded
    buyer_payment_processor   text,               -- wire|clerq|cashiers_check|zelle
    buyer_payment_amount      numeric,
    deal_ids                  text[],
    contact_ids               text[],
    properties                jsonb,
    synced_at                 timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS hubspot_txn_status_idx  ON hubspot_transactions (transaction_status);
CREATE INDEX IF NOT EXISTS hubspot_txn_created_idx ON hubspot_transactions (created_at DESC);
CREATE INDEX IF NOT EXISTS hubspot_txn_deals_idx   ON hubspot_transactions USING gin (deal_ids);

-- ------------------------------------------------------- logged SMS and chat
CREATE TABLE IF NOT EXISTS hubspot_communications (
    hs_communication_id text PRIMARY KEY,
    channel_type        text,        -- SMS | WHATS_APP | LINKEDIN_MESSAGE
    direction           text,
    body_text           text,        -- full rendered body, PII intact, LOCAL ONLY
    message             text,        -- just the message, parsed out of the body
    status              text,
    counterparty_name   text,
    agent_name          text,
    logged_from         text,
    transaction_ids     text[],      -- direct association: no phone matching needed
    contact_ids         text[],
    occurred_at         timestamptz,
    properties          jsonb,
    synced_at           timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS hs_comms_channel_idx  ON hubspot_communications (channel_type);
CREATE INDEX IF NOT EXISTS hs_comms_occurred_idx ON hubspot_communications (occurred_at DESC);
CREATE INDEX IF NOT EXISTS hs_comms_txn_idx      ON hubspot_communications USING gin (transaction_ids);

-- ------------------------------------------------------- re-key transactions
ALTER TABLE transactions DROP CONSTRAINT IF EXISTS transactions_source_check;
ALTER TABLE transactions ADD CONSTRAINT transactions_source_check
    CHECK (source IN ('hubspot_transaction', 'hubspot_deal', 'pseudo'));

ALTER TABLE transactions ADD COLUMN IF NOT EXISTS hs_transaction_id text
    REFERENCES hubspot_transactions(id);
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS buyer_payment_status text;
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS buyer_payment_processor text;

CREATE INDEX IF NOT EXISTS transactions_hs_txn_idx ON transactions (hs_transaction_id);

-- SMS threads gain an optional HubSpot-sourced origin, so a thread can be built
-- from communications as well as from Aircall webhook messages.
ALTER TABLE sms_threads ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT 'aircall_webhook';
ALTER TABLE sms_threads ADD COLUMN IF NOT EXISTS hs_transaction_id text;
ALTER TABLE sms_threads ALTER COLUMN e164 DROP NOT NULL;  -- HubSpot SMS may have no number
CREATE INDEX IF NOT EXISTS sms_threads_hs_txn_idx ON sms_threads (hs_transaction_id);
