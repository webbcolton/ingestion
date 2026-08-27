-- Remove all deal infrastructure. Phase 0 established that
-- p8307521_transactions is the transaction record, not DEAL.
-- Deals were a sales-pipeline artifact that the original build
-- incorrectly threaded through the resolution and labeling layers.

-- 1. hubspot_calls: add transaction_ids for direct join
ALTER TABLE hubspot_calls ADD COLUMN IF NOT EXISTS transaction_ids text[];
CREATE INDEX IF NOT EXISTS hubspot_calls_txn_idx
    ON hubspot_calls USING gin (transaction_ids);

-- 2. transactions: drop the deal_id FK and column
ALTER TABLE transactions DROP CONSTRAINT IF EXISTS transactions_deal_id_fkey;
ALTER TABLE transactions DROP COLUMN IF EXISTS deal_id;

-- 3. Migrate any existing rows with old source values
UPDATE transactions SET source = 'hubspot_transaction' WHERE source = 'hubspot_deal';

-- 4. Update source constraint: hubspot_deal is no longer a valid source
ALTER TABLE transactions DROP CONSTRAINT IF EXISTS transactions_source_check;
ALTER TABLE transactions ADD CONSTRAINT transactions_source_check
    CHECK (source IN ('hubspot_transaction', 'pseudo'));

-- 4. Drop deal-contact join table first (has FKs into both)
DROP TABLE IF EXISTS hubspot_deal_contacts CASCADE;

-- 5. Drop deals table
DROP TABLE IF EXISTS hubspot_deals CASCADE;
