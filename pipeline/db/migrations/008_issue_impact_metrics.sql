-- Make issue sizing transaction-based and preserve the authoritative vehicle
-- value from the Caramel transaction record.

ALTER TABLE hubspot_transactions
    ADD COLUMN IF NOT EXISTS vehicle_price numeric;
ALTER TABLE hubspot_transactions
    ADD COLUMN IF NOT EXISTS gmv_generated numeric;

ALTER TABLE recurring_issues
    ADD COLUMN IF NOT EXISTS affected_transactions integer NOT NULL DEFAULT 0;
ALTER TABLE recurring_issues
    ADD COLUMN IF NOT EXISTS confirmed_transactions integer NOT NULL DEFAULT 0;
ALTER TABLE recurring_issues
    ADD COLUMN IF NOT EXISTS amount_known_transactions integer NOT NULL DEFAULT 0;
ALTER TABLE recurring_issues
    ADD COLUMN IF NOT EXISTS affected_vehicle_value numeric;

COMMENT ON COLUMN recurring_issues.affected_transactions IS
    'Distinct transactions carrying this issue in the period.';
COMMENT ON COLUMN recurring_issues.confirmed_transactions IS
    'Affected transactions with at least one HubSpot-asserted SMS association '
    'or exact Aircall-to-HubSpot call link.';
COMMENT ON COLUMN recurring_issues.amount_known_transactions IS
    'Affected transactions whose authoritative vehicle_price is populated.';
COMMENT ON COLUMN recurring_issues.affected_vehicle_value IS
    'Sum of vehicle_price over distinct affected transactions with known value. '
    'This is value exposed to the issue, not proven GMV loss.';

-- A small number of HubSpot SMS records carry multiple transaction
-- associations. Array order is not meaningful; this method means exactly one
-- associated transaction window matched the message timestamp.
ALTER TABLE sms_threads DROP CONSTRAINT IF EXISTS sms_threads_match_method_check;
ALTER TABLE sms_threads ADD CONSTRAINT sms_threads_match_method_check
    CHECK (hs_txn_match_method IS NULL OR hs_txn_match_method IN (
        'crm_association', 'crm_association_window',
        'contact_sole', 'contact_window', 'contact_recent', 'contact_nearest'
    ));

-- Existing rows used buyer_payment_amount as a placeholder. Keep that fallback
-- until the next HubSpot transaction sync populates vehicle_price.
UPDATE transactions t
SET amount = COALESCE(ht.vehicle_price, ht.buyer_payment_amount)
FROM hubspot_transactions ht
WHERE t.hs_transaction_id = ht.id;
