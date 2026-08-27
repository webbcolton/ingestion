-- Record HOW a thread's transaction was determined, not just what it is.
--
-- Path 1 threading copies a transaction association that HubSpot itself
-- asserts. Path 2 *infers* one by looking up the contact's transactions and
-- matching on timestamp. Both previously wrote hs_transaction_id and were
-- read back by the resolver as match_method='crm_association', confidence 1.0
-- -- so a time-window guess was indistinguishable from ground truth.
--
-- That conflation matters because the point of association is computing
-- per-transaction incidence rates for prioritization. A rate you cannot
-- caveat by match quality is a rate you cannot trust.

ALTER TABLE sms_threads ADD COLUMN IF NOT EXISTS hs_txn_match_method text;

COMMENT ON COLUMN sms_threads.hs_txn_match_method IS
    'How hs_transaction_id was determined: crm_association (HubSpot asserted '
    'it), contact_sole (contact has exactly one transaction), contact_window '
    '(timestamp fell in exactly one transaction window), contact_recent '
    '(several windows matched, took most recent), contact_nearest (no window '
    'matched, nearest within 180 days). NULL when hs_transaction_id is NULL.';

ALTER TABLE sms_threads DROP CONSTRAINT IF EXISTS sms_threads_match_method_check;
ALTER TABLE sms_threads ADD CONSTRAINT sms_threads_match_method_check
    CHECK (hs_txn_match_method IS NULL OR hs_txn_match_method IN (
        'crm_association', 'contact_sole', 'contact_window',
        'contact_recent', 'contact_nearest'
    ));

-- Existing rows predate the distinction. They were written by Path 1 and Path 2
-- alike, so their provenance is genuinely unknown -- leave the column NULL
-- rather than asserting a method we cannot verify. Re-running threading
-- backfills it.
