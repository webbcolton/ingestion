-- Preserve the authoritative buyer/seller phone fields from the Caramel
-- transaction. These provide a deterministic bridge from a contact-only SMS
-- to a much smaller transaction candidate set than broad CRM associations.

ALTER TABLE hubspot_transactions
    ADD COLUMN IF NOT EXISTS buyer_phones text[];
ALTER TABLE hubspot_transactions
    ADD COLUMN IF NOT EXISTS seller_phones text[];

CREATE INDEX IF NOT EXISTS hubspot_txn_buyer_phones_idx
    ON hubspot_transactions USING gin (buyer_phones);
CREATE INDEX IF NOT EXISTS hubspot_txn_seller_phones_idx
    ON hubspot_transactions USING gin (seller_phones);
