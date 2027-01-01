-- TokenLedger Tax / VAT Liability Columns & CREDIT_MEMO Grant Support (PostgreSQL 16)
-- @dialect: postgresql

ALTER TABLE stripe_events
    ADD COLUMN IF NOT EXISTS tax_nanos BIGINT NOT NULL DEFAULT 0 CHECK (tax_nanos >= 0);

ALTER TABLE stripe_events
    ADD COLUMN IF NOT EXISTS stripe_charge_id TEXT;

CREATE INDEX IF NOT EXISTS idx_stripe_events_charge_id
    ON stripe_events (stripe_charge_id);

ALTER TABLE billing_invoices
    ADD COLUMN IF NOT EXISTS tax_rate_bps INTEGER NOT NULL DEFAULT 0 CHECK (tax_rate_bps BETWEEN 0 AND 10000);

ALTER TABLE billing_invoices
    ADD COLUMN IF NOT EXISTS tax_nanos BIGINT NOT NULL DEFAULT 0 CHECK (tax_nanos >= 0);

ALTER TABLE billing_invoices
    ADD COLUMN IF NOT EXISTS tax_journal_entry_id TEXT REFERENCES journal_entries(id);

ALTER TABLE billing_invoices
    ADD COLUMN IF NOT EXISTS tax_reversal_journal_entry_id TEXT REFERENCES journal_entries(id);

-- Widen credit_grants.grant_type check constraint to allow non-cash CREDIT_MEMO grants
ALTER TABLE credit_grants DROP CONSTRAINT IF EXISTS credit_grants_grant_type_check;
ALTER TABLE credit_grants DROP CONSTRAINT IF EXISTS ck_grant_type;
ALTER TABLE credit_grants
    ADD CONSTRAINT ck_grant_type CHECK (grant_type IN ('PROMOTIONAL', 'PREPAID', 'CREDIT_MEMO'));
