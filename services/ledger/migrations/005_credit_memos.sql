-- TokenLedger Auditable Credit Memos & AR Write-Offs
-- @dialect: any
-- Compatible with both PostgreSQL 16 and embedded SQLite WAL.

CREATE TABLE IF NOT EXISTS credit_memos (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    org_id TEXT NOT NULL REFERENCES organizations(id),
    memo_type TEXT NOT NULL CHECK (memo_type IN ('PREPAID_CREDIT', 'AR_CREDIT_MEMO', 'AR_WRITEOFF')),
    reason_code TEXT NOT NULL CHECK (
        reason_code IN (
            'SLA_BREACH',
            'BILLING_ERROR',
            'SERVICE_OUTAGE',
            'GOODWILL',
            'BAD_DEBT_WRITEOFF',
            'DUPLICATE_CHARGE',
            'CONTRACT_ADJUSTMENT'
        )
    ),
    reason_detail TEXT NOT NULL,
    operator_id TEXT NOT NULL,
    invoice_id TEXT REFERENCES billing_invoices(id),
    reference_id TEXT,
    amount_nanos BIGINT NOT NULL CHECK (amount_nanos > 0),
    tax_adjustment_nanos BIGINT NOT NULL DEFAULT 0 CHECK (tax_adjustment_nanos >= 0),
    credit_grant_id TEXT REFERENCES credit_grants(id),
    journal_entry_id TEXT NOT NULL REFERENCES journal_entries(id),
    effective_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_credit_memos_org_created
    ON credit_memos (org_id, created_at);
CREATE INDEX IF NOT EXISTS idx_credit_memos_operator
    ON credit_memos (operator_id);
CREATE INDEX IF NOT EXISTS idx_credit_memos_invoice
    ON credit_memos (invoice_id);
