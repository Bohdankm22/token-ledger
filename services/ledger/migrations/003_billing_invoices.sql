-- TokenLedger Postpaid Billing Period Close & Immutable Line-Item Invoices
-- @dialect: any
-- Compatible with both PostgreSQL 16 and embedded SQLite WAL.

CREATE TABLE IF NOT EXISTS billing_invoices (
    id TEXT PRIMARY KEY,
    invoice_number TEXT NOT NULL UNIQUE,
    idempotency_key TEXT UNIQUE,
    org_id TEXT NOT NULL REFERENCES organizations(id),
    currency TEXT NOT NULL DEFAULT 'usd',
    status TEXT NOT NULL DEFAULT 'FINALIZED' CHECK (status IN ('FINALIZED', 'PAID', 'VOID')),
    period_start TIMESTAMP WITH TIME ZONE NOT NULL,
    period_end TIMESTAMP WITH TIME ZONE NOT NULL,
    due_at TIMESTAMP WITH TIME ZONE NOT NULL,
    opening_ar_nanos BIGINT NOT NULL DEFAULT 0,
    gross_usage_nanos BIGINT NOT NULL DEFAULT 0 CHECK (gross_usage_nanos >= 0),
    volume_discount_nanos BIGINT NOT NULL DEFAULT 0 CHECK (volume_discount_nanos >= 0),
    total_usage_nanos BIGINT NOT NULL DEFAULT 0 CHECK (total_usage_nanos >= 0),
    prepaid_applied_nanos BIGINT NOT NULL DEFAULT 0 CHECK (prepaid_applied_nanos >= 0),
    postpaid_ar_accrued_nanos BIGINT NOT NULL DEFAULT 0 CHECK (postpaid_ar_accrued_nanos >= 0),
    other_ar_adjustments_nanos BIGINT NOT NULL DEFAULT 0 CHECK (other_ar_adjustments_nanos >= 0),
    period_ar_payments_nanos BIGINT NOT NULL DEFAULT 0 CHECK (period_ar_payments_nanos >= 0),
    closing_ar_nanos BIGINT NOT NULL DEFAULT 0,
    amount_due_nanos BIGINT NOT NULL DEFAULT 0 CHECK (amount_due_nanos >= 0),
    amount_due_cents BIGINT NOT NULL DEFAULT 0 CHECK (amount_due_cents >= 0),
    ar_reconciliation_diff_nanos BIGINT NOT NULL DEFAULT 0,
    line_item_count INTEGER NOT NULL DEFAULT 0 CHECK (line_item_count >= 0),
    usage_event_count BIGINT NOT NULL DEFAULT 0 CHECK (usage_event_count >= 0),
    stripe_payload_json TEXT NOT NULL,
    stripe_invoice_id TEXT,
    payment_journal_entry_id TEXT REFERENCES journal_entries(id),
    void_reason TEXT,
    finalized_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    paid_at TIMESTAMP WITH TIME ZONE,
    voided_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT ck_inv_period_order CHECK (period_end > period_start)
);

CREATE INDEX IF NOT EXISTS idx_billing_invoices_org_period
    ON billing_invoices (org_id, period_start, period_end);
CREATE INDEX IF NOT EXISTS idx_billing_invoices_org_status
    ON billing_invoices (org_id, status);
CREATE INDEX IF NOT EXISTS idx_billing_invoices_stripe_id
    ON billing_invoices (stripe_invoice_id);

CREATE TABLE IF NOT EXISTS invoice_line_items (
    id TEXT PRIMARY KEY,
    invoice_id TEXT NOT NULL REFERENCES billing_invoices(id),
    org_id TEXT NOT NULL REFERENCES organizations(id),
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    deployment TEXT NOT NULL,
    pricing_version_id TEXT NOT NULL REFERENCES pricing_versions(id),
    description TEXT NOT NULL,
    event_count BIGINT NOT NULL DEFAULT 0 CHECK (event_count >= 0),
    input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    output_tokens BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    reasoning_tokens BIGINT NOT NULL DEFAULT 0 CHECK (reasoning_tokens >= 0),
    cache_creation_input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (cache_creation_input_tokens >= 0),
    cache_read_input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (cache_read_input_tokens >= 0),
    compute_ms BIGINT NOT NULL DEFAULT 0 CHECK (compute_ms >= 0),
    tool_calls BIGINT NOT NULL DEFAULT 0 CHECK (tool_calls >= 0),
    image_count BIGINT NOT NULL DEFAULT 0 CHECK (image_count >= 0),
    image_kilopixels BIGINT NOT NULL DEFAULT 0 CHECK (image_kilopixels >= 0),
    audio_input_ms BIGINT NOT NULL DEFAULT 0 CHECK (audio_input_ms >= 0),
    audio_output_ms BIGINT NOT NULL DEFAULT 0 CHECK (audio_output_ms >= 0),
    video_ms BIGINT NOT NULL DEFAULT 0 CHECK (video_ms >= 0),
    embedding_tokens BIGINT NOT NULL DEFAULT 0 CHECK (embedding_tokens >= 0),
    gross_amount_nanos BIGINT NOT NULL DEFAULT 0 CHECK (gross_amount_nanos >= 0),
    volume_discount_nanos BIGINT NOT NULL DEFAULT 0 CHECK (volume_discount_nanos >= 0),
    net_amount_nanos BIGINT NOT NULL DEFAULT 0 CHECK (net_amount_nanos >= 0),
    amount_cents BIGINT NOT NULL DEFAULT 0 CHECK (amount_cents >= 0),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_invoice_line_group UNIQUE (invoice_id, provider, model, deployment, pricing_version_id)
);

CREATE INDEX IF NOT EXISTS idx_invoice_line_items_invoice_id
    ON invoice_line_items (invoice_id);
CREATE INDEX IF NOT EXISTS idx_invoice_line_items_org_id
    ON invoice_line_items (org_id);
