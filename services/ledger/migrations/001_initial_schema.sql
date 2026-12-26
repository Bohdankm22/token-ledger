-- TokenLedger PostgreSQL 16 Production Schema
-- @dialect: postgresql
-- All monetary quantities are stored as exact BIGINT nanodollars (1 USD = 1,000,000,000 nanodollars).
-- Zero floating-point columns exist anywhere in financial tables.
-- Enforces double-entry balance and append-only immutability directly inside PostgreSQL via triggers.

CREATE TABLE IF NOT EXISTS organizations (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    spend_limit_nanos BIGINT NOT NULL DEFAULT 0 CHECK (spend_limit_nanos >= 0),
    cumulative_spend_nanos BIGINT NOT NULL DEFAULT 0 CHECK (cumulative_spend_nanos >= 0),
    postpaid_credit_limit_nanos BIGINT NOT NULL DEFAULT 0 CHECK (postpaid_credit_limit_nanos >= 0),
    low_balance_threshold_nanos BIGINT NOT NULL DEFAULT 0 CHECK (low_balance_threshold_nanos >= 0),
    soft_alert_threshold_bps INTEGER NOT NULL DEFAULT 8000 CHECK (soft_alert_threshold_bps BETWEEN 0 AND 10000),
    is_frozen BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS projects (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations(id),
    name TEXT NOT NULL,
    spend_limit_nanos BIGINT NOT NULL DEFAULT 0 CHECK (spend_limit_nanos >= 0),
    cumulative_spend_nanos BIGINT NOT NULL DEFAULT 0 CHECK (cumulative_spend_nanos >= 0),
    default_agent_run_limit_nanos BIGINT NOT NULL DEFAULT 0 CHECK (default_agent_run_limit_nanos >= 0),
    is_frozen BOOLEAN NOT NULL DEFAULT FALSE,
    metadata_json TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_projects_org_id ON projects(org_id);

CREATE TABLE IF NOT EXISTS ledger_accounts (
    id TEXT PRIMARY KEY,
    org_id TEXT REFERENCES organizations(id),
    account_type TEXT NOT NULL CHECK (account_type IN ('ASSET', 'LIABILITY', 'REVENUE', 'EXPENSE', 'EQUITY')),
    normal_side TEXT NOT NULL CHECK (normal_side IN ('DEBIT', 'CREDIT')),
    balance_nanos BIGINT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_liability_balance_nonneg CHECK (account_type != 'LIABILITY' OR balance_nanos >= 0)
) WITH (fillfactor = 80);

CREATE INDEX IF NOT EXISTS idx_ledger_accounts_org_id ON ledger_accounts(org_id);

CREATE TABLE IF NOT EXISTS journal_entries (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT UNIQUE,
    entry_type TEXT NOT NULL,
    org_id TEXT REFERENCES organizations(id),
    reference_id TEXT,
    description TEXT NOT NULL,
    effective_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_journal_entries_org_effective ON journal_entries(org_id, effective_at);

CREATE TABLE IF NOT EXISTS ledger_lines (
    id BIGSERIAL PRIMARY KEY,
    journal_entry_id TEXT NOT NULL REFERENCES journal_entries(id),
    account_id TEXT NOT NULL REFERENCES ledger_accounts(id),
    side TEXT NOT NULL CHECK (side IN ('DEBIT', 'CREDIT')),
    amount_nanos BIGINT NOT NULL CHECK (amount_nanos > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ledger_lines_account_created ON ledger_lines(account_id, created_at);
CREATE INDEX IF NOT EXISTS idx_ledger_lines_account_line_id ON ledger_lines(account_id, id);
CREATE INDEX IF NOT EXISTS idx_ledger_lines_journal ON ledger_lines(journal_entry_id);

CREATE TABLE IF NOT EXISTS credit_grants (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations(id),
    grant_type TEXT NOT NULL CHECK (grant_type IN ('PROMOTIONAL', 'PREPAID')),
    priority INTEGER NOT NULL DEFAULT 10,
    initial_nanos BIGINT NOT NULL CHECK (initial_nanos > 0),
    remaining_nanos BIGINT NOT NULL CHECK (remaining_nanos >= 0 AND remaining_nanos <= initial_nanos),
    effective_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ,
    journal_entry_id TEXT NOT NULL REFERENCES journal_entries(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
) WITH (fillfactor = 80);

CREATE INDEX IF NOT EXISTS idx_credit_grants_fifo ON credit_grants(org_id, priority, expires_at NULLS LAST);

CREATE TABLE IF NOT EXISTS credit_holds (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    org_id TEXT NOT NULL REFERENCES organizations(id),
    project_id TEXT REFERENCES projects(id),
    end_user_id TEXT,
    agent_run_id TEXT,
    agent_run_limit_nanos BIGINT NOT NULL DEFAULT 0 CHECK (agent_run_limit_nanos >= 0),
    metadata_json TEXT,
    model TEXT NOT NULL,
    provider TEXT NOT NULL DEFAULT 'custom',
    deployment TEXT,
    is_byok BOOLEAN NOT NULL DEFAULT FALSE,
    estimated_tokens BIGINT NOT NULL DEFAULT 0 CHECK (estimated_tokens >= 0),
    held_nanos BIGINT NOT NULL CHECK (held_nanos > 0),
    held_prepaid_nanos BIGINT NOT NULL DEFAULT 0 CHECK (held_prepaid_nanos >= 0),
    held_postpaid_nanos BIGINT NOT NULL DEFAULT 0 CHECK (held_postpaid_nanos >= 0),
    settled_nanos BIGINT NOT NULL DEFAULT 0 CHECK (settled_nanos >= 0),
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'SETTLED', 'RELEASED', 'EXPIRED')),
    hold_journal_id TEXT REFERENCES journal_entries(id),
    settlement_journal_id TEXT REFERENCES journal_entries(id),
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ,
    CONSTRAINT ck_hold_split_sum CHECK (held_prepaid_nanos + held_postpaid_nanos = held_nanos)
) WITH (fillfactor = 80);

CREATE INDEX IF NOT EXISTS idx_credit_holds_active_expiry ON credit_holds(status, expires_at);
CREATE INDEX IF NOT EXISTS idx_holds_org_project_status ON credit_holds(org_id, project_id, status);
CREATE INDEX IF NOT EXISTS idx_holds_org_agent_run_status ON credit_holds(org_id, agent_run_id, status);
CREATE INDEX IF NOT EXISTS idx_holds_org_status_created ON credit_holds(org_id, status, created_at);

CREATE TABLE IF NOT EXISTS pricing_versions (
    id TEXT PRIMARY KEY,
    model TEXT NOT NULL,
    provider TEXT NOT NULL DEFAULT 'custom',
    billing_mode TEXT NOT NULL DEFAULT 'PER_TOKEN' CHECK (billing_mode IN ('PER_TOKEN', 'PER_SECOND', 'HYBRID', 'MULTIMODAL')),
    input_nanos_per_token BIGINT NOT NULL CHECK (input_nanos_per_token >= 0),
    output_nanos_per_token BIGINT NOT NULL CHECK (output_nanos_per_token >= 0),
    cache_write_nanos_per_token BIGINT NOT NULL CHECK (cache_write_nanos_per_token >= 0),
    cache_read_nanos_per_token BIGINT NOT NULL CHECK (cache_read_nanos_per_token >= 0),
    reasoning_nanos_per_token BIGINT NOT NULL DEFAULT 0 CHECK (reasoning_nanos_per_token >= 0),
    compute_nanos_per_ms BIGINT NOT NULL DEFAULT 0 CHECK (compute_nanos_per_ms >= 0),
    request_base_nanos BIGINT NOT NULL DEFAULT 0 CHECK (request_base_nanos >= 0),
    tool_call_nanos BIGINT NOT NULL DEFAULT 0 CHECK (tool_call_nanos >= 0),
    image_nanos_per_unit BIGINT NOT NULL DEFAULT 0 CHECK (image_nanos_per_unit >= 0),
    image_nanos_per_kilopixel BIGINT NOT NULL DEFAULT 0 CHECK (image_nanos_per_kilopixel >= 0),
    audio_input_nanos_per_ms BIGINT NOT NULL DEFAULT 0 CHECK (audio_input_nanos_per_ms >= 0),
    audio_output_nanos_per_ms BIGINT NOT NULL DEFAULT 0 CHECK (audio_output_nanos_per_ms >= 0),
    video_nanos_per_ms BIGINT NOT NULL DEFAULT 0 CHECK (video_nanos_per_ms >= 0),
    embedding_nanos_per_token BIGINT NOT NULL DEFAULT 0 CHECK (embedding_nanos_per_token >= 0),
    batch_discount_bps INTEGER NOT NULL DEFAULT 5000 CHECK (batch_discount_bps BETWEEN 0 AND 10000),
    long_context_threshold INTEGER NOT NULL DEFAULT 200000,
    long_context_multiplier_bps INTEGER NOT NULL DEFAULT 20000,
    markup_bps INTEGER NOT NULL DEFAULT 0 CHECK (markup_bps >= 0),
    cogs_ratio_bps INTEGER NOT NULL DEFAULT 10000 CHECK (cogs_ratio_bps >= 0),
    byok_fee_bps INTEGER NOT NULL DEFAULT 500 CHECK (byok_fee_bps BETWEEN 0 AND 10000),
    byok_flat_fee_nanos BIGINT NOT NULL DEFAULT 0 CHECK (byok_flat_fee_nanos >= 0),
    effective_from TIMESTAMPTZ NOT NULL,
    effective_to TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pricing_versions_lookup ON pricing_versions(model, effective_from, effective_to);
CREATE INDEX IF NOT EXISTS idx_pricing_versions_provider ON pricing_versions(provider);

CREATE TABLE IF NOT EXISTS pricing_overrides (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations(id),
    model TEXT NOT NULL DEFAULT '*',
    description TEXT NOT NULL DEFAULT '',
    contract_discount_bps INTEGER NOT NULL DEFAULT 0 CHECK (contract_discount_bps BETWEEN 0 AND 10000),
    input_nanos_per_token BIGINT CHECK (input_nanos_per_token IS NULL OR input_nanos_per_token >= 0),
    output_nanos_per_token BIGINT CHECK (output_nanos_per_token IS NULL OR output_nanos_per_token >= 0),
    cache_write_nanos_per_token BIGINT CHECK (cache_write_nanos_per_token IS NULL OR cache_write_nanos_per_token >= 0),
    cache_read_nanos_per_token BIGINT CHECK (cache_read_nanos_per_token IS NULL OR cache_read_nanos_per_token >= 0),
    reasoning_nanos_per_token BIGINT CHECK (reasoning_nanos_per_token IS NULL OR reasoning_nanos_per_token >= 0),
    compute_nanos_per_ms BIGINT CHECK (compute_nanos_per_ms IS NULL OR compute_nanos_per_ms >= 0),
    request_base_nanos BIGINT CHECK (request_base_nanos IS NULL OR request_base_nanos >= 0),
    tool_call_nanos BIGINT CHECK (tool_call_nanos IS NULL OR tool_call_nanos >= 0),
    image_nanos_per_unit BIGINT CHECK (image_nanos_per_unit IS NULL OR image_nanos_per_unit >= 0),
    image_nanos_per_kilopixel BIGINT CHECK (image_nanos_per_kilopixel IS NULL OR image_nanos_per_kilopixel >= 0),
    audio_input_nanos_per_ms BIGINT CHECK (audio_input_nanos_per_ms IS NULL OR audio_input_nanos_per_ms >= 0),
    audio_output_nanos_per_ms BIGINT CHECK (audio_output_nanos_per_ms IS NULL OR audio_output_nanos_per_ms >= 0),
    video_nanos_per_ms BIGINT CHECK (video_nanos_per_ms IS NULL OR video_nanos_per_ms >= 0),
    embedding_nanos_per_token BIGINT CHECK (embedding_nanos_per_token IS NULL OR embedding_nanos_per_token >= 0),
    batch_discount_bps INTEGER CHECK (batch_discount_bps IS NULL OR batch_discount_bps BETWEEN 0 AND 10000),
    markup_bps INTEGER CHECK (markup_bps IS NULL OR markup_bps >= 0),
    byok_fee_bps INTEGER CHECK (byok_fee_bps IS NULL OR byok_fee_bps BETWEEN 0 AND 10000),
    byok_flat_fee_nanos BIGINT CHECK (byok_flat_fee_nanos IS NULL OR byok_flat_fee_nanos >= 0),
    effective_from TIMESTAMPTZ NOT NULL,
    effective_to TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pricing_overrides_lookup ON pricing_overrides(org_id, model, effective_from, effective_to);

CREATE TABLE IF NOT EXISTS volume_discount_tiers (
    id TEXT PRIMARY KEY,
    org_id TEXT REFERENCES organizations(id),
    period_type TEXT NOT NULL DEFAULT 'MONTHLY' CHECK (period_type IN ('DAILY', 'MONTHLY')),
    min_spend_nanos BIGINT NOT NULL CHECK (min_spend_nanos >= 0),
    discount_bps INTEGER NOT NULL CHECK (discount_bps BETWEEN 0 AND 10000),
    effective_from TIMESTAMPTZ NOT NULL,
    effective_to TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_volume_tiers_lookup ON volume_discount_tiers(org_id, period_type, min_spend_nanos);

CREATE TABLE IF NOT EXISTS usage_events (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    payload_hash TEXT NOT NULL,
    org_id TEXT NOT NULL REFERENCES organizations(id),
    project_id TEXT REFERENCES projects(id),
    end_user_id TEXT,
    agent_run_id TEXT,
    metadata_json TEXT,
    request_id TEXT NOT NULL,
    model TEXT NOT NULL,
    provider TEXT NOT NULL DEFAULT 'custom',
    deployment TEXT NOT NULL DEFAULT 'cloud-api',
    pricing_version_id TEXT NOT NULL REFERENCES pricing_versions(id),
    pricing_override_id TEXT REFERENCES pricing_overrides(id),
    applied_discount_bps INTEGER NOT NULL DEFAULT 0 CHECK (applied_discount_bps BETWEEN 0 AND 10000),
    volume_discount_nanos BIGINT NOT NULL DEFAULT 0 CHECK (volume_discount_nanos >= 0),
    input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    output_tokens BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    reasoning_tokens BIGINT NOT NULL DEFAULT 0 CHECK (reasoning_tokens >= 0),
    cache_creation_input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (cache_creation_input_tokens >= 0),
    cache_read_input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (cache_read_input_tokens >= 0),
    compute_ms BIGINT NOT NULL DEFAULT 0 CHECK (compute_ms >= 0),
    tool_calls INTEGER NOT NULL DEFAULT 0 CHECK (tool_calls >= 0),
    image_count BIGINT NOT NULL DEFAULT 0 CHECK (image_count >= 0),
    image_kilopixels BIGINT NOT NULL DEFAULT 0 CHECK (image_kilopixels >= 0),
    audio_input_ms BIGINT NOT NULL DEFAULT 0 CHECK (audio_input_ms >= 0),
    audio_output_ms BIGINT NOT NULL DEFAULT 0 CHECK (audio_output_ms >= 0),
    video_ms BIGINT NOT NULL DEFAULT 0 CHECK (video_ms >= 0),
    embedding_tokens BIGINT NOT NULL DEFAULT 0 CHECK (embedding_tokens >= 0),
    is_batch BOOLEAN NOT NULL DEFAULT FALSE,
    is_byok BOOLEAN NOT NULL DEFAULT FALSE,
    computed_cost_nanos BIGINT NOT NULL CHECK (computed_cost_nanos >= 0),
    upstream_cogs_nanos BIGINT NOT NULL DEFAULT 0 CHECK (upstream_cogs_nanos >= 0),
    gross_margin_nanos BIGINT NOT NULL DEFAULT 0,
    hold_id TEXT REFERENCES credit_holds(id),
    journal_entry_id TEXT REFERENCES journal_entries(id),
    event_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_usage_gross_margin_identity CHECK (gross_margin_nanos = computed_cost_nanos - upstream_cogs_nanos)
);

CREATE INDEX IF NOT EXISTS idx_usage_events_org_time ON usage_events(org_id, event_timestamp);
CREATE INDEX IF NOT EXISTS idx_usage_provider_model ON usage_events(provider, model, deployment);
CREATE INDEX IF NOT EXISTS idx_usage_org_project ON usage_events(org_id, project_id);
CREATE INDEX IF NOT EXISTS idx_usage_org_agent_run ON usage_events(org_id, agent_run_id);
CREATE INDEX IF NOT EXISTS idx_usage_org_end_user ON usage_events(org_id, end_user_id);

CREATE TABLE IF NOT EXISTS stripe_events (
    id TEXT PRIMARY KEY,
    stripe_event_id TEXT NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    org_id TEXT REFERENCES organizations(id),
    amount_nanos BIGINT NOT NULL CHECK (amount_nanos >= 0),
    stripe_object_id TEXT NOT NULL,
    status TEXT NOT NULL,
    journal_entry_id TEXT REFERENCES journal_entries(id),
    raw_payload TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS reconciliation_runs (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL CHECK (status IN ('CLEAN', 'DISCREPANCY_FOUND')),
    ledger_invariant_ok BOOLEAN NOT NULL,
    usage_vs_ledger_diff_nanos BIGINT NOT NULL,
    stripe_vs_ledger_diff_nanos BIGINT NOT NULL,
    active_holds_diff_nanos BIGINT NOT NULL,
    grant_backing_diff_nanos BIGINT NOT NULL DEFAULT 0,
    cogs_vs_ledger_diff_nanos BIGINT NOT NULL DEFAULT 0,
    report_json TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS api_keys (
    id TEXT PRIMARY KEY,
    org_id TEXT REFERENCES organizations(id),
    name TEXT NOT NULL,
    key_prefix TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    scopes TEXT NOT NULL,
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    rotated_from_id TEXT REFERENCES api_keys(id),
    last_used_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_api_keys_org_id ON api_keys(org_id);
CREATE INDEX IF NOT EXISTS idx_api_keys_prefix ON api_keys(key_prefix);

CREATE TABLE IF NOT EXISTS budget_policies (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations(id),
    project_id TEXT REFERENCES projects(id),
    name TEXT NOT NULL,
    period_type TEXT NOT NULL CHECK (period_type IN ('HOURLY', 'DAILY', 'WEEKLY', 'MONTHLY')),
    window_mode TEXT NOT NULL DEFAULT 'CALENDAR_UTC' CHECK (window_mode IN ('CALENDAR_UTC', 'ROLLING')),
    max_spend_nanos BIGINT NOT NULL DEFAULT 0 CHECK (max_spend_nanos >= 0),
    max_tokens BIGINT NOT NULL DEFAULT 0 CHECK (max_tokens >= 0),
    max_requests BIGINT NOT NULL DEFAULT 0 CHECK (max_requests >= 0),
    is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_bp_has_limit CHECK (max_spend_nanos > 0 OR max_tokens > 0 OR max_requests > 0)
);

CREATE INDEX IF NOT EXISTS idx_budget_policies_org_enabled ON budget_policies(org_id, is_enabled);
CREATE INDEX IF NOT EXISTS idx_budget_policies_org_project ON budget_policies(org_id, project_id);

CREATE TABLE IF NOT EXISTS webhook_endpoints (
    id TEXT PRIMARY KEY,
    org_id TEXT REFERENCES organizations(id),
    url TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    signing_secret TEXT NOT NULL,
    events_csv TEXT NOT NULL DEFAULT '*',
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_webhook_endpoints_org_active ON webhook_endpoints(org_id, is_active);

CREATE TABLE IF NOT EXISTS webhook_deliveries (
    id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    endpoint_id TEXT NOT NULL REFERENCES webhook_endpoints(id),
    org_id TEXT REFERENCES organizations(id),
    event_type TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DELIVERED', 'RETRYING', 'DEAD_LETTER')),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    last_status_code INTEGER,
    last_error TEXT,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    delivered_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_webhook_delivery_endpoint_dedupe UNIQUE (endpoint_id, dedupe_key)
);

CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_event_id ON webhook_deliveries(event_id);
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_endpoint_id ON webhook_deliveries(endpoint_id);
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_org_id ON webhook_deliveries(org_id);
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_due ON webhook_deliveries(status, next_attempt_at);

CREATE TABLE IF NOT EXISTS account_balance_checkpoints (
    id BIGSERIAL PRIMARY KEY,
    checkpoint_batch_id TEXT NOT NULL,
    account_id TEXT NOT NULL REFERENCES ledger_accounts(id),
    org_id TEXT REFERENCES organizations(id),
    cutoff_at TIMESTAMPTZ NOT NULL,
    watermark_line_id BIGINT NOT NULL DEFAULT 0 CHECK (watermark_line_id >= 0),
    is_pure_id_prefix BOOLEAN NOT NULL DEFAULT TRUE,
    balance_nanos BIGINT NOT NULL,
    line_count BIGINT NOT NULL DEFAULT 0 CHECK (line_count >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_ckpt_account_cutoff_watermark UNIQUE (account_id, cutoff_at, watermark_line_id)
);

CREATE INDEX IF NOT EXISTS idx_ckpt_batch_id ON account_balance_checkpoints(checkpoint_batch_id);
CREATE INDEX IF NOT EXISTS idx_ckpt_org_id ON account_balance_checkpoints(org_id);
CREATE INDEX IF NOT EXISTS idx_ckpt_account_cutoff_id ON account_balance_checkpoints(account_id, cutoff_at, id);

-- =============================================================================
-- Database-Level Financial Invariant Triggers (Append-Only + Balanced Journals)
-- =============================================================================

CREATE OR REPLACE FUNCTION prevent_ledger_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION '% is append-only; % is prohibited', TG_TABLE_NAME, TG_OP;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_journal_entries_append_only ON journal_entries;
CREATE TRIGGER trg_journal_entries_append_only
BEFORE UPDATE OR DELETE ON journal_entries
FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();

DROP TRIGGER IF EXISTS trg_ledger_lines_append_only ON ledger_lines;
CREATE TRIGGER trg_ledger_lines_append_only
BEFORE UPDATE OR DELETE ON ledger_lines
FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();

DROP TRIGGER IF EXISTS trg_checkpoints_append_only ON account_balance_checkpoints;
CREATE TRIGGER trg_checkpoints_append_only
BEFORE UPDATE OR DELETE ON account_balance_checkpoints
FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();

CREATE OR REPLACE FUNCTION enforce_journal_entry_balanced()
RETURNS TRIGGER AS $$
DECLARE
    v_count INTEGER;
    v_net BIGINT;
BEGIN
    SELECT
        COUNT(*),
        COALESCE(SUM(CASE WHEN side = 'DEBIT' THEN amount_nanos ELSE -amount_nanos END), 0)
    INTO v_count, v_net
    FROM ledger_lines
    WHERE journal_entry_id = NEW.journal_entry_id;

    IF v_count < 2 OR v_net <> 0 THEN
        RAISE EXCEPTION 'Journal entry % unbalanced at commit (lines=%, net_nanos=%)',
            NEW.journal_entry_id, v_count, v_net;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_ledger_lines_balanced ON ledger_lines;
CREATE CONSTRAINT TRIGGER trg_ledger_lines_balanced
AFTER INSERT ON ledger_lines
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION enforce_journal_entry_balanced();
