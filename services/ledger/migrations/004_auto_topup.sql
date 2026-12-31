-- TokenLedger Automated Prepaid Low-Balance Auto-Topup Policies & Attempts
-- @dialect: any
-- Compatible with both PostgreSQL 16 and embedded SQLite WAL.

CREATE TABLE IF NOT EXISTS auto_topup_configs (
    org_id TEXT PRIMARY KEY REFERENCES organizations(id),
    is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    auto_topup_threshold_nanos BIGINT NOT NULL DEFAULT 0 CHECK (auto_topup_threshold_nanos >= 0),
    auto_topup_amount_nanos BIGINT NOT NULL DEFAULT 0 CHECK (auto_topup_amount_nanos >= 0),
    monthly_topup_cap_nanos BIGINT NOT NULL DEFAULT 0 CHECK (monthly_topup_cap_nanos >= 0),
    cooldown_seconds INTEGER NOT NULL DEFAULT 300 CHECK (cooldown_seconds >= 0),
    currency TEXT NOT NULL DEFAULT 'usd',
    stripe_customer_id TEXT,
    stripe_payment_method_id TEXT,
    active_attempt_id TEXT,
    in_flight_lock_expires_at TIMESTAMP WITH TIME ZONE,
    last_triggered_at TIMESTAMP WITH TIME ZONE,
    last_succeeded_at TIMESTAMP WITH TIME ZONE,
    last_failed_at TIMESTAMP WITH TIME ZONE,
    last_failure_reason TEXT,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS auto_topup_attempts (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    org_id TEXT NOT NULL REFERENCES organizations(id),
    trigger_source TEXT NOT NULL,
    trigger_reference_id TEXT,
    available_balance_nanos BIGINT NOT NULL,
    threshold_nanos BIGINT NOT NULL,
    requested_amount_nanos BIGINT NOT NULL CHECK (requested_amount_nanos > 0),
    requested_amount_cents BIGINT NOT NULL CHECK (requested_amount_cents > 0),
    currency TEXT NOT NULL DEFAULT 'usd',
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'CHARGING', 'SUCCEEDED', 'FAILED', 'CANCELED')),
    stripe_payment_intent_id TEXT UNIQUE,
    stripe_event_id TEXT,
    journal_entry_id TEXT REFERENCES journal_entries(id),
    failure_code TEXT,
    failure_reason TEXT,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP WITH TIME ZONE
);

CREATE INDEX IF NOT EXISTS idx_atu_attempts_org_created
    ON auto_topup_attempts (org_id, created_at);
CREATE INDEX IF NOT EXISTS idx_atu_attempts_org_status
    ON auto_topup_attempts (org_id, status);
