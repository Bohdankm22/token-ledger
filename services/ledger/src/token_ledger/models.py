from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utcnow() -> datetime:
    return datetime.now(UTC)


BIGINT_PK = BigInteger().with_variant(Integer, "sqlite")


class Base(DeclarativeBase):
    pass


class Organization(Base):
    __tablename__ = "organizations"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    spend_limit_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    cumulative_spend_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    postpaid_credit_limit_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    low_balance_threshold_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    soft_alert_threshold_bps: Mapped[int] = mapped_column(Integer, nullable=False, default=8000)
    is_frozen: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("spend_limit_nanos >= 0", name="ck_org_spend_limit_nonneg"),
        CheckConstraint("cumulative_spend_nanos >= 0", name="ck_org_cumulative_spend_nonneg"),
        CheckConstraint("postpaid_credit_limit_nanos >= 0", name="ck_org_postpaid_limit_nonneg"),
        CheckConstraint("low_balance_threshold_nanos >= 0", name="ck_org_low_bal_nonneg"),
        CheckConstraint(
            "soft_alert_threshold_bps BETWEEN 0 AND 10000",
            name="ck_org_soft_alert_bps",
        ),
    )


class Project(Base):
    __tablename__ = "projects"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    spend_limit_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    cumulative_spend_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    default_agent_run_limit_nanos: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0
    )
    is_frozen: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    metadata_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("spend_limit_nanos >= 0", name="ck_proj_spend_limit_nonneg"),
        CheckConstraint("cumulative_spend_nanos >= 0", name="ck_proj_cumulative_spend_nonneg"),
        CheckConstraint(
            "default_agent_run_limit_nanos >= 0",
            name="ck_proj_agent_run_limit_nonneg",
        ),
    )


class LedgerAccount(Base):
    __tablename__ = "ledger_accounts"

    id: Mapped[str] = mapped_column(String(192), primary_key=True)
    org_id: Mapped[str | None] = mapped_column(
        ForeignKey("organizations.id"), nullable=True, index=True
    )
    account_type: Mapped[str] = mapped_column(String(32), nullable=False)
    normal_side: Mapped[str] = mapped_column(String(16), nullable=False)
    balance_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    version: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __mapper_args__ = {"version_id_col": version}

    __table_args__ = (
        CheckConstraint(
            "account_type IN ('ASSET', 'LIABILITY', 'REVENUE', 'EXPENSE', 'EQUITY')",
            name="ck_account_type",
        ),
        CheckConstraint("normal_side IN ('DEBIT', 'CREDIT')", name="ck_normal_side"),
        CheckConstraint(
            "account_type != 'LIABILITY' OR balance_nanos >= 0",
            name="ck_liability_balance_nonneg",
        ),
    )


class JournalEntry(Base):
    __tablename__ = "journal_entries"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    idempotency_key: Mapped[str | None] = mapped_column(String(256), unique=True, nullable=True)
    entry_type: Mapped[str] = mapped_column(String(64), nullable=False)
    org_id: Mapped[str | None] = mapped_column(ForeignKey("organizations.id"), nullable=True)
    reference_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    effective_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (Index("idx_journal_org_effective", "org_id", "effective_at"),)


class LedgerLine(Base):
    __tablename__ = "ledger_lines"

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    journal_entry_id: Mapped[str] = mapped_column(
        ForeignKey("journal_entries.id"), nullable=False, index=True
    )
    account_id: Mapped[str] = mapped_column(
        ForeignKey("ledger_accounts.id"), nullable=False, index=True
    )
    side: Mapped[str] = mapped_column(String(16), nullable=False)
    amount_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("side IN ('DEBIT', 'CREDIT')", name="ck_line_side"),
        CheckConstraint("amount_nanos > 0", name="ck_line_amount_pos"),
        Index("idx_ledger_lines_account_time", "account_id", "created_at"),
        Index("idx_ledger_lines_account_line_id", "account_id", "id"),
    )


class CreditGrant(Base):
    __tablename__ = "credit_grants"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), nullable=False, index=True)
    grant_type: Mapped[str] = mapped_column(
        String(32), nullable=False
    )  # PROMOTIONAL | CREDIT_MEMO | PREPAID
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=10)
    initial_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    remaining_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    effective_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    journal_entry_id: Mapped[str] = mapped_column(ForeignKey("journal_entries.id"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint(
            "grant_type IN ('PROMOTIONAL', 'PREPAID', 'CREDIT_MEMO')", name="ck_grant_type"
        ),
        CheckConstraint("initial_nanos > 0", name="ck_grant_initial_pos"),
        CheckConstraint(
            "remaining_nanos >= 0 AND remaining_nanos <= initial_nanos", name="ck_grant_rem_bounds"
        ),
        Index("idx_credit_grants_fifo", "org_id", "priority", "expires_at"),
    )


class CreditHold(Base):
    __tablename__ = "credit_holds"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(256), unique=True, nullable=False)
    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), nullable=False, index=True)
    project_id: Mapped[str | None] = mapped_column(
        ForeignKey("projects.id"), nullable=True, index=True
    )
    end_user_id: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    agent_run_id: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    agent_run_limit_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    metadata_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    model: Mapped[str] = mapped_column(String(128), nullable=False)
    provider: Mapped[str] = mapped_column(String(64), nullable=False, default="custom")
    deployment: Mapped[str | None] = mapped_column(String(128), nullable=True)
    is_byok: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    estimated_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    held_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    held_prepaid_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    held_postpaid_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    settled_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="ACTIVE")
    hold_journal_id: Mapped[str | None] = mapped_column(
        ForeignKey("journal_entries.id"), nullable=True
    )
    settlement_journal_id: Mapped[str | None] = mapped_column(
        ForeignKey("journal_entries.id"), nullable=True
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        CheckConstraint(
            "status IN ('ACTIVE', 'SETTLED', 'RELEASED', 'EXPIRED')", name="ck_hold_status"
        ),
        CheckConstraint("held_nanos > 0", name="ck_hold_pos"),
        CheckConstraint("held_prepaid_nanos >= 0", name="ck_hold_prepaid_nonneg"),
        CheckConstraint("held_postpaid_nanos >= 0", name="ck_hold_postpaid_nonneg"),
        CheckConstraint(
            "held_prepaid_nanos + held_postpaid_nanos = held_nanos",
            name="ck_hold_split_sum",
        ),
        CheckConstraint("settled_nanos >= 0", name="ck_hold_settled_nonneg"),
        CheckConstraint("agent_run_limit_nanos >= 0", name="ck_hold_agent_limit_nonneg"),
        CheckConstraint("estimated_tokens >= 0", name="ck_hold_est_tokens_nonneg"),
        Index("idx_holds_status_expiry", "status", "expires_at"),
        Index("idx_holds_org_project_status", "org_id", "project_id", "status"),
        Index("idx_holds_org_agent_run_status", "org_id", "agent_run_id", "status"),
        Index("idx_holds_org_status_created", "org_id", "status", "created_at"),
    )


class PricingVersion(Base):
    __tablename__ = "pricing_versions"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    model: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    provider: Mapped[str] = mapped_column(String(64), nullable=False, default="custom", index=True)
    billing_mode: Mapped[str] = mapped_column(String(32), nullable=False, default="PER_TOKEN")
    input_nanos_per_token: Mapped[int] = mapped_column(BigInteger, nullable=False)
    output_nanos_per_token: Mapped[int] = mapped_column(BigInteger, nullable=False)
    cache_write_nanos_per_token: Mapped[int] = mapped_column(BigInteger, nullable=False)
    cache_read_nanos_per_token: Mapped[int] = mapped_column(BigInteger, nullable=False)
    reasoning_nanos_per_token: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    compute_nanos_per_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    request_base_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    tool_call_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    image_nanos_per_unit: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    image_nanos_per_kilopixel: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    audio_input_nanos_per_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    audio_output_nanos_per_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    video_nanos_per_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    embedding_nanos_per_token: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    batch_discount_bps: Mapped[int] = mapped_column(Integer, nullable=False, default=5000)
    long_context_threshold: Mapped[int] = mapped_column(Integer, nullable=False, default=200_000)
    long_context_multiplier_bps: Mapped[int] = mapped_column(
        Integer, nullable=False, default=20_000
    )
    markup_bps: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    cogs_ratio_bps: Mapped[int] = mapped_column(Integer, nullable=False, default=10_000)
    byok_fee_bps: Mapped[int] = mapped_column(Integer, nullable=False, default=500)
    byok_flat_fee_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    effective_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    effective_to: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint(
            "billing_mode IN ('PER_TOKEN', 'PER_SECOND', 'HYBRID', 'MULTIMODAL')",
            name="ck_pv_billing_mode",
        ),
        CheckConstraint("input_nanos_per_token >= 0", name="ck_pv_input_nonneg"),
        CheckConstraint("output_nanos_per_token >= 0", name="ck_pv_output_nonneg"),
        CheckConstraint("cache_write_nanos_per_token >= 0", name="ck_pv_cw_nonneg"),
        CheckConstraint("cache_read_nanos_per_token >= 0", name="ck_pv_cr_nonneg"),
        CheckConstraint("reasoning_nanos_per_token >= 0", name="ck_pv_reasoning_nonneg"),
        CheckConstraint("compute_nanos_per_ms >= 0", name="ck_pv_compute_nonneg"),
        CheckConstraint("request_base_nanos >= 0", name="ck_pv_req_base_nonneg"),
        CheckConstraint("tool_call_nanos >= 0", name="ck_pv_tool_nonneg"),
        CheckConstraint("image_nanos_per_unit >= 0", name="ck_pv_img_unit_nonneg"),
        CheckConstraint("image_nanos_per_kilopixel >= 0", name="ck_pv_img_kpx_nonneg"),
        CheckConstraint("audio_input_nanos_per_ms >= 0", name="ck_pv_aud_in_nonneg"),
        CheckConstraint("audio_output_nanos_per_ms >= 0", name="ck_pv_aud_out_nonneg"),
        CheckConstraint("video_nanos_per_ms >= 0", name="ck_pv_video_nonneg"),
        CheckConstraint("embedding_nanos_per_token >= 0", name="ck_pv_emb_nonneg"),
        CheckConstraint("batch_discount_bps BETWEEN 0 AND 10000", name="ck_pv_batch_bps"),
        CheckConstraint("markup_bps >= 0", name="ck_pv_markup_nonneg"),
        CheckConstraint("cogs_ratio_bps >= 0", name="ck_pv_cogs_ratio_nonneg"),
        CheckConstraint("byok_fee_bps BETWEEN 0 AND 10000", name="ck_pv_byok_fee_bps"),
        CheckConstraint("byok_flat_fee_nanos >= 0", name="ck_pv_byok_flat_nonneg"),
        Index("idx_pricing_versions_lookup", "model", "effective_from", "effective_to"),
    )


class UsageEvent(Base):
    __tablename__ = "usage_events"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(256), unique=True, nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), nullable=False, index=True)
    project_id: Mapped[str | None] = mapped_column(
        ForeignKey("projects.id"), nullable=True, index=True
    )
    end_user_id: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    agent_run_id: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    metadata_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    request_id: Mapped[str] = mapped_column(String(256), nullable=False)
    model: Mapped[str] = mapped_column(String(128), nullable=False)
    provider: Mapped[str] = mapped_column(String(64), nullable=False, default="custom", index=True)
    deployment: Mapped[str] = mapped_column(String(128), nullable=False, default="cloud-api")
    pricing_version_id: Mapped[str] = mapped_column(
        ForeignKey("pricing_versions.id"), nullable=False
    )
    pricing_override_id: Mapped[str | None] = mapped_column(
        ForeignKey("pricing_overrides.id"), nullable=True
    )
    applied_discount_bps: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    volume_discount_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    input_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    output_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    reasoning_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    cache_creation_input_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    cache_read_input_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    compute_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    tool_calls: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    image_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    image_kilopixels: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    audio_input_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    audio_output_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    video_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    embedding_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    is_batch: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_byok: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    computed_cost_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    upstream_cogs_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    gross_margin_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    hold_id: Mapped[str | None] = mapped_column(ForeignKey("credit_holds.id"), nullable=True)
    journal_entry_id: Mapped[str | None] = mapped_column(
        ForeignKey("journal_entries.id"), nullable=True
    )
    event_timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("input_tokens >= 0", name="ck_usage_in_nonneg"),
        CheckConstraint("output_tokens >= 0", name="ck_usage_out_nonneg"),
        CheckConstraint("reasoning_tokens >= 0", name="ck_usage_reasoning_nonneg"),
        CheckConstraint("cache_creation_input_tokens >= 0", name="ck_usage_cw_nonneg"),
        CheckConstraint("cache_read_input_tokens >= 0", name="ck_usage_cr_nonneg"),
        CheckConstraint("compute_ms >= 0", name="ck_usage_compute_nonneg"),
        CheckConstraint("tool_calls >= 0", name="ck_usage_tools_nonneg"),
        CheckConstraint("image_count >= 0", name="ck_usage_img_cnt_nonneg"),
        CheckConstraint("image_kilopixels >= 0", name="ck_usage_img_kpx_nonneg"),
        CheckConstraint("audio_input_ms >= 0", name="ck_usage_aud_in_nonneg"),
        CheckConstraint("audio_output_ms >= 0", name="ck_usage_aud_out_nonneg"),
        CheckConstraint("video_ms >= 0", name="ck_usage_video_nonneg"),
        CheckConstraint("embedding_tokens >= 0", name="ck_usage_emb_nonneg"),
        CheckConstraint("applied_discount_bps BETWEEN 0 AND 10000", name="ck_usage_disc_bps"),
        CheckConstraint("volume_discount_nanos >= 0", name="ck_usage_vol_disc_nonneg"),
        CheckConstraint("computed_cost_nanos >= 0", name="ck_usage_cost_nonneg"),
        CheckConstraint("upstream_cogs_nanos >= 0", name="ck_usage_cogs_nonneg"),
        CheckConstraint(
            "gross_margin_nanos = computed_cost_nanos - upstream_cogs_nanos",
            name="ck_usage_gross_margin_identity",
        ),
        Index("idx_usage_org_time", "org_id", "event_timestamp"),
        Index("idx_usage_provider_model", "provider", "model", "deployment"),
        Index("idx_usage_org_project", "org_id", "project_id"),
        Index("idx_usage_org_agent_run", "org_id", "agent_run_id"),
        Index("idx_usage_org_end_user", "org_id", "end_user_id"),
    )


class StripeEvent(Base):
    __tablename__ = "stripe_events"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    stripe_event_id: Mapped[str] = mapped_column(String(256), unique=True, nullable=False)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    org_id: Mapped[str | None] = mapped_column(ForeignKey("organizations.id"), nullable=True)
    amount_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    tax_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    stripe_object_id: Mapped[str] = mapped_column(String(256), nullable=False)
    stripe_charge_id: Mapped[str | None] = mapped_column(String(256), nullable=True, index=True)
    status: Mapped[str] = mapped_column(String(64), nullable=False)
    journal_entry_id: Mapped[str | None] = mapped_column(
        ForeignKey("journal_entries.id"), nullable=True
    )
    raw_payload: Mapped[str] = mapped_column(Text, nullable=False)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("amount_nanos >= 0", name="ck_stripe_amount_nonneg"),
        CheckConstraint("tax_nanos >= 0", name="ck_stripe_tax_nonneg"),
    )


class ReconciliationRun(Base):
    __tablename__ = "reconciliation_runs"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    ledger_invariant_ok: Mapped[bool] = mapped_column(Boolean, nullable=False)
    usage_vs_ledger_diff_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    stripe_vs_ledger_diff_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    active_holds_diff_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    grant_backing_diff_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    cogs_vs_ledger_diff_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    report_json: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("status IN ('CLEAN', 'DISCREPANCY_FOUND')", name="ck_recon_status"),
    )


class ApiKey(Base):
    __tablename__ = "api_keys"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    org_id: Mapped[str | None] = mapped_column(
        ForeignKey("organizations.id"), nullable=True, index=True
    )
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    key_prefix: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    key_hash: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    scopes: Mapped[str] = mapped_column(Text, nullable=False)
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    rotated_from_id: Mapped[str | None] = mapped_column(ForeignKey("api_keys.id"), nullable=True)
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )


class BudgetPolicy(Base):
    __tablename__ = "budget_policies"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), nullable=False, index=True)
    project_id: Mapped[str | None] = mapped_column(
        ForeignKey("projects.id"), nullable=True, index=True
    )
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    period_type: Mapped[str] = mapped_column(String(32), nullable=False)
    window_mode: Mapped[str] = mapped_column(String(32), nullable=False, default="CALENDAR_UTC")
    max_spend_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    max_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    max_requests: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    is_enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint(
            "period_type IN ('HOURLY', 'DAILY', 'WEEKLY', 'MONTHLY')",
            name="ck_bp_period_type",
        ),
        CheckConstraint(
            "window_mode IN ('CALENDAR_UTC', 'ROLLING')",
            name="ck_bp_window_mode",
        ),
        CheckConstraint("max_spend_nanos >= 0", name="ck_bp_spend_nonneg"),
        CheckConstraint("max_tokens >= 0", name="ck_bp_tokens_nonneg"),
        CheckConstraint("max_requests >= 0", name="ck_bp_requests_nonneg"),
        CheckConstraint(
            "max_spend_nanos > 0 OR max_tokens > 0 OR max_requests > 0",
            name="ck_bp_has_limit",
        ),
        Index("idx_budget_policies_org_enabled", "org_id", "is_enabled"),
        Index("idx_budget_policies_org_project", "org_id", "project_id"),
    )


class WebhookEndpoint(Base):
    __tablename__ = "webhook_endpoints"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    org_id: Mapped[str | None] = mapped_column(
        ForeignKey("organizations.id"), nullable=True, index=True
    )
    url: Mapped[str] = mapped_column(String(1024), nullable=False)
    description: Mapped[str] = mapped_column(String(256), nullable=False, default="")
    signing_secret: Mapped[str] = mapped_column(String(256), nullable=False)
    events_csv: Mapped[str] = mapped_column(Text, nullable=False, default="*")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (Index("idx_webhook_endpoints_org_active", "org_id", "is_active"),)


class WebhookDelivery(Base):
    __tablename__ = "webhook_deliveries"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    event_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    endpoint_id: Mapped[str] = mapped_column(
        ForeignKey("webhook_endpoints.id"), nullable=False, index=True
    )
    org_id: Mapped[str | None] = mapped_column(
        ForeignKey("organizations.id"), nullable=True, index=True
    )
    event_type: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    dedupe_key: Mapped[str] = mapped_column(String(256), nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING")
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    last_status_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint(
            "status IN ('PENDING', 'DELIVERED', 'RETRYING', 'DEAD_LETTER')",
            name="ck_wh_delivery_status",
        ),
        CheckConstraint("attempt_count >= 0", name="ck_wh_attempt_nonneg"),
        CheckConstraint("max_attempts >= 1", name="ck_wh_max_attempts_pos"),
        UniqueConstraint("endpoint_id", "dedupe_key", name="uq_webhook_delivery_endpoint_dedupe"),
        Index("idx_webhook_deliveries_due", "status", "next_attempt_at"),
    )


class PricingOverride(Base):
    __tablename__ = "pricing_overrides"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), nullable=False, index=True)
    model: Mapped[str] = mapped_column(String(128), nullable=False, default="*")
    description: Mapped[str] = mapped_column(String(256), nullable=False, default="")
    contract_discount_bps: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    input_nanos_per_token: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    output_nanos_per_token: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    cache_write_nanos_per_token: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    cache_read_nanos_per_token: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    reasoning_nanos_per_token: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    compute_nanos_per_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    request_base_nanos: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    tool_call_nanos: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    image_nanos_per_unit: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    image_nanos_per_kilopixel: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    audio_input_nanos_per_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    audio_output_nanos_per_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    video_nanos_per_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    embedding_nanos_per_token: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    batch_discount_bps: Mapped[int | None] = mapped_column(Integer, nullable=True)
    markup_bps: Mapped[int | None] = mapped_column(Integer, nullable=True)
    byok_fee_bps: Mapped[int | None] = mapped_column(Integer, nullable=True)
    byok_flat_fee_nanos: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    effective_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    effective_to: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint(
            "contract_discount_bps BETWEEN 0 AND 10000",
            name="ck_po_contract_disc_bps",
        ),
        CheckConstraint(
            "batch_discount_bps IS NULL OR batch_discount_bps BETWEEN 0 AND 10000",
            name="ck_po_batch_bps",
        ),
        CheckConstraint(
            "markup_bps IS NULL OR markup_bps >= 0",
            name="ck_po_markup_nonneg",
        ),
        CheckConstraint(
            "byok_fee_bps IS NULL OR byok_fee_bps BETWEEN 0 AND 10000",
            name="ck_po_byok_fee_bps",
        ),
        CheckConstraint(
            "byok_flat_fee_nanos IS NULL OR byok_flat_fee_nanos >= 0",
            name="ck_po_byok_flat_nonneg",
        ),
        CheckConstraint(
            "input_nanos_per_token IS NULL OR input_nanos_per_token >= 0",
            name="ck_po_input_nonneg",
        ),
        CheckConstraint(
            "output_nanos_per_token IS NULL OR output_nanos_per_token >= 0",
            name="ck_po_output_nonneg",
        ),
        CheckConstraint(
            "compute_nanos_per_ms IS NULL OR compute_nanos_per_ms >= 0",
            name="ck_po_compute_nonneg",
        ),
        Index(
            "idx_pricing_overrides_lookup",
            "org_id",
            "model",
            "effective_from",
            "effective_to",
        ),
    )


class VolumeDiscountTier(Base):
    __tablename__ = "volume_discount_tiers"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    org_id: Mapped[str | None] = mapped_column(
        ForeignKey("organizations.id"), nullable=True, index=True
    )
    period_type: Mapped[str] = mapped_column(String(32), nullable=False, default="MONTHLY")
    min_spend_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    discount_bps: Mapped[int] = mapped_column(Integer, nullable=False)
    effective_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    effective_to: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint(
            "period_type IN ('DAILY', 'MONTHLY')",
            name="ck_vdt_period_type",
        ),
        CheckConstraint("min_spend_nanos >= 0", name="ck_vdt_min_spend_nonneg"),
        CheckConstraint("discount_bps BETWEEN 0 AND 10000", name="ck_vdt_discount_bps"),
        Index(
            "idx_volume_tiers_lookup",
            "org_id",
            "period_type",
            "min_spend_nanos",
        ),
    )


class AccountBalanceCheckpoint(Base):
    __tablename__ = "account_balance_checkpoints"

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    checkpoint_batch_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    account_id: Mapped[str] = mapped_column(
        ForeignKey("ledger_accounts.id"), nullable=False, index=True
    )
    org_id: Mapped[str | None] = mapped_column(
        ForeignKey("organizations.id"), nullable=True, index=True
    )
    cutoff_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    watermark_line_id: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    is_pure_id_prefix: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    balance_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    line_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("watermark_line_id >= 0", name="ck_ckpt_watermark_nonneg"),
        CheckConstraint("line_count >= 0", name="ck_ckpt_line_count_nonneg"),
        UniqueConstraint(
            "account_id",
            "cutoff_at",
            "watermark_line_id",
            name="uq_ckpt_account_cutoff_watermark",
        ),
        Index("idx_ckpt_account_cutoff_id", "account_id", "cutoff_at", "id"),
    )


class SchemaMigration(Base):
    __tablename__ = "schema_migrations"

    version: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    checksum_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    execution_ms: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    applied_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("execution_ms >= 0", name="ck_schema_migrations_exec_ms_nonneg"),
    )


class PartitionMaintenanceLog(Base):
    __tablename__ = "partition_maintenance_log"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    table_name: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    partition_name: Mapped[str] = mapped_column(String(128), nullable=False)
    action: Mapped[str] = mapped_column(String(32), nullable=False)
    range_start: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    range_end: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    details_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("action IN ('CREATE', 'DETACH')", name="ck_part_maint_action"),
        Index("idx_part_maint_table_created", "table_name", "created_at"),
    )


class BillingInvoice(Base):
    __tablename__ = "billing_invoices"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    invoice_number: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    idempotency_key: Mapped[str | None] = mapped_column(String(256), unique=True, nullable=True)
    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), nullable=False, index=True)
    currency: Mapped[str] = mapped_column(String(16), nullable=False, default="usd")
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="FINALIZED")
    period_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    period_end: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    due_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    # Exact integer nanodollar AR reconciliation bridge
    opening_ar_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    gross_usage_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    volume_discount_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    total_usage_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    prepaid_applied_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    postpaid_ar_accrued_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    other_ar_adjustments_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    period_ar_payments_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    tax_rate_bps: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    tax_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    closing_ar_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    amount_due_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    amount_due_cents: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    ar_reconciliation_diff_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    line_item_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    usage_event_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)

    # Stripe settlement & lifecycle fields
    stripe_payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    stripe_invoice_id: Mapped[str | None] = mapped_column(String(256), nullable=True, index=True)
    payment_journal_entry_id: Mapped[str | None] = mapped_column(
        ForeignKey("journal_entries.id"), nullable=True
    )
    tax_journal_entry_id: Mapped[str | None] = mapped_column(
        ForeignKey("journal_entries.id"), nullable=True
    )
    tax_reversal_journal_entry_id: Mapped[str | None] = mapped_column(
        ForeignKey("journal_entries.id"), nullable=True
    )
    void_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    finalized_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    paid_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    voided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("status IN ('FINALIZED', 'PAID', 'VOID')", name="ck_inv_status"),
        CheckConstraint("period_end > period_start", name="ck_inv_period_order"),
        CheckConstraint("gross_usage_nanos >= 0", name="ck_inv_gross_nonneg"),
        CheckConstraint("volume_discount_nanos >= 0", name="ck_inv_disc_nonneg"),
        CheckConstraint("total_usage_nanos >= 0", name="ck_inv_usage_nonneg"),
        CheckConstraint("prepaid_applied_nanos >= 0", name="ck_inv_prepaid_nonneg"),
        CheckConstraint("postpaid_ar_accrued_nanos >= 0", name="ck_inv_ar_accrued_nonneg"),
        CheckConstraint("other_ar_adjustments_nanos >= 0", name="ck_inv_other_ar_nonneg"),
        CheckConstraint("period_ar_payments_nanos >= 0", name="ck_inv_payments_nonneg"),
        CheckConstraint("tax_rate_bps BETWEEN 0 AND 10000", name="ck_inv_tax_bps_bounds"),
        CheckConstraint("tax_nanos >= 0", name="ck_inv_tax_nonneg"),
        CheckConstraint("amount_due_nanos >= 0", name="ck_inv_due_nanos_nonneg"),
        CheckConstraint("amount_due_cents >= 0", name="ck_inv_due_cents_nonneg"),
        CheckConstraint("line_item_count >= 0", name="ck_inv_line_cnt_nonneg"),
        CheckConstraint("usage_event_count >= 0", name="ck_inv_event_cnt_nonneg"),
        Index("idx_billing_invoices_org_period", "org_id", "period_start", "period_end"),
        Index("idx_billing_invoices_org_status", "org_id", "status"),
    )


class InvoiceLineItem(Base):
    __tablename__ = "invoice_line_items"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    invoice_id: Mapped[str] = mapped_column(
        ForeignKey("billing_invoices.id"), nullable=False, index=True
    )
    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), nullable=False, index=True)
    provider: Mapped[str] = mapped_column(String(64), nullable=False)
    model: Mapped[str] = mapped_column(String(128), nullable=False)
    deployment: Mapped[str] = mapped_column(String(128), nullable=False)
    pricing_version_id: Mapped[str] = mapped_column(
        ForeignKey("pricing_versions.id"), nullable=False
    )
    description: Mapped[str] = mapped_column(String(512), nullable=False)
    event_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    input_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    output_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    reasoning_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    cache_creation_input_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    cache_read_input_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    compute_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    tool_calls: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    image_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    image_kilopixels: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    audio_input_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    audio_output_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    video_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    embedding_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    gross_amount_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    volume_discount_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    net_amount_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("event_count >= 0", name="ck_ili_event_cnt_nonneg"),
        CheckConstraint("gross_amount_nanos >= 0", name="ck_ili_gross_nonneg"),
        CheckConstraint("volume_discount_nanos >= 0", name="ck_ili_disc_nonneg"),
        CheckConstraint("net_amount_nanos >= 0", name="ck_ili_net_nonneg"),
        CheckConstraint("amount_cents >= 0", name="ck_ili_cents_nonneg"),
        UniqueConstraint(
            "invoice_id",
            "provider",
            "model",
            "deployment",
            "pricing_version_id",
            name="uq_invoice_line_group",
        ),
    )


class AutoTopupConfig(Base):
    """Per-organization prepaid low-balance auto-topup policy & in-flight cooldown lock state."""

    __tablename__ = "auto_topup_configs"

    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), primary_key=True)
    is_enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    auto_topup_threshold_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    auto_topup_amount_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    monthly_topup_cap_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    cooldown_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=300)
    currency: Mapped[str] = mapped_column(String(16), nullable=False, default="usd")
    stripe_customer_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    stripe_payment_method_id: Mapped[str | None] = mapped_column(String(256), nullable=True)

    # Durable in-flight & cooldown concurrency lock state
    active_attempt_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    in_flight_lock_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_triggered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_succeeded_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_failed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_failure_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint("auto_topup_threshold_nanos >= 0", name="ck_atu_cfg_threshold_nonneg"),
        CheckConstraint("auto_topup_amount_nanos >= 0", name="ck_atu_cfg_amount_nonneg"),
        CheckConstraint("monthly_topup_cap_nanos >= 0", name="ck_atu_cfg_monthly_cap_nonneg"),
        CheckConstraint("cooldown_seconds >= 0", name="ck_atu_cfg_cooldown_nonneg"),
    )


class AutoTopupAttempt(Base):
    """Idempotent audit log of every automated low-balance prepaid recharge attempt."""

    __tablename__ = "auto_topup_attempts"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(256), unique=True, nullable=False)
    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), nullable=False, index=True)
    trigger_source: Mapped[str] = mapped_column(String(64), nullable=False)
    trigger_reference_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    available_balance_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    threshold_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    requested_amount_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    requested_amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    currency: Mapped[str] = mapped_column(String(16), nullable=False, default="usd")
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING")
    stripe_payment_intent_id: Mapped[str | None] = mapped_column(
        String(256), unique=True, nullable=True
    )
    stripe_event_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    journal_entry_id: Mapped[str | None] = mapped_column(
        ForeignKey("journal_entries.id"), nullable=True
    )
    failure_code: Mapped[str | None] = mapped_column(String(128), nullable=True)
    failure_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        CheckConstraint(
            "status IN ('PENDING', 'CHARGING', 'SUCCEEDED', 'FAILED', 'CANCELED')",
            name="ck_atu_att_status",
        ),
        CheckConstraint("requested_amount_nanos > 0", name="ck_atu_att_amount_nanos_pos"),
        CheckConstraint("requested_amount_cents > 0", name="ck_atu_att_amount_cents_pos"),
        Index("idx_atu_attempts_org_created", "org_id", "created_at"),
        Index("idx_atu_attempts_org_status", "org_id", "status"),
    )


class CreditMemo(Base):
    """Append-only, operator-authenticated credit-memo & AR write-off audit record."""

    __tablename__ = "credit_memos"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(256), unique=True, nullable=False)
    org_id: Mapped[str] = mapped_column(ForeignKey("organizations.id"), nullable=False, index=True)
    memo_type: Mapped[str] = mapped_column(String(32), nullable=False)
    reason_code: Mapped[str] = mapped_column(String(64), nullable=False)
    reason_detail: Mapped[str] = mapped_column(Text, nullable=False)
    operator_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    invoice_id: Mapped[str | None] = mapped_column(
        ForeignKey("billing_invoices.id"), nullable=True, index=True
    )
    reference_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    amount_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False)
    tax_adjustment_nanos: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    credit_grant_id: Mapped[str | None] = mapped_column(
        ForeignKey("credit_grants.id"), nullable=True
    )
    journal_entry_id: Mapped[str] = mapped_column(ForeignKey("journal_entries.id"), nullable=False)
    effective_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        CheckConstraint(
            "memo_type IN ('PREPAID_CREDIT', 'AR_CREDIT_MEMO', 'AR_WRITEOFF')",
            name="ck_cm_memo_type",
        ),
        CheckConstraint(
            "reason_code IN ('SLA_BREACH', 'BILLING_ERROR', 'SERVICE_OUTAGE', 'GOODWILL', "
            "'BAD_DEBT_WRITEOFF', 'DUPLICATE_CHARGE', 'CONTRACT_ADJUSTMENT')",
            name="ck_cm_reason_code",
        ),
        CheckConstraint("amount_nanos > 0", name="ck_cm_amount_pos"),
        CheckConstraint("tax_adjustment_nanos >= 0", name="ck_cm_tax_adj_nonneg"),
        Index("idx_credit_memos_org_created", "org_id", "created_at"),
    )
