from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class CreateOrgRequest(BaseModel):
    org_id: str = Field(..., min_length=2, max_length=120)
    name: str = Field(..., min_length=1, max_length=250)
    spend_limit_usd: str = "0"
    postpaid_credit_limit_usd: str = "0"
    low_balance_threshold_usd: str = "0"
    soft_alert_threshold_bps: int = Field(8000, ge=0, le=10000)


class GrantCreditsRequest(BaseModel):
    amount_usd: str
    grant_type: str = Field("PREPAID", pattern="^(PREPAID|PROMOTIONAL)$")
    expires_at: datetime | None = None
    idempotency_key: str | None = None
    reference_id: str | None = None
    tax_rate_bps: int = Field(default=0, ge=0, le=10000)
    tax_usd: str = "0"


class PlaceHoldRequest(BaseModel):
    org_id: str
    model: str
    estimated_max_usd: str | None = None
    estimated_input_tokens: int = Field(default=0, ge=0)
    max_output_tokens: int = Field(default=0, ge=0)
    estimated_reasoning_tokens: int = Field(default=0, ge=0)
    estimated_compute_ms: int = Field(default=0, ge=0)
    estimated_image_count: int = Field(default=0, ge=0)
    estimated_image_kilopixels: int = Field(default=0, ge=0)
    estimated_image_megapixels: str | None = None
    estimated_audio_input_ms: int = Field(default=0, ge=0)
    estimated_audio_output_ms: int = Field(default=0, ge=0)
    estimated_video_ms: int = Field(default=0, ge=0)
    estimated_embedding_tokens: int = Field(default=0, ge=0)
    tool_calls: int = Field(default=0, ge=0)
    is_batch: bool = False
    is_byok: bool = False
    provider: str | None = None
    deployment: str | None = None
    project_id: str | None = None
    end_user_id: str | None = None
    agent_run_id: str | None = None
    agent_run_limit_usd: str | None = None
    metadata: dict[str, Any] | None = None
    idempotency_key: str
    ttl_seconds: int | None = Field(default=None, ge=1, le=86400)


class ReleaseHoldRequest(BaseModel):
    reason: str = "client_released"
    org_id: str | None = None


class EstimateCostRequest(BaseModel):
    model: str
    org_id: str | None = None
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    reasoning_tokens: int = Field(default=0, ge=0)
    cache_creation_input_tokens: int = Field(default=0, ge=0)
    cache_read_input_tokens: int = Field(default=0, ge=0)
    compute_ms: int = Field(default=0, ge=0)
    tool_calls: int = Field(default=0, ge=0)
    image_count: int = Field(default=0, ge=0)
    image_kilopixels: int = Field(default=0, ge=0)
    image_megapixels: str | None = None
    audio_input_ms: int = Field(default=0, ge=0)
    audio_output_ms: int = Field(default=0, ge=0)
    video_ms: int = Field(default=0, ge=0)
    embedding_tokens: int = Field(default=0, ge=0)
    is_batch: bool = False
    is_byok: bool = False
    as_of: datetime | None = None


class IngestUsageRequest(BaseModel):
    org_id: str
    idempotency_key: str
    request_id: str
    model: str
    provider: str | None = None
    deployment: str = "cloud-api"
    project_id: str | None = None
    end_user_id: str | None = None
    agent_run_id: str | None = None
    agent_run_limit_usd: str | None = None
    metadata: dict[str, Any] | None = None
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    reasoning_tokens: int = Field(default=0, ge=0)
    cache_creation_input_tokens: int = Field(default=0, ge=0)
    cache_read_input_tokens: int = Field(default=0, ge=0)
    compute_ms: int = Field(default=0, ge=0)
    tool_calls: int = Field(default=0, ge=0)
    image_count: int = Field(default=0, ge=0)
    image_kilopixels: int = Field(default=0, ge=0)
    image_megapixels: str | None = None
    audio_input_ms: int = Field(default=0, ge=0)
    audio_output_ms: int = Field(default=0, ge=0)
    video_ms: int = Field(default=0, ge=0)
    embedding_tokens: int = Field(default=0, ge=0)
    is_batch: bool = False
    is_byok: bool | None = None
    hold_id: str | None = None
    event_timestamp: datetime | None = None


class PublishPricingRequest(BaseModel):
    model: str
    provider: str | None = None
    billing_mode: str = Field(
        default="PER_TOKEN", pattern="^(PER_TOKEN|PER_SECOND|HYBRID|MULTIMODAL)$"
    )
    input_usd_per_mtok: str = "0"
    output_usd_per_mtok: str = "0"
    cache_write_usd_per_mtok: str = "0"
    cache_read_usd_per_mtok: str = "0"
    reasoning_usd_per_mtok: str = "0"
    compute_usd_per_hour: str = "0"
    request_base_usd: str = "0"
    tool_call_usd: str = "0.01"
    image_usd_per_unit: str = "0"
    image_usd_per_megapixel: str = "0"
    audio_input_usd_per_minute: str = "0"
    audio_output_usd_per_minute: str = "0"
    video_usd_per_second: str = "0"
    embedding_usd_per_mtok: str = "0"
    batch_discount_bps: int = Field(5000, ge=0, le=10000)
    long_context_threshold: int = Field(0, ge=0)
    long_context_multiplier_bps: int = Field(20_000, ge=0)
    markup_bps: int = Field(0, ge=0)
    cogs_ratio_bps: int = Field(10_000, ge=0)
    byok_fee_bps: int = Field(500, ge=0, le=10000)
    byok_flat_fee_usd: str = "0"
    effective_from: datetime


class PublishPricingOverrideRequest(BaseModel):
    model: str = Field(default="*", min_length=1, max_length=120)
    description: str = Field(default="", max_length=256)
    contract_discount_bps: int = Field(default=0, ge=0, le=10000)
    input_usd_per_mtok: str | None = None
    output_usd_per_mtok: str | None = None
    cache_write_usd_per_mtok: str | None = None
    cache_read_usd_per_mtok: str | None = None
    reasoning_usd_per_mtok: str | None = None
    compute_usd_per_hour: str | None = None
    request_base_usd: str | None = None
    tool_call_usd: str | None = None
    image_usd_per_unit: str | None = None
    image_usd_per_megapixel: str | None = None
    audio_input_usd_per_minute: str | None = None
    audio_output_usd_per_minute: str | None = None
    video_usd_per_second: str | None = None
    embedding_usd_per_mtok: str | None = None
    batch_discount_bps: int | None = Field(default=None, ge=0, le=10000)
    markup_bps: int | None = Field(default=None, ge=0)
    byok_fee_bps: int | None = Field(default=None, ge=0, le=10000)
    byok_flat_fee_usd: str | None = None
    effective_from: datetime


class VolumeTierItem(BaseModel):
    min_spend_usd: str
    discount_bps: int = Field(..., ge=0, le=10000)


class PublishVolumeTiersRequest(BaseModel):
    period_type: str = Field(default="MONTHLY", pattern="^(DAILY|MONTHLY)$")
    tiers: list[VolumeTierItem] = Field(..., min_length=1, max_length=50)
    effective_from: datetime


class RunReconciliationRequest(BaseModel):
    external_stripe_net_settled_usd: str | None = None


class SimulateChaosRequest(BaseModel):
    org_id: str = "org_acme_demo"
    concurrency: int = Field(default=60, ge=5, le=500)
    scenario: str = Field(
        default="concurrency_holds",
        pattern="^(concurrency_holds|duplicate_webhooks|chargeback_lifecycle)$",
    )


class DemoStripeWebhookRequest(BaseModel):
    org_id: str
    event_type: str = Field(
        ...,
        pattern="^(invoice\\.paid|payment_intent\\.succeeded|charge\\.refunded|charge\\.dispute\\.created|charge\\.dispute\\.won|charge\\.dispute\\.lost)$",
    )
    amount_usd: str
    event_id: str | None = None
    auto_freeze: bool = True


class CreateOrgApiKeyRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=250)
    scopes: list[str] | None = None
    expires_at: datetime | None = None


class CreateApiKeyRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=250)
    org_id: str | None = None
    scopes: list[str] | None = None
    expires_at: datetime | None = None


class RotateApiKeyRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=250)
    scopes: list[str] | None = None
    expires_at: datetime | None = None
    clear_expiry: bool = False


class CreateProjectRequest(BaseModel):
    project_id: str = Field(..., min_length=2, max_length=120)
    name: str = Field(..., min_length=1, max_length=250)
    spend_limit_usd: str = "0"
    default_agent_run_limit_usd: str = "0"
    metadata: dict[str, Any] | None = None


class FreezeProjectRequest(BaseModel):
    is_frozen: bool = True


class CreateBudgetPolicyRequest(BaseModel):
    policy_id: str | None = Field(default=None, min_length=2, max_length=120)
    name: str = Field(..., min_length=1, max_length=250)
    period_type: str = Field(..., pattern="^(HOURLY|DAILY|WEEKLY|MONTHLY)$")
    window_mode: str = Field(default="CALENDAR_UTC", pattern="^(CALENDAR_UTC|ROLLING)$")
    project_id: str | None = None
    max_spend_usd: str = "0"
    max_tokens: int = Field(default=0, ge=0)
    max_requests: int = Field(default=0, ge=0)
    is_enabled: bool = True
    as_of: datetime | None = None


class ToggleBudgetPolicyRequest(BaseModel):
    is_enabled: bool = True
    as_of: datetime | None = None


class FreezeOrgRequest(BaseModel):
    is_frozen: bool = True
    reason: str = "admin_action"
    idempotency_key: str | None = None


class UpdateOrgAlertsRequest(BaseModel):
    spend_limit_usd: str | None = None
    low_balance_threshold_usd: str | None = None
    soft_alert_threshold_bps: int | None = Field(default=None, ge=0, le=10000)


class CreateWebhookEndpointRequest(BaseModel):
    url: str = Field(..., min_length=8, max_length=1024)
    org_id: str | None = None
    events: list[str] | None = None
    description: str = Field(default="", max_length=250)
    signing_secret: str | None = Field(default=None, min_length=12, max_length=250)


class ToggleWebhookEndpointRequest(BaseModel):
    is_active: bool = True


class DispatchDueWebhooksRequest(BaseModel):
    as_of: datetime | None = None
    limit: int = Field(default=100, ge=1, le=500)


class CreateCheckpointsRequest(BaseModel):
    cutoff_at: datetime | None = None
    org_id: str | None = Field(default=None, min_length=1, max_length=120)
    account_ids: list[str] | None = Field(default=None, max_length=500)


class ApplyMigrationsRequest(BaseModel):
    target_version: str | None = Field(default=None, min_length=1, max_length=64)


class EnsurePartitionsRequest(BaseModel):
    table_name: str = Field(..., pattern="^(ledger_lines|usage_events)$")
    reference_time: datetime | None = None
    months_back: int = Field(default=0, ge=0, le=60)
    months_ahead: int = Field(default=3, ge=0, le=60)
    dry_run: bool = False


class RevokeLeasesRequest(BaseModel):
    reason: str = Field(default="admin_revoked", min_length=1, max_length=200)
    mark_frozen: bool = False


class FlushRollupRequest(BaseModel):
    max_events: int = Field(default=10_000, ge=1, le=100_000)


class CloseBillingPeriodRequest(BaseModel):
    period_start: datetime
    period_end: datetime
    due_days: int = Field(default=30, ge=0, le=365)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=240)
    stripe_customer_id: str | None = Field(default=None, min_length=1, max_length=240)
    currency: str = Field(default="usd", pattern="^[a-zA-Z]{3}$")
    tax_rate_bps: int = Field(default=0, ge=0, le=10000)


class VoidInvoiceRequest(BaseModel):
    reason: str = Field(default="admin_voided", min_length=1, max_length=300)


class MarkInvoicePaidRequest(BaseModel):
    stripe_invoice_id: str | None = Field(default=None, min_length=1, max_length=240)
    payment_journal_entry_id: str | None = Field(default=None, min_length=1, max_length=120)
    paid_at: datetime | None = None


class ConfigureAutoTopupRequest(BaseModel):
    is_enabled: bool = True
    auto_topup_threshold_usd: str
    auto_topup_amount_usd: str
    monthly_topup_cap_usd: str = "0"
    cooldown_seconds: int = Field(default=300, ge=0, le=86400)
    stripe_customer_id: str | None = Field(default=None, min_length=1, max_length=240)
    stripe_payment_method_id: str | None = Field(default=None, min_length=1, max_length=240)
    currency: str = Field(default="usd", pattern="^[a-zA-Z]{3}$")


class TriggerAutoTopupRequest(BaseModel):
    trigger_source: str = Field(default="manual_evaluate", min_length=1, max_length=64)
    trigger_reference_id: str | None = Field(default=None, min_length=1, max_length=240)


class ReleaseAutoTopupLockRequest(BaseModel):
    reason: str = Field(default="admin_released", min_length=1, max_length=240)


class CreateCreditMemoRequest(BaseModel):
    memo_type: str = Field(..., pattern="^(PREPAID_CREDIT|AR_CREDIT_MEMO|AR_WRITEOFF)$")
    amount_usd: str
    tax_adjustment_usd: str = "0"
    reason_code: str = Field(
        ...,
        pattern="^(SLA_BREACH|BILLING_ERROR|SERVICE_OUTAGE|GOODWILL|BAD_DEBT_WRITEOFF|DUPLICATE_CHARGE|CONTRACT_ADJUSTMENT)$",
    )
    reason_detail: str = Field(..., min_length=3, max_length=1000)
    idempotency_key: str = Field(..., min_length=1, max_length=240)
    invoice_id: str | None = Field(default=None, min_length=1, max_length=120)
    reference_id: str | None = Field(default=None, min_length=1, max_length=240)
    expires_at: datetime | None = None
    effective_at: datetime | None = None
