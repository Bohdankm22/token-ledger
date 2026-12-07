from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


class CreateOrgRequest(BaseModel):
    org_id: str = Field(..., min_length=2, max_length=120)
    name: str = Field(..., min_length=1, max_length=250)
    spend_limit_usd: str = "0"
    postpaid_credit_limit_usd: str = "0"
    soft_alert_threshold_bps: int = Field(8000, ge=0, le=10000)


class GrantCreditsRequest(BaseModel):
    amount_usd: str
    grant_type: str = Field("PREPAID", pattern="^(PREPAID|PROMOTIONAL)$")
    expires_at: datetime | None = None
    idempotency_key: str | None = None
    reference_id: str | None = None


class PlaceHoldRequest(BaseModel):
    org_id: str
    model: str
    estimated_max_usd: str
    idempotency_key: str
    ttl_seconds: int | None = Field(default=None, ge=1, le=86400)


class ReleaseHoldRequest(BaseModel):
    reason: str = "client_released"
    org_id: str | None = None


class IngestUsageRequest(BaseModel):
    org_id: str
    idempotency_key: str
    request_id: str
    model: str
    input_tokens: int = Field(ge=0)
    output_tokens: int = Field(ge=0)
    cache_creation_input_tokens: int = Field(default=0, ge=0)
    cache_read_input_tokens: int = Field(default=0, ge=0)
    tool_calls: int = Field(default=0, ge=0)
    is_batch: bool = False
    hold_id: str | None = None
    event_timestamp: datetime | None = None


class PublishPricingRequest(BaseModel):
    model: str
    input_usd_per_mtok: str
    output_usd_per_mtok: str
    cache_write_usd_per_mtok: str
    cache_read_usd_per_mtok: str
    tool_call_usd: str = "0.01"
    batch_discount_bps: int = Field(5000, ge=0, le=10000)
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
