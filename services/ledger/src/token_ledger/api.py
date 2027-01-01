"""FastAPI HTTP service exposing TokenLedger billing, holds, metering, Stripe webhooks & reconciliation."""

from __future__ import annotations

import asyncio
import hmac
import json
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import InvalidOperation

from fastapi import FastAPI, Header, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from sqlalchemy import func, select

from token_ledger.admission_backend import (
    HoldAdmissionBackend,
    PostgresHoldAdmissionBackend,
    QuotaTrancheLeaseBackend,
)
from token_ledger.attribution_service import AttributionService, parse_metadata
from token_ledger.auth_service import (
    SCOPE_ADMIN,
    SCOPE_HOLDS_WRITE,
    SCOPE_ORG_READ,
    SCOPE_USAGE_WRITE,
    AuthPrincipal,
    AuthService,
    serialize_api_key,
)
from token_ledger.auto_topup_service import (
    AutoTopupCharger,
    AutoTopupService,
    DeferredWebhookCharger,
    StripePaymentIntentCharger,
    serialize_auto_topup_attempt,
)
from token_ledger.budget_service import BudgetService
from token_ledger.config import Settings, settings
from token_ledger.credits_service import CreditsService, serialize_credit_memo
from token_ledger.db import Database
from token_ledger.errors import (
    DemoDisabledError,
    EntityNotFoundError,
    InvalidRequestError,
    PricingNotFoundError,
    TenantIsolationError,
    TokenLedgerError,
)
from token_ledger.gateway_service import GatewayService
from token_ledger.holds_service import HoldsService
from token_ledger.invoice_service import InvoiceService, serialize_invoice
from token_ledger.ledger_service import (
    LedgerService,
    is_confidential_cogs_account,
)
from token_ledger.metering_service import MeteringService
from token_ledger.migrations import MigrationRunner
from token_ledger.models import (
    AccountBalanceCheckpoint,
    CreditGrant,
    CreditHold,
    JournalEntry,
    LedgerLine,
    Organization,
    PricingOverride,
    StripeEvent,
    UsageEvent,
    VolumeDiscountTier,
)
from token_ledger.money import (
    NANO_PER_CENT,
    compute_gross_margin_bps,
    nanos_to_usd_str,
    usd_to_nanos,
)
from token_ledger.partition_manager import PARTITIONED_TABLE_SPECS, PartitionManager
from token_ledger.pricing_service import PricingService
from token_ledger.reconciliation_service import ReconciliationService
from token_ledger.rollup_service import (
    DurableJsonlUsageSink,
    InMemoryUsageSink,
    RollupSettlementService,
    UsageSink,
)
from token_ledger.schemas import (
    ApplyMigrationsRequest,
    CloseBillingPeriodRequest,
    ConfigureAutoTopupRequest,
    CreateApiKeyRequest,
    CreateBudgetPolicyRequest,
    CreateCheckpointsRequest,
    CreateCreditMemoRequest,
    CreateOrgApiKeyRequest,
    CreateOrgRequest,
    CreateProjectRequest,
    CreateWebhookEndpointRequest,
    DemoStripeWebhookRequest,
    DispatchDueWebhooksRequest,
    EnsurePartitionsRequest,
    EstimateCostRequest,
    FlushRollupRequest,
    FreezeOrgRequest,
    FreezeProjectRequest,
    GrantCreditsRequest,
    IngestUsageRequest,
    MarkInvoicePaidRequest,
    PlaceHoldRequest,
    PublishPricingOverrideRequest,
    PublishPricingRequest,
    PublishVolumeTiersRequest,
    ReleaseAutoTopupLockRequest,
    ReleaseHoldRequest,
    RevokeLeasesRequest,
    RotateApiKeyRequest,
    RunReconciliationRequest,
    SimulateChaosRequest,
    ToggleBudgetPolicyRequest,
    ToggleWebhookEndpointRequest,
    TriggerAutoTopupRequest,
    UpdateOrgAlertsRequest,
    VoidInvoiceRequest,
)
from token_ledger.stripe_service import StripeService, sign_stripe_payload
from token_ledger.webhook_dispatcher import (
    EVENT_ORG_FROZEN,
    WebhookDispatcher,
    serialize_delivery,
    serialize_endpoint,
)


@dataclass
class LedgerContainer:
    db: Database
    auth: AuthService
    attribution: AttributionService
    budgets: BudgetService
    webhooks: WebhookDispatcher
    ledger: LedgerService
    credits: CreditsService
    holds: HoldsService
    pricing: PricingService
    metering: MeteringService
    gateway: GatewayService
    stripe: StripeService
    reconciliation: ReconciliationService
    migrations: MigrationRunner
    partitions: PartitionManager
    admission: HoldAdmissionBackend
    rollup: RollupSettlementService
    invoices: InvoiceService
    auto_topup: AutoTopupService


def _parse_usd_nanos(value: str, field_name: str = "amount_usd") -> int:
    try:
        return usd_to_nanos(value)
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise InvalidRequestError(
            f"Invalid USD decimal string for '{field_name}': {value!r}"
        ) from exc


def _serialize_pricing_override(po: PricingOverride) -> dict[str, object]:
    return {
        "id": po.id,
        "org_id": po.org_id,
        "model": po.model,
        "description": po.description,
        "contract_discount_bps": po.contract_discount_bps,
        "input_nanos_per_token": po.input_nanos_per_token,
        "output_nanos_per_token": po.output_nanos_per_token,
        "cache_write_nanos_per_token": po.cache_write_nanos_per_token,
        "cache_read_nanos_per_token": po.cache_read_nanos_per_token,
        "reasoning_nanos_per_token": po.reasoning_nanos_per_token,
        "compute_nanos_per_ms": po.compute_nanos_per_ms,
        "request_base_nanos": po.request_base_nanos,
        "tool_call_nanos": po.tool_call_nanos,
        "image_nanos_per_unit": po.image_nanos_per_unit,
        "image_nanos_per_kilopixel": po.image_nanos_per_kilopixel,
        "audio_input_nanos_per_ms": po.audio_input_nanos_per_ms,
        "audio_output_nanos_per_ms": po.audio_output_nanos_per_ms,
        "video_nanos_per_ms": po.video_nanos_per_ms,
        "embedding_nanos_per_token": po.embedding_nanos_per_token,
        "batch_discount_bps": po.batch_discount_bps,
        "markup_bps": po.markup_bps,
        "byok_fee_bps": po.byok_fee_bps,
        "byok_flat_fee_nanos": po.byok_flat_fee_nanos,
        "effective_from": po.effective_from.isoformat(),
        "effective_to": po.effective_to.isoformat() if po.effective_to else None,
        "created_at": po.created_at.isoformat(),
    }


def _serialize_volume_tier(vdt: VolumeDiscountTier) -> dict[str, object]:
    return {
        "id": vdt.id,
        "org_id": vdt.org_id,
        "period_type": vdt.period_type,
        "min_spend_nanos": vdt.min_spend_nanos,
        "min_spend_nanos_str": str(vdt.min_spend_nanos),
        "min_spend_usd": nanos_to_usd_str(vdt.min_spend_nanos),
        "discount_bps": vdt.discount_bps,
        "effective_from": vdt.effective_from.isoformat(),
        "effective_to": vdt.effective_to.isoformat() if vdt.effective_to else None,
        "created_at": vdt.created_at.isoformat(),
    }


def _serialize_checkpoint(ckpt: AccountBalanceCheckpoint) -> dict[str, object]:
    cutoff = (
        ckpt.cutoff_at.replace(tzinfo=UTC)
        if ckpt.cutoff_at.tzinfo is None
        else ckpt.cutoff_at.astimezone(UTC)
    )
    created = (
        ckpt.created_at.replace(tzinfo=UTC)
        if ckpt.created_at.tzinfo is None
        else ckpt.created_at.astimezone(UTC)
    )
    return {
        "checkpoint_id": ckpt.id,
        "checkpoint_batch_id": ckpt.checkpoint_batch_id,
        "account_id": ckpt.account_id,
        "org_id": ckpt.org_id,
        "cutoff_at": cutoff.isoformat(),
        "watermark_line_id": ckpt.watermark_line_id,
        "is_pure_id_prefix": ckpt.is_pure_id_prefix,
        "balance_nanos": ckpt.balance_nanos,
        "balance_nanos_str": str(ckpt.balance_nanos),
        "balance_usd": nanos_to_usd_str(ckpt.balance_nanos),
        "line_count": ckpt.line_count,
        "created_at": created.isoformat(),
    }


def build_container(cfg: Settings | None = None) -> LedgerContainer:
    c = cfg or settings
    db = Database(
        c.database_url,
        pool_size=c.db_pool_size,
        max_overflow=c.db_max_overflow,
    )
    auth = AuthService(db)
    attribution = AttributionService(db)
    budgets = BudgetService(db)
    webhooks = WebhookDispatcher(db)
    ledger = LedgerService(
        db,
        usage_revenue_shards=c.usage_revenue_shards,
        stripe_clearing_shards=c.stripe_clearing_shards,
    )
    credits = CreditsService(db, ledger)
    admission: HoldAdmissionBackend
    if c.hold_admission_backend == "quota_lease":
        admission = QuotaTrancheLeaseBackend(
            tranche_size_nanos=c.quota_lease_tranche_nanos,
            lease_ttl_seconds=c.quota_lease_ttl_seconds,
            max_local_hold_nanos=c.quota_lease_max_hold_nanos,
        )
    else:
        admission = PostgresHoldAdmissionBackend()

    async def _on_org_freeze_change(oid: str, frozen: bool) -> None:
        if frozen:
            await admission.revoke_org_leases(oid, reason="org_frozen", mark_frozen=True)
        else:
            await admission.unfreeze_org(oid)

    ledger.register_freeze_listener(_on_org_freeze_change)

    stripe = StripeService(
        db,
        ledger,
        webhook_secret=c.stripe_webhook_secret,
        require_custom_secret=(c.app_env.strip().lower() == "production"),
        webhooks=webhooks,
        admission_backend=admission,
    )
    topup_charger: AutoTopupCharger = (
        StripePaymentIntentCharger(
            secret_key=c.stripe_secret_key,
            api_base_url=c.stripe_api_base_url,
        )
        if c.stripe_secret_key
        else DeferredWebhookCharger()
    )
    auto_topup = AutoTopupService(
        db,
        stripe,
        charger=topup_charger,
        in_flight_ttl_seconds=c.auto_topup_in_flight_ttl_seconds,
    )
    holds = HoldsService(
        db,
        ledger,
        credits,
        default_ttl_seconds=c.default_hold_ttl_seconds,
        webhooks=webhooks,
        admission_backend=admission,
        auto_topup=auto_topup,
    )
    pricing = PricingService(db)
    metering = MeteringService(
        db,
        ledger,
        credits,
        holds,
        pricing,
        webhooks=webhooks,
        auto_topup=auto_topup,
    )
    gateway = GatewayService(
        db,
        pricing,
        holds,
        metering,
        upstream_base_url=c.gateway_upstream_base_url,
        upstream_api_key=c.gateway_upstream_api_key,
        timeout_seconds=c.gateway_timeout_seconds,
        allow_upstream_override=c.gateway_allow_upstream_override,
        default_max_output_tokens=c.gateway_default_max_output_tokens,
        default_hold_compute_ms=c.gateway_default_hold_compute_ms,
    )
    reconciliation = ReconciliationService(db, ledger, webhooks=webhooks)
    migrations = MigrationRunner(db)
    partitions = PartitionManager(db)
    usage_sink: UsageSink = (
        DurableJsonlUsageSink(c.usage_sink_jsonl_path)
        if c.usage_sink_jsonl_path
        else InMemoryUsageSink()
    )
    rollup = RollupSettlementService(
        db,
        ledger,
        credits,
        holds,
        pricing,
        metering,
        sink=usage_sink,
        window_seconds=c.rollup_window_seconds,
    )
    invoices = InvoiceService(db, ledger)
    return LedgerContainer(
        db=db,
        auth=auth,
        attribution=attribution,
        budgets=budgets,
        webhooks=webhooks,
        ledger=ledger,
        credits=credits,
        holds=holds,
        pricing=pricing,
        metering=metering,
        gateway=gateway,
        stripe=stripe,
        reconciliation=reconciliation,
        migrations=migrations,
        partitions=partitions,
        admission=admission,
        rollup=rollup,
        invoices=invoices,
        auto_topup=auto_topup,
    )


def create_app(cfg: Settings | None = None) -> FastAPI:
    c = cfg or settings
    container = build_container(c)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await container.db.init_schema()
        await container.ledger.bootstrap_system_accounts()
        await container.pricing.bootstrap_default_catalog()
        yield
        await container.db.dispose()

    app = FastAPI(
        title="TokenLedger API",
        version="0.2.0",
        description="Double-entry, idempotent usage metering, pre-flight credit holds & Stripe reconciliation for LLM billing.",
        lifespan=lifespan,
    )
    app.state.container = container

    origins = [o.strip() for o in c.cors_origins.split(",") if o.strip()]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins or ["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    expected_root_key = c.api_key

    def _principal(req: Request) -> AuthPrincipal:
        p = getattr(req.state, "principal", None)
        if isinstance(p, AuthPrincipal):
            return p
        return AuthPrincipal(
            key_id="open_dev",
            org_id=None,
            scopes=frozenset({SCOPE_ADMIN}),
            auth_source="open_dev",
        )

    @app.middleware("http")
    async def _api_key_guard(request: Request, call_next):  # type: ignore[no-untyped-def]
        path = request.url.path
        if (
            request.method == "OPTIONS"
            or path in ("/health", "/ready", "/docs", "/openapi.json", "/redoc")
            or path == "/v1/webhooks/stripe"
        ):
            return await call_next(request)

        provided = (request.headers.get("X-API-Key") or "").strip()
        if not provided:
            auth_header = request.headers.get("Authorization") or ""
            if auth_header.startswith("Bearer "):
                provided = auth_header[7:].strip()

        if provided:
            if expected_root_key and hmac.compare_digest(provided, expected_root_key):
                request.state.principal = AuthPrincipal(
                    key_id="root_env_key",
                    org_id=None,
                    scopes=frozenset({SCOPE_ADMIN}),
                    auth_source="root_env",
                )
                return await call_next(request)
            try:
                request.state.principal = await container.auth.authenticate_token(provided)
                return await call_next(request)
            except TokenLedgerError as exc:
                return JSONResponse(
                    status_code=exc.status_code,
                    content={"error": exc.error_code, "detail": exc.message},
                )

        if expected_root_key or c.require_auth:
            return JSONResponse(
                status_code=401,
                content={"error": "unauthorized", "detail": "Invalid or missing API key."},
            )

        request.state.principal = AuthPrincipal(
            key_id="open_dev",
            org_id=None,
            scopes=frozenset({SCOPE_ADMIN}),
            auth_source="open_dev",
        )
        return await call_next(request)

    @app.exception_handler(TokenLedgerError)
    async def _domain_error_handler(_req: Request, exc: TokenLedgerError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.error_code, "detail": exc.message},
        )

    @app.get("/health")
    async def health() -> dict[str, object]:
        return {
            "status": "ok",
            "service": "token-ledger",
            "environment": c.app_env,
            "demo_endpoints_enabled": c.enable_demo_endpoints,
        }

    @app.get("/ready", response_model=None)
    async def ready() -> dict[str, object] | JSONResponse:
        db_ok = await container.db.ping()
        backend = "sqlite" if container.db.is_sqlite else "postgresql"
        if not db_ok:
            return JSONResponse(
                status_code=503,
                content={"status": "unavailable", "database": backend},
            )
        return {"status": "ready", "database": backend}

    # --- Scoped API Keys & RBAC ---
    @app.get("/v1/auth/whoami")
    async def auth_whoami(request: Request) -> dict[str, object]:
        p = _principal(request)
        return {
            "key_id": p.key_id,
            "org_id": p.org_id,
            "scopes": sorted(p.scopes),
            "is_admin": p.is_admin,
            "auth_source": p.auth_source,
        }

    @app.post("/v1/orgs/{org_id}/api-keys", status_code=201)
    async def create_org_api_key(
        org_id: str, body: CreateOrgApiKeyRequest, request: Request
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ADMIN)
        issued = await container.auth.create_api_key(
            name=body.name,
            org_id=org_id,
            scopes=body.scopes,
            expires_at=body.expires_at,
        )
        return {
            **serialize_api_key(issued.record),
            "api_key": issued.plaintext_key,
        }

    @app.get("/v1/orgs/{org_id}/api-keys")
    async def list_org_api_keys(org_id: str, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        async with container.db.session_factory() as session:
            if await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
        keys = await container.auth.list_api_keys(org_id=org_id)
        return {"api_keys": [serialize_api_key(k) for k in keys]}

    @app.post("/v1/api-keys", status_code=201)
    async def create_api_key(body: CreateApiKeyRequest, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ADMIN)
        issued = await container.auth.create_api_key(
            name=body.name,
            org_id=body.org_id,
            scopes=body.scopes,
            expires_at=body.expires_at,
        )
        return {
            **serialize_api_key(issued.record),
            "api_key": issued.plaintext_key,
        }

    @app.get("/v1/api-keys")
    async def list_all_api_keys(request: Request, org_id: str | None = None) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ADMIN)
        keys = await container.auth.list_api_keys(org_id=org_id)
        return {"api_keys": [serialize_api_key(k) for k in keys]}

    @app.post("/v1/api-keys/{key_id}/revoke")
    async def revoke_api_key(key_id: str, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ADMIN)
        ak = await container.auth.revoke_api_key(key_id)
        return serialize_api_key(ak)

    @app.post("/v1/api-keys/{key_id}/rotate", status_code=201)
    async def rotate_api_key(
        key_id: str, request: Request, body: RotateApiKeyRequest | None = None
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ADMIN)
        issued = await container.auth.rotate_api_key(
            key_id,
            name=body.name if body else None,
            scopes=body.scopes if body else None,
            expires_at=body.expires_at if body else None,
            keep_existing_expiry=not (body.clear_expiry if body else False),
        )
        return {
            **serialize_api_key(issued.record),
            "api_key": issued.plaintext_key,
        }

    # --- Organizations & Credits ---
    @app.post("/v1/orgs", status_code=201)
    async def create_org(body: CreateOrgRequest, request: Request) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        spend_limit_nanos = _parse_usd_nanos(body.spend_limit_usd, "spend_limit_usd")
        postpaid_limit_nanos = _parse_usd_nanos(
            body.postpaid_credit_limit_usd, "postpaid_credit_limit_usd"
        )
        low_bal_nanos = _parse_usd_nanos(
            body.low_balance_threshold_usd, "low_balance_threshold_usd"
        )
        if spend_limit_nanos < 0 or postpaid_limit_nanos < 0 or low_bal_nanos < 0:
            raise InvalidRequestError(
                "spend_limit_usd, postpaid_credit_limit_usd, and low_balance_threshold_usd must be >= 0."
            )
        org = await container.ledger.create_organization(
            org_id=body.org_id,
            name=body.name,
            spend_limit_nanos=spend_limit_nanos,
            postpaid_credit_limit_nanos=postpaid_limit_nanos,
            low_balance_threshold_nanos=low_bal_nanos,
            soft_alert_threshold_bps=body.soft_alert_threshold_bps,
        )
        return {
            "org_id": org.id,
            "name": org.name,
            "summary": await container.ledger.get_org_summary(org.id),
        }

    @app.post("/v1/orgs/{org_id}/freeze")
    async def freeze_org(
        org_id: str,
        body: FreezeOrgRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        _, newly_frozen = await container.ledger.set_organization_frozen(
            org_id=org_id,
            is_frozen=body.is_frozen,
        )
        if newly_frozen:
            dedupe_suffix = body.idempotency_key or uuid.uuid4().hex
            await container.webhooks.emit_event(
                event_type=EVENT_ORG_FROZEN,
                org_id=org_id,
                dedupe_key=f"org_frozen:{org_id}:admin:{dedupe_suffix}",
                data={"org_id": org_id, "reason": body.reason, "source": "admin_api"},
            )
        return await container.ledger.get_org_summary(org_id)

    @app.patch("/v1/orgs/{org_id}/alerts")
    async def update_org_alerts(
        org_id: str,
        body: UpdateOrgAlertsRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        spend_nanos = (
            _parse_usd_nanos(body.spend_limit_usd, "spend_limit_usd")
            if body.spend_limit_usd is not None
            else None
        )
        low_bal_nanos = (
            _parse_usd_nanos(body.low_balance_threshold_usd, "low_balance_threshold_usd")
            if body.low_balance_threshold_usd is not None
            else None
        )
        await container.ledger.update_organization_alerts(
            org_id=org_id,
            spend_limit_nanos=spend_nanos,
            low_balance_threshold_nanos=low_bal_nanos,
            soft_alert_threshold_bps=body.soft_alert_threshold_bps,
        )
        return await container.ledger.get_org_summary(org_id)

    @app.get("/v1/orgs")
    async def list_orgs(
        request: Request,
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        if p.org_id is not None:
            summaries = [await container.ledger.get_org_summary(p.org_id)] if offset == 0 else []
            return {"orgs": summaries, "limit": limit, "offset": offset}
        summaries = await container.ledger.list_org_summaries(limit=limit, offset=offset)
        return {"orgs": summaries, "limit": limit, "offset": offset}

    @app.get("/v1/orgs/{org_id}/summary")
    async def get_org_summary(org_id: str, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        summary = await container.ledger.get_org_summary(org_id)
        grants = await container.credits.list_grants(org_id)
        return {
            **summary,
            "prepaid_credits_usd": nanos_to_usd_str(int(summary["prepaid_credits_nanos"])),
            "held_credits_usd": nanos_to_usd_str(int(summary["held_credits_nanos"])),
            "held_postpaid_usd": nanos_to_usd_str(int(summary["held_postpaid_nanos"])),
            "postpaid_ar_usd": nanos_to_usd_str(int(summary["postpaid_ar_nanos"])),
            "disputed_ar_usd": nanos_to_usd_str(int(summary["disputed_ar_nanos"])),
            "cumulative_spend_usd": nanos_to_usd_str(int(summary["cumulative_spend_nanos"])),
            "grants": [
                {
                    "id": g.id,
                    "grant_type": g.grant_type,
                    "priority": g.priority,
                    "initial_nanos": g.initial_nanos,
                    "initial_nanos_str": str(g.initial_nanos),
                    "remaining_nanos": g.remaining_nanos,
                    "remaining_nanos_str": str(g.remaining_nanos),
                    "initial_usd": nanos_to_usd_str(g.initial_nanos),
                    "remaining_usd": nanos_to_usd_str(g.remaining_nanos),
                    "expires_at": g.expires_at.isoformat() if g.expires_at else None,
                    "journal_entry_id": g.journal_entry_id,
                }
                for g in grants
            ],
        }

    @app.post("/v1/orgs/{org_id}/credits", status_code=201)
    async def grant_credits(
        org_id: str, body: GrantCreditsRequest, request: Request
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        grant = await container.credits.grant_credits(
            org_id=org_id,
            amount_nanos=_parse_usd_nanos(body.amount_usd, "amount_usd"),
            grant_type=body.grant_type,
            expires_at=body.expires_at,
            idempotency_key=body.idempotency_key,
            reference_id=body.reference_id,
            tax_rate_bps=body.tax_rate_bps,
            tax_nanos=_parse_usd_nanos(body.tax_usd, "tax_usd"),
        )
        return {
            "grant_id": grant.id,
            "org_id": grant.org_id,
            "grant_type": grant.grant_type,
            "initial_nanos": grant.initial_nanos,
            "initial_nanos_str": str(grant.initial_nanos),
            "remaining_nanos": grant.remaining_nanos,
            "remaining_nanos_str": str(grant.remaining_nanos),
            "journal_entry_id": grant.journal_entry_id,
        }

    # --- Projects & Sub-Tenant Attribution ---
    @app.post("/v1/orgs/{org_id}/projects", status_code=201)
    async def create_project(
        org_id: str, body: CreateProjectRequest, request: Request
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        spend_limit_nanos = _parse_usd_nanos(body.spend_limit_usd, "spend_limit_usd")
        run_limit_nanos = _parse_usd_nanos(
            body.default_agent_run_limit_usd, "default_agent_run_limit_usd"
        )
        proj = await container.attribution.create_or_update_project(
            org_id=org_id,
            project_id=body.project_id,
            name=body.name,
            spend_limit_nanos=spend_limit_nanos,
            default_agent_run_limit_nanos=run_limit_nanos,
            metadata=body.metadata,
        )
        return await container.attribution.get_project_summary(org_id=org_id, project_id=proj.id)

    @app.get("/v1/orgs/{org_id}/projects")
    async def list_projects(org_id: str, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        projects = await container.attribution.list_project_summaries(org_id=org_id)
        return {"org_id": org_id, "projects": projects}

    @app.get("/v1/orgs/{org_id}/projects/{project_id}")
    async def get_project(org_id: str, project_id: str, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        return await container.attribution.get_project_summary(org_id=org_id, project_id=project_id)

    @app.post("/v1/orgs/{org_id}/projects/{project_id}/freeze")
    async def freeze_project(
        org_id: str,
        project_id: str,
        body: FreezeProjectRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        await container.attribution.set_project_frozen(
            org_id=org_id,
            project_id=project_id,
            is_frozen=body.is_frozen,
        )
        return await container.attribution.get_project_summary(org_id=org_id, project_id=project_id)

    # --- Periodic & Rolling Budget Policies ---
    @app.post("/v1/orgs/{org_id}/budgets", status_code=201)
    async def create_budget_policy(
        org_id: str,
        body: CreateBudgetPolicyRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        max_spend_nanos = _parse_usd_nanos(body.max_spend_usd, "max_spend_usd")
        return await container.budgets.create_policy(
            org_id=org_id,
            policy_id=body.policy_id,
            name=body.name,
            period_type=body.period_type,
            window_mode=body.window_mode,
            project_id=body.project_id,
            max_spend_nanos=max_spend_nanos,
            max_tokens=body.max_tokens,
            max_requests=body.max_requests,
            is_enabled=body.is_enabled,
            as_of=body.as_of,
        )

    @app.get("/v1/orgs/{org_id}/budgets")
    async def list_budget_policies(
        org_id: str,
        request: Request,
        project_id: str | None = None,
        as_of: datetime | None = None,
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        policies = await container.budgets.list_policy_statuses(
            org_id=org_id,
            project_id=project_id,
            as_of=as_of,
        )
        return {"org_id": org_id, "policies": policies}

    @app.post("/v1/orgs/{org_id}/budgets/{policy_id}/toggle")
    async def toggle_budget_policy(
        org_id: str,
        policy_id: str,
        body: ToggleBudgetPolicyRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        return await container.budgets.set_policy_enabled(
            org_id=org_id,
            policy_id=policy_id,
            is_enabled=body.is_enabled,
            as_of=body.as_of,
        )

    @app.delete("/v1/orgs/{org_id}/budgets/{policy_id}")
    async def delete_budget_policy(
        org_id: str,
        policy_id: str,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        await container.budgets.delete_policy(org_id=org_id, policy_id=policy_id)
        return {"deleted": True, "policy_id": policy_id, "org_id": org_id}

    # --- Signed Outbound Alert & FinOps Webhooks ---
    @app.post("/v1/orgs/{org_id}/webhooks", status_code=201)
    async def create_org_webhook_endpoint(
        org_id: str,
        body: CreateWebhookEndpointRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        ep = await container.webhooks.create_endpoint(
            url=body.url,
            org_id=org_id,
            events=body.events,
            description=body.description,
            signing_secret=body.signing_secret,
        )
        return serialize_endpoint(ep, include_secret=True)

    @app.get("/v1/orgs/{org_id}/webhooks")
    async def list_org_webhook_endpoints(
        org_id: str,
        request: Request,
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        endpoints = await container.webhooks.list_endpoints(org_id=org_id)
        return {"org_id": org_id, "endpoints": [serialize_endpoint(ep) for ep in endpoints]}

    @app.post("/v1/orgs/{org_id}/webhooks/{endpoint_id}/toggle")
    async def toggle_org_webhook_endpoint(
        org_id: str,
        endpoint_id: str,
        body: ToggleWebhookEndpointRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        ep = await container.webhooks.set_endpoint_active(
            endpoint_id=endpoint_id,
            is_active=body.is_active,
            expected_org_id=org_id,
        )
        return serialize_endpoint(ep)

    @app.delete("/v1/orgs/{org_id}/webhooks/{endpoint_id}")
    async def delete_org_webhook_endpoint(
        org_id: str,
        endpoint_id: str,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        await container.webhooks.delete_endpoint(
            endpoint_id=endpoint_id,
            expected_org_id=org_id,
        )
        return {"deleted": True, "endpoint_id": endpoint_id, "org_id": org_id}

    @app.get("/v1/orgs/{org_id}/webhooks/deliveries")
    async def list_org_webhook_deliveries(
        org_id: str,
        request: Request,
        endpoint_id: str | None = None,
        event_type: str | None = None,
        status: str | None = None,
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        rows = await container.webhooks.list_deliveries(
            org_id=org_id,
            endpoint_id=endpoint_id,
            event_type=event_type,
            status=status,
            limit=limit,
            offset=offset,
        )
        return {
            "org_id": org_id,
            "deliveries": [serialize_delivery(d) for d in rows],
            "limit": limit,
            "offset": offset,
        }

    @app.post("/v1/webhooks/endpoints", status_code=201)
    async def create_webhook_endpoint(
        body: CreateWebhookEndpointRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        ep = await container.webhooks.create_endpoint(
            url=body.url,
            org_id=body.org_id,
            events=body.events,
            description=body.description,
            signing_secret=body.signing_secret,
        )
        return serialize_endpoint(ep, include_secret=True)

    @app.get("/v1/webhooks/endpoints")
    async def list_all_webhook_endpoints(
        request: Request,
        org_id: str | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        endpoints = await container.webhooks.list_endpoints(org_id=org_id)
        return {"endpoints": [serialize_endpoint(ep) for ep in endpoints]}

    @app.get("/v1/webhooks/deliveries")
    async def list_webhook_deliveries(
        request: Request,
        org_id: str | None = None,
        endpoint_id: str | None = None,
        event_type: str | None = None,
        status: str | None = None,
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        effective_org = p.effective_org_filter(org_id)
        rows = await container.webhooks.list_deliveries(
            org_id=effective_org,
            endpoint_id=endpoint_id,
            event_type=event_type,
            status=status,
            limit=limit,
            offset=offset,
        )
        return {
            "deliveries": [serialize_delivery(d) for d in rows],
            "limit": limit,
            "offset": offset,
        }

    @app.post("/v1/webhooks/dispatch-due")
    async def dispatch_due_webhooks(
        request: Request,
        body: DispatchDueWebhooksRequest | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        dispatched = await container.webhooks.dispatch_due_deliveries(
            as_of=body.as_of if body else None,
            limit=body.limit if body else 100,
        )
        return {"dispatched_count": len(dispatched), "deliveries": dispatched}

    @app.post("/v1/credits/sweep-expired")
    async def sweep_expired_grants(request: Request) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        swept = await container.credits.sweep_expired_grants()
        return {
            "expired_count": len(swept),
            "total_expired_nanos": sum(r.expired_nanos for r in swept),
            "total_expired_nanos_str": str(sum(r.expired_nanos for r in swept)),
            "grants": [
                {
                    "grant_id": r.grant_id,
                    "org_id": r.org_id,
                    "expired_nanos": r.expired_nanos,
                    "expired_usd": nanos_to_usd_str(r.expired_nanos),
                    "journal_entry_id": r.journal_entry_id,
                }
                for r in swept
            ],
        }

    # --- Pre-Flight Credit Holds ---
    @app.post("/v1/holds", status_code=201)
    async def place_hold(body: PlaceHoldRequest, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_HOLDS_WRITE)
        p.enforce_org(body.org_id)
        resolved_provider = body.provider
        if body.estimated_max_usd is not None:
            estimated_nanos = _parse_usd_nanos(body.estimated_max_usd, "estimated_max_usd")
            if resolved_provider is None:
                try:
                    pv, _ = await container.pricing.resolve_rate(body.model, datetime.now(UTC))
                    resolved_provider = pv.provider
                except PricingNotFoundError:
                    resolved_provider = "custom"
        else:
            pv, est = await container.pricing.estimate_cost(
                body.model,
                input_tokens=body.estimated_input_tokens,
                output_tokens=body.max_output_tokens,
                reasoning_tokens=body.estimated_reasoning_tokens,
                compute_ms=body.estimated_compute_ms,
                tool_calls=body.tool_calls,
                image_count=body.estimated_image_count,
                image_kilopixels=body.estimated_image_kilopixels,
                image_megapixels=body.estimated_image_megapixels,
                audio_input_ms=body.estimated_audio_input_ms,
                audio_output_ms=body.estimated_audio_output_ms,
                video_ms=body.estimated_video_ms,
                embedding_tokens=body.estimated_embedding_tokens,
                is_batch=body.is_batch,
                is_byok=body.is_byok,
                org_id=body.org_id,
            )
            estimated_nanos = est.total_nanos
            if estimated_nanos <= 0:
                raise InvalidRequestError(
                    "Auto-estimated hold cost is $0.00; supply estimated_max_usd or non-zero "
                    "token/multimodal/compute bounds for a billable model."
                )
            if resolved_provider is None:
                resolved_provider = pv.provider

        agent_run_limit_nanos = (
            _parse_usd_nanos(body.agent_run_limit_usd, "agent_run_limit_usd")
            if body.agent_run_limit_usd is not None
            else 0
        )
        estimated_tokens = (
            body.estimated_input_tokens
            + body.max_output_tokens
            + body.estimated_reasoning_tokens
            + body.estimated_embedding_tokens
        )
        hold = await container.holds.place_hold(
            org_id=body.org_id,
            model=body.model,
            estimated_max_nanos=estimated_nanos,
            idempotency_key=body.idempotency_key,
            ttl_seconds=body.ttl_seconds,
            provider=resolved_provider or "custom",
            deployment=body.deployment,
            project_id=body.project_id,
            end_user_id=body.end_user_id,
            agent_run_id=body.agent_run_id,
            agent_run_limit_nanos=agent_run_limit_nanos,
            estimated_tokens=estimated_tokens,
            is_byok=body.is_byok,
            metadata=body.metadata,
        )
        return {
            "hold_id": hold.id,
            "org_id": hold.org_id,
            "project_id": hold.project_id,
            "end_user_id": hold.end_user_id,
            "agent_run_id": hold.agent_run_id,
            "agent_run_limit_nanos": hold.agent_run_limit_nanos,
            "estimated_tokens": hold.estimated_tokens,
            "is_byok": hold.is_byok,
            "metadata": parse_metadata(hold.metadata_json),
            "model": hold.model,
            "provider": hold.provider,
            "deployment": hold.deployment,
            "status": hold.status,
            "held_nanos": hold.held_nanos,
            "held_nanos_str": str(hold.held_nanos),
            "held_prepaid_nanos": hold.held_prepaid_nanos,
            "held_postpaid_nanos": hold.held_postpaid_nanos,
            "held_usd": nanos_to_usd_str(hold.held_nanos),
            "expires_at": hold.expires_at.isoformat(),
            "hold_journal_id": hold.hold_journal_id,
        }

    @app.post("/v1/holds/{hold_id}/release")
    async def release_hold(
        hold_id: str, body: ReleaseHoldRequest, request: Request
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_HOLDS_WRITE)
        expected_org = body.org_id
        if p.org_id is not None:
            if expected_org is not None:
                p.enforce_org(expected_org)
            expected_org = p.org_id
        hold = await container.holds.release_hold(
            hold_id=hold_id,
            reason=body.reason,
            expected_org_id=expected_org,
        )
        return {
            "hold_id": hold.id,
            "status": hold.status,
            "held_nanos": hold.held_nanos,
            "settlement_journal_id": hold.settlement_journal_id,
        }

    @app.post("/v1/holds/sweep-expired")
    async def sweep_expired_holds(request: Request) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        swept = await container.holds.sweep_expired_holds()
        return {"expired_count": len(swept), "hold_ids": [h.id for h in swept]}

    @app.get("/v1/holds")
    async def list_holds(
        request: Request,
        org_id: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        effective_org = p.effective_org_filter(org_id)
        async with container.db.session_factory() as session:
            stmt = (
                select(CreditHold)
                .order_by(CreditHold.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
            if effective_org:
                stmt = stmt.where(CreditHold.org_id == effective_org)
            if project_id:
                stmt = stmt.where(CreditHold.project_id == project_id)
            if end_user_id:
                stmt = stmt.where(CreditHold.end_user_id == end_user_id)
            if agent_run_id:
                stmt = stmt.where(CreditHold.agent_run_id == agent_run_id)
            rows = (await session.execute(stmt)).scalars().all()
        return {
            "holds": [
                {
                    "hold_id": h.id,
                    "org_id": h.org_id,
                    "project_id": h.project_id,
                    "end_user_id": h.end_user_id,
                    "agent_run_id": h.agent_run_id,
                    "agent_run_limit_nanos": h.agent_run_limit_nanos,
                    "estimated_tokens": h.estimated_tokens,
                    "is_byok": h.is_byok,
                    "metadata": parse_metadata(h.metadata_json),
                    "model": h.model,
                    "provider": h.provider,
                    "deployment": h.deployment,
                    "status": h.status,
                    "held_nanos": h.held_nanos,
                    "held_nanos_str": str(h.held_nanos),
                    "held_prepaid_nanos": h.held_prepaid_nanos,
                    "held_postpaid_nanos": h.held_postpaid_nanos,
                    "held_usd": nanos_to_usd_str(h.held_nanos),
                    "settled_nanos": h.settled_nanos,
                    "settled_nanos_str": str(h.settled_nanos),
                    "settled_usd": nanos_to_usd_str(h.settled_nanos),
                    "hold_journal_id": h.hold_journal_id,
                    "settlement_journal_id": h.settlement_journal_id,
                    "expires_at": h.expires_at.isoformat(),
                    "created_at": h.created_at.isoformat(),
                }
                for h in rows
            ],
            "limit": limit,
            "offset": offset,
        }

    # --- Pricing & Usage Metering ---
    @app.get("/v1/pricing")
    async def list_pricing(request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ, SCOPE_HOLDS_WRITE, SCOPE_USAGE_WRITE)
        versions = await container.pricing.list_versions()
        return {
            "pricing_versions": [
                {
                    "id": v.id,
                    "model": v.model,
                    "provider": v.provider,
                    "billing_mode": v.billing_mode,
                    "input_nanos_per_token": v.input_nanos_per_token,
                    "output_nanos_per_token": v.output_nanos_per_token,
                    "cache_write_nanos_per_token": v.cache_write_nanos_per_token,
                    "cache_read_nanos_per_token": v.cache_read_nanos_per_token,
                    "reasoning_nanos_per_token": v.reasoning_nanos_per_token,
                    "compute_nanos_per_ms": v.compute_nanos_per_ms,
                    "request_base_nanos": v.request_base_nanos,
                    "tool_call_nanos": v.tool_call_nanos,
                    "image_nanos_per_unit": v.image_nanos_per_unit,
                    "image_nanos_per_kilopixel": v.image_nanos_per_kilopixel,
                    "audio_input_nanos_per_ms": v.audio_input_nanos_per_ms,
                    "audio_output_nanos_per_ms": v.audio_output_nanos_per_ms,
                    "video_nanos_per_ms": v.video_nanos_per_ms,
                    "embedding_nanos_per_token": v.embedding_nanos_per_token,
                    "batch_discount_bps": v.batch_discount_bps,
                    "long_context_threshold": v.long_context_threshold,
                    "long_context_multiplier_bps": v.long_context_multiplier_bps,
                    "markup_bps": v.markup_bps,
                    "byok_fee_bps": v.byok_fee_bps,
                    "byok_flat_fee_nanos": v.byok_flat_fee_nanos,
                    **({"cogs_ratio_bps": v.cogs_ratio_bps} if p.is_admin else {}),
                    "effective_from": v.effective_from.isoformat(),
                    "effective_to": v.effective_to.isoformat() if v.effective_to else None,
                }
                for v in versions
            ]
        }

    @app.post("/v1/pricing", status_code=201)
    async def publish_pricing(body: PublishPricingRequest, request: Request) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        pv = await container.pricing.publish_pricing_version(
            model=body.model,
            provider=body.provider,
            billing_mode=body.billing_mode,
            input_usd_per_mtok=body.input_usd_per_mtok,
            output_usd_per_mtok=body.output_usd_per_mtok,
            cache_write_usd_per_mtok=body.cache_write_usd_per_mtok,
            cache_read_usd_per_mtok=body.cache_read_usd_per_mtok,
            reasoning_usd_per_mtok=body.reasoning_usd_per_mtok,
            compute_usd_per_hour=body.compute_usd_per_hour,
            request_base_usd=body.request_base_usd,
            tool_call_usd=body.tool_call_usd,
            image_usd_per_unit=body.image_usd_per_unit,
            image_usd_per_megapixel=body.image_usd_per_megapixel,
            audio_input_usd_per_minute=body.audio_input_usd_per_minute,
            audio_output_usd_per_minute=body.audio_output_usd_per_minute,
            video_usd_per_second=body.video_usd_per_second,
            embedding_usd_per_mtok=body.embedding_usd_per_mtok,
            batch_discount_bps=body.batch_discount_bps,
            long_context_threshold=body.long_context_threshold,
            long_context_multiplier_bps=body.long_context_multiplier_bps,
            markup_bps=body.markup_bps,
            cogs_ratio_bps=body.cogs_ratio_bps,
            byok_fee_bps=body.byok_fee_bps,
            byok_flat_fee_usd=body.byok_flat_fee_usd,
            effective_from=body.effective_from,
        )
        return {
            "pricing_version_id": pv.id,
            "model": pv.model,
            "provider": pv.provider,
            "billing_mode": pv.billing_mode,
            "markup_bps": pv.markup_bps,
            "cogs_ratio_bps": pv.cogs_ratio_bps,
            "byok_fee_bps": pv.byok_fee_bps,
            "byok_flat_fee_nanos": pv.byok_flat_fee_nanos,
            "effective_from": pv.effective_from.isoformat(),
        }

    @app.post("/v1/orgs/{org_id}/pricing-overrides", status_code=201)
    async def publish_org_pricing_override(
        org_id: str,
        body: PublishPricingOverrideRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        po = await container.pricing.publish_pricing_override(
            org_id=org_id,
            model=body.model,
            description=body.description,
            contract_discount_bps=body.contract_discount_bps,
            input_usd_per_mtok=body.input_usd_per_mtok,
            output_usd_per_mtok=body.output_usd_per_mtok,
            cache_write_usd_per_mtok=body.cache_write_usd_per_mtok,
            cache_read_usd_per_mtok=body.cache_read_usd_per_mtok,
            reasoning_usd_per_mtok=body.reasoning_usd_per_mtok,
            compute_usd_per_hour=body.compute_usd_per_hour,
            request_base_usd=body.request_base_usd,
            tool_call_usd=body.tool_call_usd,
            image_usd_per_unit=body.image_usd_per_unit,
            image_usd_per_megapixel=body.image_usd_per_megapixel,
            audio_input_usd_per_minute=body.audio_input_usd_per_minute,
            audio_output_usd_per_minute=body.audio_output_usd_per_minute,
            video_usd_per_second=body.video_usd_per_second,
            embedding_usd_per_mtok=body.embedding_usd_per_mtok,
            batch_discount_bps=body.batch_discount_bps,
            markup_bps=body.markup_bps,
            byok_fee_bps=body.byok_fee_bps,
            byok_flat_fee_usd=body.byok_flat_fee_usd,
            effective_from=body.effective_from,
        )
        return _serialize_pricing_override(po)

    @app.get("/v1/orgs/{org_id}/pricing-overrides")
    async def list_org_pricing_overrides(org_id: str, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        rows = await container.pricing.list_pricing_overrides(org_id=org_id)
        return {
            "org_id": org_id,
            "pricing_overrides": [_serialize_pricing_override(r) for r in rows],
        }

    @app.post("/v1/orgs/{org_id}/volume-tiers", status_code=201)
    async def publish_org_volume_tiers(
        org_id: str,
        body: PublishVolumeTiersRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        parsed_tiers = [
            (_parse_usd_nanos(t.min_spend_usd, "min_spend_usd"), t.discount_bps) for t in body.tiers
        ]
        created = await container.pricing.publish_volume_discount_tiers(
            org_id=org_id,
            period_type=body.period_type,
            tiers=parsed_tiers,
            effective_from=body.effective_from,
        )
        return {
            "org_id": org_id,
            "period_type": body.period_type,
            "volume_tiers": [_serialize_volume_tier(r) for r in created],
        }

    @app.get("/v1/orgs/{org_id}/volume-tiers")
    async def list_org_volume_tiers(org_id: str, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        rows = await container.pricing.list_volume_discount_tiers(org_id=org_id)
        return {
            "org_id": org_id,
            "volume_tiers": [_serialize_volume_tier(r) for r in rows],
        }

    @app.post("/v1/pricing/volume-tiers", status_code=201)
    async def publish_global_volume_tiers(
        body: PublishVolumeTiersRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        parsed_tiers = [
            (_parse_usd_nanos(t.min_spend_usd, "min_spend_usd"), t.discount_bps) for t in body.tiers
        ]
        created = await container.pricing.publish_volume_discount_tiers(
            org_id=None,
            period_type=body.period_type,
            tiers=parsed_tiers,
            effective_from=body.effective_from,
        )
        return {
            "org_id": None,
            "period_type": body.period_type,
            "volume_tiers": [_serialize_volume_tier(r) for r in created],
        }

    @app.get("/v1/pricing/volume-tiers")
    async def list_global_volume_tiers(request: Request) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ORG_READ, SCOPE_HOLDS_WRITE, SCOPE_USAGE_WRITE)
        rows = await container.pricing.list_volume_discount_tiers(org_id=None)
        return {
            "org_id": None,
            "volume_tiers": [_serialize_volume_tier(r) for r in rows],
        }

    @app.post("/v1/pricing/estimate")
    async def estimate_pricing(body: EstimateCostRequest, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ, SCOPE_HOLDS_WRITE, SCOPE_USAGE_WRITE)
        effective_org = body.org_id
        if effective_org is not None:
            p.enforce_org(effective_org)
        elif p.org_id is not None:
            effective_org = p.org_id
        pv, bd = await container.pricing.estimate_cost(
            body.model,
            input_tokens=body.input_tokens,
            output_tokens=body.output_tokens,
            reasoning_tokens=body.reasoning_tokens,
            cache_creation_input_tokens=body.cache_creation_input_tokens,
            cache_read_input_tokens=body.cache_read_input_tokens,
            compute_ms=body.compute_ms,
            tool_calls=body.tool_calls,
            image_count=body.image_count,
            image_kilopixels=body.image_kilopixels,
            image_megapixels=body.image_megapixels,
            audio_input_ms=body.audio_input_ms,
            audio_output_ms=body.audio_output_ms,
            video_ms=body.video_ms,
            embedding_tokens=body.embedding_tokens,
            is_batch=body.is_batch,
            is_byok=body.is_byok,
            as_of=body.as_of,
            org_id=effective_org,
        )
        admin_margin_fields = (
            {
                "upstream_cogs_nanos": bd.upstream_cogs_nanos,
                "upstream_cogs_nanos_str": str(bd.upstream_cogs_nanos),
                "upstream_cogs_usd": nanos_to_usd_str(bd.upstream_cogs_nanos),
                "gross_margin_nanos": bd.gross_margin_nanos,
                "gross_margin_nanos_str": str(bd.gross_margin_nanos),
                "gross_margin_usd": nanos_to_usd_str(bd.gross_margin_nanos),
                "gross_margin_bps": bd.gross_margin_bps,
            }
            if p.is_admin
            else {}
        )
        return {
            "model": pv.model,
            "provider": pv.provider,
            "billing_mode": pv.billing_mode,
            "pricing_version_id": pv.id,
            "pricing_override_id": bd.pricing_override_id,
            "org_id": effective_org,
            "is_byok": bd.is_byok,
            "estimated_cost_nanos": bd.total_nanos,
            "estimated_cost_nanos_str": str(bd.total_nanos),
            "estimated_cost_usd": nanos_to_usd_str(bd.total_nanos),
            **admin_margin_fields,
            "breakdown": {
                "input_nanos": bd.input_nanos,
                "output_nanos": bd.output_nanos,
                "reasoning_nanos": bd.reasoning_nanos,
                "cache_write_nanos": bd.cache_write_nanos,
                "cache_read_nanos": bd.cache_read_nanos,
                "compute_nanos": bd.compute_nanos,
                "request_base_nanos": bd.request_base_nanos,
                "tool_call_nanos": bd.tool_call_nanos,
                "image_nanos": bd.image_nanos,
                "audio_input_nanos": bd.audio_input_nanos,
                "audio_output_nanos": bd.audio_output_nanos,
                "video_nanos": bd.video_nanos,
                "embedding_nanos": bd.embedding_nanos,
                "markup_nanos": bd.markup_nanos,
                "byok_fee_nanos": bd.byok_fee_nanos,
                "contract_discount_nanos": bd.contract_discount_nanos,
                "applied_discount_bps": bd.applied_discount_bps,
                "long_context_applied": bd.long_context_applied,
                "batch_discount_applied": bd.batch_discount_applied,
            },
        }

    @app.post("/v1/usage/events", status_code=201)
    async def ingest_usage(body: IngestUsageRequest, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_USAGE_WRITE)
        p.enforce_org(body.org_id)
        agent_run_limit_nanos = (
            _parse_usd_nanos(body.agent_run_limit_usd, "agent_run_limit_usd")
            if body.agent_run_limit_usd is not None
            else 0
        )
        res = await container.metering.ingest_usage(
            org_id=body.org_id,
            idempotency_key=body.idempotency_key,
            request_id=body.request_id,
            model=body.model,
            provider=body.provider,
            deployment=body.deployment,
            project_id=body.project_id,
            end_user_id=body.end_user_id,
            agent_run_id=body.agent_run_id,
            agent_run_limit_nanos=agent_run_limit_nanos,
            metadata=body.metadata,
            input_tokens=body.input_tokens,
            output_tokens=body.output_tokens,
            reasoning_tokens=body.reasoning_tokens,
            cache_creation_input_tokens=body.cache_creation_input_tokens,
            cache_read_input_tokens=body.cache_read_input_tokens,
            compute_ms=body.compute_ms,
            tool_calls=body.tool_calls,
            image_count=body.image_count,
            image_kilopixels=body.image_kilopixels,
            image_megapixels=body.image_megapixels,
            audio_input_ms=body.audio_input_ms,
            audio_output_ms=body.audio_output_ms,
            video_ms=body.video_ms,
            embedding_tokens=body.embedding_tokens,
            is_batch=body.is_batch,
            is_byok=body.is_byok,
            hold_id=body.hold_id,
            event_timestamp=body.event_timestamp,
        )
        ev_admin_margin = (
            {
                "upstream_cogs_nanos": res.event.upstream_cogs_nanos,
                "upstream_cogs_nanos_str": str(res.event.upstream_cogs_nanos),
                "upstream_cogs_usd": nanos_to_usd_str(res.event.upstream_cogs_nanos),
                "gross_margin_nanos": res.event.gross_margin_nanos,
                "gross_margin_nanos_str": str(res.event.gross_margin_nanos),
                "gross_margin_usd": nanos_to_usd_str(res.event.gross_margin_nanos),
                "gross_margin_bps": compute_gross_margin_bps(
                    res.event.computed_cost_nanos, res.event.upstream_cogs_nanos
                ),
            }
            if p.is_admin
            else {}
        )
        return {
            "event_id": res.event.id,
            "idempotent_replay": res.idempotent_replay,
            "org_id": res.event.org_id,
            "project_id": res.event.project_id,
            "end_user_id": res.event.end_user_id,
            "agent_run_id": res.event.agent_run_id,
            "metadata": parse_metadata(res.event.metadata_json),
            "model": res.event.model,
            "provider": res.event.provider,
            "deployment": res.event.deployment,
            "is_byok": res.event.is_byok,
            "pricing_version_id": res.event.pricing_version_id,
            "pricing_override_id": res.event.pricing_override_id,
            "applied_discount_bps": res.event.applied_discount_bps,
            "volume_discount_nanos": res.event.volume_discount_nanos,
            "volume_discount_usd": nanos_to_usd_str(res.event.volume_discount_nanos),
            "image_count": res.event.image_count,
            "image_kilopixels": res.event.image_kilopixels,
            "audio_input_ms": res.event.audio_input_ms,
            "audio_output_ms": res.event.audio_output_ms,
            "video_ms": res.event.video_ms,
            "embedding_tokens": res.event.embedding_tokens,
            "computed_cost_nanos": res.event.computed_cost_nanos,
            "computed_cost_nanos_str": str(res.event.computed_cost_nanos),
            "computed_cost_usd": nanos_to_usd_str(res.event.computed_cost_nanos),
            **ev_admin_margin,
            "journal_entry_id": res.event.journal_entry_id,
            "hold_id": res.event.hold_id,
        }

    @app.post("/v1/usage/events/buffered", status_code=202)
    async def buffer_usage_event(body: IngestUsageRequest, request: Request) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_USAGE_WRITE)
        p.enforce_org(body.org_id)
        agent_run_limit_nanos = (
            _parse_usd_nanos(body.agent_run_limit_usd, "agent_run_limit_usd")
            if body.agent_run_limit_usd is not None
            else 0
        )
        pub = await container.rollup.enqueue_usage(
            org_id=body.org_id,
            idempotency_key=body.idempotency_key,
            request_id=body.request_id,
            model=body.model,
            provider=body.provider,
            deployment=body.deployment,
            project_id=body.project_id,
            end_user_id=body.end_user_id,
            agent_run_id=body.agent_run_id,
            agent_run_limit_nanos=agent_run_limit_nanos,
            metadata=body.metadata,
            input_tokens=body.input_tokens,
            output_tokens=body.output_tokens,
            reasoning_tokens=body.reasoning_tokens,
            cache_creation_input_tokens=body.cache_creation_input_tokens,
            cache_read_input_tokens=body.cache_read_input_tokens,
            compute_ms=body.compute_ms,
            tool_calls=body.tool_calls,
            image_count=body.image_count,
            image_kilopixels=body.image_kilopixels,
            image_megapixels=body.image_megapixels,
            audio_input_ms=body.audio_input_ms,
            audio_output_ms=body.audio_output_ms,
            video_ms=body.video_ms,
            embedding_tokens=body.embedding_tokens,
            is_batch=body.is_batch,
            is_byok=body.is_byok,
            hold_id=body.hold_id,
            event_timestamp=body.event_timestamp,
        )
        return {
            "status": "buffered",
            "idempotency_key": pub.idempotency_key,
            "accepted": pub.accepted,
            "idempotent_replay": pub.idempotent_replay,
            "pending_count": pub.pending_count,
        }

    @app.get("/v1/finops/margins")
    async def get_finops_gross_margins(
        request: Request,
        group_by: str = Query(default="org", pattern="^(org|provider|deployment|model|project)$"),
        org_id: str | None = None,
        provider: str | None = None,
        deployment: str | None = None,
        project_id: str | None = None,
        from_timestamp: datetime | None = None,
        to_timestamp: datetime | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        return await container.metering.get_gross_margin_analytics(
            group_by=group_by,
            org_id=org_id,
            provider=provider,
            deployment=deployment,
            project_id=project_id,
            from_timestamp=from_timestamp,
            to_timestamp=to_timestamp,
        )

    @app.get("/v1/usage/summary")
    async def get_usage_summary(
        request: Request,
        org_id: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        group_by: str = Query(default="model", pattern="^(model|project|end_user|agent_run)$"),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        effective_org = p.effective_org_filter(org_id)
        summary = await container.metering.get_usage_summary(
            org_id=effective_org,
            project_id=project_id,
            end_user_id=end_user_id,
            agent_run_id=agent_run_id,
            group_by=group_by,
        )
        if not p.is_admin:
            margin_keys = {
                "upstream_cogs_nanos",
                "upstream_cogs_nanos_str",
                "upstream_cogs_usd",
                "gross_margin_nanos",
                "gross_margin_nanos_str",
                "gross_margin_usd",
                "gross_margin_bps",
            }
            summary["groups"] = [
                {k: v for k, v in grp.items() if k not in margin_keys}
                for grp in summary["groups"]  # type: ignore[union-attr]
            ]
            summary["totals"] = {
                k: v
                for k, v in summary["totals"].items()  # type: ignore[union-attr]
                if k not in margin_keys
            }
        return summary

    @app.get("/v1/usage/events")
    async def list_usage_events(
        request: Request,
        org_id: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        provider: str | None = None,
        deployment: str | None = None,
        limit: int = Query(default=40, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        effective_org = p.effective_org_filter(org_id)
        async with container.db.session_factory() as session:
            stmt = (
                select(UsageEvent)
                .order_by(UsageEvent.ingested_at.desc())
                .limit(limit)
                .offset(offset)
            )
            if effective_org:
                stmt = stmt.where(UsageEvent.org_id == effective_org)
            if project_id:
                stmt = stmt.where(UsageEvent.project_id == project_id)
            if end_user_id:
                stmt = stmt.where(UsageEvent.end_user_id == end_user_id)
            if agent_run_id:
                stmt = stmt.where(UsageEvent.agent_run_id == agent_run_id)
            if provider:
                stmt = stmt.where(UsageEvent.provider == provider)
            if deployment:
                stmt = stmt.where(UsageEvent.deployment == deployment)
            rows = (await session.execute(stmt)).scalars().all()
        return {
            "events": [
                {
                    "event_id": ev.id,
                    "idempotency_key": ev.idempotency_key,
                    "org_id": ev.org_id,
                    "project_id": ev.project_id,
                    "end_user_id": ev.end_user_id,
                    "agent_run_id": ev.agent_run_id,
                    "metadata": parse_metadata(ev.metadata_json),
                    "request_id": ev.request_id,
                    "model": ev.model,
                    "provider": ev.provider,
                    "deployment": ev.deployment,
                    "pricing_version_id": ev.pricing_version_id,
                    "pricing_override_id": ev.pricing_override_id,
                    "applied_discount_bps": ev.applied_discount_bps,
                    "volume_discount_nanos": ev.volume_discount_nanos,
                    "volume_discount_usd": nanos_to_usd_str(ev.volume_discount_nanos),
                    "input_tokens": ev.input_tokens,
                    "output_tokens": ev.output_tokens,
                    "reasoning_tokens": ev.reasoning_tokens,
                    "cache_creation_input_tokens": ev.cache_creation_input_tokens,
                    "cache_read_input_tokens": ev.cache_read_input_tokens,
                    "compute_ms": ev.compute_ms,
                    "tool_calls": ev.tool_calls,
                    "image_count": ev.image_count,
                    "image_kilopixels": ev.image_kilopixels,
                    "audio_input_ms": ev.audio_input_ms,
                    "audio_output_ms": ev.audio_output_ms,
                    "video_ms": ev.video_ms,
                    "embedding_tokens": ev.embedding_tokens,
                    "is_batch": ev.is_batch,
                    "is_byok": ev.is_byok,
                    "computed_cost_nanos": ev.computed_cost_nanos,
                    "computed_cost_nanos_str": str(ev.computed_cost_nanos),
                    "computed_cost_usd": nanos_to_usd_str(ev.computed_cost_nanos),
                    **(
                        {
                            "upstream_cogs_nanos": ev.upstream_cogs_nanos,
                            "upstream_cogs_nanos_str": str(ev.upstream_cogs_nanos),
                            "upstream_cogs_usd": nanos_to_usd_str(ev.upstream_cogs_nanos),
                            "gross_margin_nanos": ev.gross_margin_nanos,
                            "gross_margin_nanos_str": str(ev.gross_margin_nanos),
                            "gross_margin_usd": nanos_to_usd_str(ev.gross_margin_nanos),
                            "gross_margin_bps": compute_gross_margin_bps(
                                ev.computed_cost_nanos, ev.upstream_cogs_nanos
                            ),
                        }
                        if p.is_admin
                        else {}
                    ),
                    "hold_id": ev.hold_id,
                    "journal_entry_id": ev.journal_entry_id,
                    "event_timestamp": ev.event_timestamp.isoformat(),
                    "ingested_at": ev.ingested_at.isoformat(),
                }
                for ev in rows
            ],
            "limit": limit,
            "offset": offset,
        }

    # --- Drop-In OpenAI-Compatible Billing Gateway (/gateway/v1/*) ---
    @app.get("/gateway/v1/models")
    async def gateway_list_models(request: Request) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ORG_READ, SCOPE_HOLDS_WRITE, SCOPE_USAGE_WRITE)
        return await container.gateway.list_models_openai_format()

    @app.post("/gateway/v1/chat/completions", response_model=None)
    async def gateway_chat_completions(request: Request) -> Response:
        raw = await request.body()
        return await container.gateway.proxy_openai_endpoint(
            endpoint="chat/completions",
            principal=_principal(request),
            raw_body=raw,
            headers=request.headers,
        )

    @app.post("/gateway/v1/responses", response_model=None)
    async def gateway_responses(request: Request) -> Response:
        raw = await request.body()
        return await container.gateway.proxy_openai_endpoint(
            endpoint="responses",
            principal=_principal(request),
            raw_body=raw,
            headers=request.headers,
        )

    @app.post("/gateway/v1/embeddings", response_model=None)
    async def gateway_embeddings(request: Request) -> Response:
        raw = await request.body()
        return await container.gateway.proxy_openai_endpoint(
            endpoint="embeddings",
            principal=_principal(request),
            raw_body=raw,
            headers=request.headers,
        )

    # --- Stripe Webhooks & 3-Way Reconciliation ---
    @app.post("/v1/webhooks/stripe")
    async def stripe_webhook(
        request: Request,
        stripe_signature: str = Header(default="", alias="Stripe-Signature"),
    ) -> dict[str, object]:
        raw = await request.body()
        res = await container.stripe.process_webhook(
            raw_body=raw, signature_header=stripe_signature
        )
        return {
            "stripe_event_id": res.event.stripe_event_id,
            "event_type": res.event.event_type,
            "idempotent_replay": res.idempotent_replay,
            "amount_nanos": res.event.amount_nanos,
            "amount_nanos_str": str(res.event.amount_nanos),
            "journal_entry_id": res.event.journal_entry_id,
        }

    @app.post("/v1/reconciliation/run")
    async def run_reconciliation(
        request: Request, body: RunReconciliationRequest | None = None
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        ext = (
            _parse_usd_nanos(
                body.external_stripe_net_settled_usd, "external_stripe_net_settled_usd"
            )
            if body and body.external_stripe_net_settled_usd is not None
            else None
        )
        rep = await container.reconciliation.run_reconciliation(
            external_stripe_net_settled_nanos=ext
        )
        return {
            "run_id": rep.run.id,
            "status": rep.run.status,
            "ledger_invariant_ok": rep.run.ledger_invariant_ok,
            "usage_vs_ledger_diff_nanos": rep.run.usage_vs_ledger_diff_nanos,
            "cogs_vs_ledger_diff_nanos": rep.run.cogs_vs_ledger_diff_nanos,
            "stripe_vs_ledger_diff_nanos": rep.run.stripe_vs_ledger_diff_nanos,
            "active_holds_diff_nanos": rep.run.active_holds_diff_nanos,
            "grant_backing_diff_nanos": rep.run.grant_backing_diff_nanos,
            "details": rep.details,
        }

    @app.get("/v1/reconciliation/runs")
    async def list_reconciliation_runs(
        request: Request,
        limit: int = Query(default=20, ge=1, le=200),
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        runs = await container.reconciliation.list_runs(limit=limit)
        return {
            "runs": [
                {
                    "run_id": r.id,
                    "status": r.status,
                    "ledger_invariant_ok": r.ledger_invariant_ok,
                    "usage_vs_ledger_diff_nanos": r.usage_vs_ledger_diff_nanos,
                    "cogs_vs_ledger_diff_nanos": r.cogs_vs_ledger_diff_nanos,
                    "stripe_vs_ledger_diff_nanos": r.stripe_vs_ledger_diff_nanos,
                    "active_holds_diff_nanos": r.active_holds_diff_nanos,
                    "grant_backing_diff_nanos": r.grant_backing_diff_nanos,
                    "created_at": r.created_at.isoformat(),
                }
                for r in runs
            ]
        }

    # --- Ledger Inspection (for Console & Audits) ---
    @app.get("/v1/ledger/entries")
    async def list_journal_entries(
        request: Request,
        org_id: str | None = None,
        limit: int = Query(default=40, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        effective_org = p.effective_org_filter(org_id)
        async with container.db.session_factory() as session:
            stmt = (
                select(JournalEntry)
                .order_by(JournalEntry.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
            if effective_org:
                stmt = stmt.where(JournalEntry.org_id == effective_org)
            if not p.is_admin:
                stmt = stmt.where(JournalEntry.entry_type != "USAGE_COGS")
            entries = (await session.execute(stmt)).scalars().all()
            e_ids = [e.id for e in entries]
            lines = (
                (
                    await session.execute(
                        select(LedgerLine).where(LedgerLine.journal_entry_id.in_(e_ids))
                    )
                )
                .scalars()
                .all()
                if e_ids
                else []
            )
        lines_by_je: dict[str, list[dict[str, object]]] = {}
        for ln in lines:
            if not p.is_admin and is_confidential_cogs_account(ln.account_id):
                continue
            lines_by_je.setdefault(ln.journal_entry_id, []).append(
                {
                    "account_id": ln.account_id,
                    "side": ln.side,
                    "amount_nanos": ln.amount_nanos,
                    "amount_nanos_str": str(ln.amount_nanos),
                    "amount_usd": nanos_to_usd_str(ln.amount_nanos),
                }
            )
        return {
            "entries": [
                {
                    "id": e.id,
                    "entry_type": e.entry_type,
                    "org_id": e.org_id,
                    "reference_id": e.reference_id,
                    "description": e.description,
                    "effective_at": e.effective_at.isoformat(),
                    "lines": lines_by_je.get(e.id, []),
                }
                for e in entries
            ],
            "limit": limit,
            "offset": offset,
        }

    @app.get("/v1/ledger/overview")
    async def ledger_overview(request: Request) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        async with container.db.read_snapshot() as session:
            invariants = await container.ledger.verify_global_invariants_in_session(session)
            (
                logical_sys_balances,
                shard_stats,
            ) = await container.ledger.get_aggregated_system_accounts_in_session(session)
            usage_cnt = int(
                (await session.execute(select(func.count(UsageEvent.id)))).scalar_one() or 0
            )
            stripe_cnt = int(
                (await session.execute(select(func.count(StripeEvent.id)))).scalar_one() or 0
            )
            grants_cnt = int(
                (await session.execute(select(func.count(CreditGrant.id)))).scalar_one() or 0
            )
            checkpoints_cnt = int(
                (
                    await session.execute(select(func.count(AccountBalanceCheckpoint.id)))
                ).scalar_one()
                or 0
            )
        return {
            "invariants": invariants,
            "system_accounts": {
                acc_id: {
                    "balance_nanos": bal,
                    "balance_nanos_str": str(bal),
                    "balance_usd": nanos_to_usd_str(bal),
                }
                for acc_id, bal in logical_sys_balances.items()
            },
            "sharding": {
                "usage_revenue_shards": container.ledger.usage_revenue_shards,
                "stripe_clearing_shards": container.ledger.stripe_clearing_shards,
                "accounts": shard_stats,
            },
            "counts": {
                "usage_events": usage_cnt,
                "stripe_events": stripe_cnt,
                "credit_grants": grants_cnt,
                "balance_checkpoints": checkpoints_cnt,
            },
        }

    @app.post("/v1/ledger/checkpoints", status_code=201)
    async def create_ledger_checkpoints(
        request: Request,
        body: CreateCheckpointsRequest | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        ckpts = await container.ledger.create_checkpoints(
            cutoff_at=body.cutoff_at if body else None,
            org_id=body.org_id if body else None,
            account_ids=body.account_ids if body else None,
        )
        serialized = [_serialize_checkpoint(c) for c in ckpts]
        return {
            "checkpoint_batch_id": ckpts[0].checkpoint_batch_id if ckpts else None,
            "cutoff_at": serialized[0]["cutoff_at"] if serialized else None,
            "watermark_line_id": ckpts[0].watermark_line_id if ckpts else 0,
            "checkpoint_count": len(serialized),
            "checkpoints": serialized,
        }

    @app.get("/v1/ledger/checkpoints")
    async def list_ledger_checkpoints(
        request: Request,
        org_id: str | None = None,
        account_id: str | None = None,
        checkpoint_batch_id: str | None = None,
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        effective_org = p.effective_org_filter(org_id)
        if (
            p.org_id is not None
            and account_id is not None
            and not account_id.startswith(f"org:{p.org_id}:")
        ):
            if account_id.startswith("org:"):
                raise TenantIsolationError(
                    f"API key '{p.key_id}' is scoped to org '{p.org_id}' "
                    f"and cannot query account '{account_id}'."
                )
            p.require_scope(SCOPE_ADMIN)
        elif not p.is_admin and account_id is not None and account_id.startswith("sys:"):
            p.require_scope(SCOPE_ADMIN)

        rows = await container.ledger.list_checkpoints(
            org_id=effective_org,
            account_id=account_id,
            checkpoint_batch_id=checkpoint_batch_id,
            exclude_system=not p.is_admin,
            limit=limit,
            offset=offset,
        )
        return {
            "checkpoints": [_serialize_checkpoint(r) for r in rows],
            "limit": limit,
            "offset": offset,
        }

    @app.get("/v1/ledger/accounts/{account_id:path}/point-in-time")
    async def get_account_point_in_time_balance(
        account_id: str,
        request: Request,
        as_of: datetime | None = None,
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        if p.org_id is not None and not account_id.startswith(f"org:{p.org_id}:"):
            if account_id.startswith("org:"):
                raise TenantIsolationError(
                    f"API key '{p.key_id}' is scoped to org '{p.org_id}' "
                    f"and cannot query account '{account_id}'."
                )
            p.require_scope(SCOPE_ADMIN)
        elif not p.is_admin and account_id.startswith("sys:"):
            p.require_scope(SCOPE_ADMIN)

        target_ts = as_of or datetime.now(UTC)
        plan = await container.ledger.get_point_in_time_balance_with_plan(account_id, target_ts)
        return {
            "account_id": plan.account_id,
            "as_of": plan.as_of.isoformat(),
            "balance_nanos": plan.balance_nanos,
            "balance_nanos_str": str(plan.balance_nanos),
            "balance_usd": nanos_to_usd_str(plan.balance_nanos),
            "replay_plan": {
                "accounts_evaluated": plan.accounts_evaluated,
                "checkpoints_used": plan.checkpoints_used,
                "checkpoint_lines_skipped": plan.checkpoint_lines_skipped,
                "delta_lines_scanned": plan.delta_lines_scanned,
                "used_pure_id_range": plan.used_pure_id_range,
            },
        }

    # --- Admin Schema Migrations & Declarative Monthly Partitioning ---
    @app.get("/v1/admin/schema/migrations")
    async def get_schema_migrations(request: Request) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        status = await container.migrations.get_status()
        return {
            "dialect": status.dialect,
            "migrations_dir": status.migrations_dir,
            "applied_count": len(status.applied),
            "pending_count": len(status.pending),
            "skipped_count": len(status.skipped),
            "checksum_mismatches": status.checksum_mismatches,
            "applied": [
                {
                    "version": a.version,
                    "name": a.name,
                    "checksum_sha256": a.checksum_sha256,
                    "execution_ms": a.execution_ms,
                    "applied_at": a.applied_at.isoformat(),
                }
                for a in status.applied
            ],
            "pending": [
                {
                    "version": p.version,
                    "name": p.name,
                    "dialect": p.dialect,
                    "checksum_sha256": p.checksum_sha256,
                }
                for p in status.pending
            ],
            "skipped": [
                {
                    "version": s.version,
                    "name": s.name,
                    "dialect": s.dialect,
                }
                for s in status.skipped
            ],
        }

    @app.post("/v1/admin/schema/migrations/apply")
    async def apply_schema_migrations(
        request: Request,
        body: ApplyMigrationsRequest | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        report = await container.migrations.apply_migrations(
            target_version=body.target_version if body else None,
        )
        return {
            "dialect": report.dialect,
            "applied_now_count": len(report.applied_now),
            "applied_now": [
                {
                    "version": a.version,
                    "name": a.name,
                    "checksum_sha256": a.checksum_sha256,
                    "execution_ms": a.execution_ms,
                    "applied_at": a.applied_at.isoformat(),
                }
                for a in report.applied_now
            ],
            "already_applied": report.already_applied,
            "skipped": report.skipped,
        }

    @app.get("/v1/admin/storage/partitions")
    async def list_storage_partitions(
        request: Request,
        table_name: str | None = Query(default=None, pattern="^(ledger_lines|usage_events)$"),
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        target_tables = [table_name] if table_name else sorted(PARTITIONED_TABLE_SPECS)
        tables_out: list[dict[str, object]] = []
        for tbl in target_tables:
            spec = PARTITIONED_TABLE_SPECS[tbl]
            is_part = await container.partitions.is_table_partitioned(tbl)
            parts = await container.partitions.list_partitions(tbl)
            tables_out.append(
                {
                    "table_name": spec.table_name,
                    "partition_column": spec.partition_column,
                    "description": spec.description,
                    "is_partitioned": is_part,
                    "partition_count": len(parts),
                    "partitions": [
                        {
                            "partition_name": p.partition_name,
                            "schema": p.schema,
                            "bound_expression": p.bound_expression,
                            "is_default": p.is_default,
                            "range_start": p.range_start.isoformat() if p.range_start else None,
                            "range_end": p.range_end.isoformat() if p.range_end else None,
                            "size_bytes": p.size_bytes,
                            "approx_rows": p.approx_rows,
                        }
                        for p in parts
                    ],
                }
            )
        return {
            "dialect": container.partitions.dialect,
            "tables": tables_out,
        }

    @app.post("/v1/admin/storage/partitions/ensure")
    async def ensure_storage_partitions(
        body: EnsurePartitionsRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        res = await container.partitions.ensure_monthly_partitions(
            body.table_name,
            reference_time=body.reference_time,
            months_back=body.months_back,
            months_ahead=body.months_ahead,
            dry_run=body.dry_run,
        )
        return {
            "table_name": res.table_name,
            "schema": res.schema,
            "dialect": res.dialect,
            "dry_run": res.dry_run,
            "created": res.created,
            "existing": res.existing,
            "planned_ddl": res.planned_ddl,
        }

    @app.get("/v1/admin/admission/leases")
    async def get_admission_leases(
        request: Request,
        org_id: str | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        return await container.admission.get_stats(org_id=org_id)

    @app.post("/v1/admin/admission/leases/{org_id}/revoke")
    async def revoke_admission_leases(
        org_id: str,
        request: Request,
        body: RevokeLeasesRequest | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        res = await container.admission.revoke_org_leases(
            org_id,
            reason=body.reason if body else "admin_revoked",
            mark_frozen=body.mark_frozen if body else False,
        )
        return {
            "org_id": res.org_id,
            "reason": res.reason,
            "revoked_leases": res.revoked_leases,
            "released_unencumbered_nanos": res.released_unencumbered_nanos,
            "released_unencumbered_usd": nanos_to_usd_str(res.released_unencumbered_nanos),
            "in_flight_preserved_nanos": res.in_flight_preserved_nanos,
            "in_flight_preserved_usd": nanos_to_usd_str(res.in_flight_preserved_nanos),
        }

    @app.get("/v1/admin/rollup/stats")
    async def get_rollup_stats(request: Request) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        return await container.rollup.get_stats()

    @app.post("/v1/admin/rollup/flush")
    async def flush_usage_rollups(
        request: Request,
        body: FlushRollupRequest | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        rep = await container.rollup.flush(
            max_events=body.max_events if body else 10_000,
        )
        return {
            "drained_events": rep.drained_events,
            "settled_events": rep.settled_events,
            "idempotent_replays_skipped": rep.idempotent_replays_skipped,
            "direct_db_fallback_events": rep.direct_db_fallback_events,
            "rollup_journals_posted": rep.rollup_journals_posted,
            "total_revenue_nanos": rep.total_revenue_nanos,
            "total_revenue_usd": nanos_to_usd_str(rep.total_revenue_nanos),
            "total_cogs_nanos": rep.total_cogs_nanos,
            "total_cogs_usd": nanos_to_usd_str(rep.total_cogs_nanos),
            "write_amplification_reduction_x": rep.write_amplification_reduction_x,
            "remaining_pending": rep.remaining_pending,
            "buckets": [
                {
                    "org_id": b.org_id,
                    "model": b.model,
                    "pricing_version_id": b.pricing_version_id,
                    "window_start": b.window_start.isoformat(),
                    "event_count": b.event_count,
                    "total_revenue_nanos": b.total_revenue_nanos,
                    "total_cogs_nanos": b.total_cogs_nanos,
                    "journal_entry_id": b.journal_entry_id,
                }
                for b in rep.buckets
            ],
        }

    # --- Postpaid Billing Period Close & Immutable Line-Item Invoices ---
    @app.post("/v1/orgs/{org_id}/invoices/close", status_code=201)
    async def close_org_billing_period(
        org_id: str,
        body: CloseBillingPeriodRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        rec = await container.invoices.close_billing_period(
            org_id=org_id,
            period_start=body.period_start,
            period_end=body.period_end,
            due_days=body.due_days,
            idempotency_key=body.idempotency_key,
            stripe_customer_id=body.stripe_customer_id,
            currency=body.currency,
            tax_rate_bps=body.tax_rate_bps,
        )
        return serialize_invoice(
            rec.invoice,
            line_items=rec.line_items,
            include_stripe_payload=True,
            idempotent_replay=rec.idempotent_replay,
        )

    @app.get("/v1/orgs/{org_id}/invoices")
    async def list_org_invoices(
        org_id: str,
        request: Request,
        status: str | None = Query(default=None, pattern="^(FINALIZED|PAID|VOID)$"),
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        rows = await container.invoices.list_invoices(
            org_id=org_id,
            status=status,
            limit=limit,
            offset=offset,
        )
        return {
            "org_id": org_id,
            "invoices": [serialize_invoice(r, include_stripe_payload=False) for r in rows],
            "limit": limit,
            "offset": offset,
        }

    @app.get("/v1/invoices")
    async def list_invoices(
        request: Request,
        org_id: str | None = None,
        status: str | None = Query(default=None, pattern="^(FINALIZED|PAID|VOID)$"),
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        effective_org = p.effective_org_filter(org_id)
        rows = await container.invoices.list_invoices(
            org_id=effective_org,
            status=status,
            limit=limit,
            offset=offset,
        )
        return {
            "invoices": [serialize_invoice(r, include_stripe_payload=False) for r in rows],
            "limit": limit,
            "offset": offset,
        }

    @app.get("/v1/invoices/{invoice_id}")
    async def get_invoice(
        invoice_id: str,
        request: Request,
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        rec = await container.invoices.get_invoice(
            invoice_id,
            expected_org_id=p.org_id,
        )
        return serialize_invoice(
            rec.invoice,
            line_items=rec.line_items,
            include_stripe_payload=True,
        )

    @app.post("/v1/invoices/{invoice_id}/void")
    async def void_invoice(
        invoice_id: str,
        request: Request,
        body: VoidInvoiceRequest | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        rec = await container.invoices.void_invoice(
            invoice_id,
            reason=body.reason if body else "admin_voided",
        )
        return serialize_invoice(
            rec.invoice,
            line_items=rec.line_items,
            include_stripe_payload=True,
        )

    @app.post("/v1/invoices/{invoice_id}/mark-paid")
    async def mark_invoice_paid(
        invoice_id: str,
        request: Request,
        body: MarkInvoicePaidRequest | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        rec = await container.invoices.mark_invoice_paid(
            invoice_id,
            stripe_invoice_id=body.stripe_invoice_id if body else None,
            payment_journal_entry_id=body.payment_journal_entry_id if body else None,
            paid_at=body.paid_at if body else None,
        )
        return serialize_invoice(
            rec.invoice,
            line_items=rec.line_items,
            include_stripe_payload=True,
        )

    # --- Automated Prepaid Low-Balance Auto-Topup ---
    @app.put("/v1/orgs/{org_id}/auto-topup")
    async def configure_org_auto_topup(
        org_id: str,
        body: ConfigureAutoTopupRequest,
        request: Request,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        await container.auto_topup.configure_org(
            org_id=org_id,
            is_enabled=body.is_enabled,
            auto_topup_threshold_nanos=_parse_usd_nanos(
                body.auto_topup_threshold_usd, "auto_topup_threshold_usd"
            ),
            auto_topup_amount_nanos=_parse_usd_nanos(
                body.auto_topup_amount_usd, "auto_topup_amount_usd"
            ),
            monthly_topup_cap_nanos=_parse_usd_nanos(
                body.monthly_topup_cap_usd, "monthly_topup_cap_usd"
            ),
            cooldown_seconds=body.cooldown_seconds,
            stripe_customer_id=body.stripe_customer_id,
            stripe_payment_method_id=body.stripe_payment_method_id,
            currency=body.currency,
        )
        return await container.auto_topup.get_status(org_id)

    @app.get("/v1/orgs/{org_id}/auto-topup")
    async def get_org_auto_topup(
        org_id: str,
        request: Request,
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        return await container.auto_topup.get_status(org_id)

    @app.post("/v1/orgs/{org_id}/auto-topup/evaluate")
    async def evaluate_org_auto_topup(
        org_id: str,
        request: Request,
        body: TriggerAutoTopupRequest | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        dec = await container.auto_topup.maybe_trigger(
            org_id=org_id,
            trigger_source=body.trigger_source if body else "manual_evaluate",
            trigger_reference_id=body.trigger_reference_id if body else None,
        )
        return {
            "org_id": org_id,
            "triggered": dec.triggered,
            "skip_reason": dec.skip_reason,
            "available_balance_nanos": dec.available_balance_nanos,
            "available_balance_usd": nanos_to_usd_str(dec.available_balance_nanos),
            "threshold_nanos": dec.threshold_nanos,
            "threshold_usd": nanos_to_usd_str(dec.threshold_nanos),
            "attempt": serialize_auto_topup_attempt(dec.attempt) if dec.attempt else None,
        }

    @app.post("/v1/orgs/{org_id}/auto-topup/release-lock")
    async def release_org_auto_topup_lock(
        org_id: str,
        request: Request,
        body: ReleaseAutoTopupLockRequest | None = None,
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        await container.auto_topup.release_in_flight_lock(
            org_id,
            reason=body.reason if body else "admin_released",
        )
        return await container.auto_topup.get_status(org_id)

    @app.get("/v1/orgs/{org_id}/auto-topup/attempts")
    async def list_org_auto_topup_attempts(
        org_id: str,
        request: Request,
        status: str | None = Query(
            default=None, pattern="^(PENDING|CHARGING|SUCCEEDED|FAILED|CANCELED)$"
        ),
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        rows = await container.auto_topup.list_attempts(
            org_id=org_id,
            status=status,
            limit=limit,
            offset=offset,
        )
        return {
            "org_id": org_id,
            "attempts": [serialize_auto_topup_attempt(r) for r in rows],
            "limit": limit,
            "offset": offset,
        }

    # --- Auditable Credit Memos & AR Write-Offs ---
    @app.post("/v1/orgs/{org_id}/credit-memos", status_code=201)
    async def create_org_credit_memo(
        org_id: str,
        body: CreateCreditMemoRequest,
        request: Request,
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ADMIN)
        res = await container.credits.issue_credit_memo(
            org_id=org_id,
            memo_type=body.memo_type,
            amount_nanos=_parse_usd_nanos(body.amount_usd, "amount_usd"),
            tax_adjustment_nanos=_parse_usd_nanos(body.tax_adjustment_usd, "tax_adjustment_usd"),
            reason_code=body.reason_code,
            reason_detail=body.reason_detail,
            operator_id=p.key_id,
            idempotency_key=body.idempotency_key,
            invoice_id=body.invoice_id,
            reference_id=body.reference_id,
            expires_at=body.expires_at,
            effective_at=body.effective_at,
        )
        return serialize_credit_memo(res.memo, idempotent_replay=res.idempotent_replay)

    @app.get("/v1/orgs/{org_id}/credit-memos")
    async def list_org_credit_memos(
        org_id: str,
        request: Request,
        memo_type: str | None = Query(
            default=None, pattern="^(PREPAID_CREDIT|AR_CREDIT_MEMO|AR_WRITEOFF)$"
        ),
        reason_code: str | None = Query(
            default=None,
            pattern="^(SLA_BREACH|BILLING_ERROR|SERVICE_OUTAGE|GOODWILL|BAD_DEBT_WRITEOFF|DUPLICATE_CHARGE|CONTRACT_ADJUSTMENT)$",
        ),
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        p.enforce_org(org_id)
        rows = await container.credits.list_credit_memos(
            org_id=org_id,
            memo_type=memo_type,
            reason_code=reason_code,
            limit=limit,
            offset=offset,
        )
        return {
            "org_id": org_id,
            "credit_memos": [serialize_credit_memo(r) for r in rows],
            "limit": limit,
            "offset": offset,
        }

    @app.get("/v1/credit-memos")
    async def list_credit_memos(
        request: Request,
        org_id: str | None = None,
        memo_type: str | None = Query(
            default=None, pattern="^(PREPAID_CREDIT|AR_CREDIT_MEMO|AR_WRITEOFF)$"
        ),
        reason_code: str | None = Query(
            default=None,
            pattern="^(SLA_BREACH|BILLING_ERROR|SERVICE_OUTAGE|GOODWILL|BAD_DEBT_WRITEOFF|DUPLICATE_CHARGE|CONTRACT_ADJUSTMENT)$",
        ),
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        effective_org = p.effective_org_filter(org_id)
        rows = await container.credits.list_credit_memos(
            org_id=effective_org,
            memo_type=memo_type,
            reason_code=reason_code,
            limit=limit,
            offset=offset,
        )
        return {
            "credit_memos": [serialize_credit_memo(r) for r in rows],
            "limit": limit,
            "offset": offset,
        }

    @app.get("/v1/credit-memos/{memo_id}")
    async def get_credit_memo(
        memo_id: str,
        request: Request,
    ) -> dict[str, object]:
        p = _principal(request)
        p.require_scope(SCOPE_ORG_READ)
        memo = await container.credits.get_credit_memo(memo_id, expected_org_id=p.org_id)
        return serialize_credit_memo(memo)

    # --- Interactive Demo / Chaos Endpoints (gated by enable_demo_endpoints) ---
    @app.post("/v1/demo/stripe-webhook")
    async def demo_stripe_webhook(
        body: DemoStripeWebhookRequest, request: Request
    ) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        if not c.enable_demo_endpoints:
            raise DemoDisabledError("Demo endpoints are disabled in this environment.")
        nanos = _parse_usd_nanos(body.amount_usd, "amount_usd")
        amount_cents = (nanos + NANO_PER_CENT // 2) // NANO_PER_CENT
        if amount_cents <= 0:
            raise InvalidRequestError("amount_usd must be at least $0.01")
        ev_id = body.event_id or f"evt_qa_{uuid.uuid4().hex[:10]}"
        obj_field = (
            "amount_paid"
            if body.event_type in ("invoice.paid", "payment_intent.succeeded")
            else "amount_refunded"
            if body.event_type == "charge.refunded"
            else "amount"
        )
        obj: dict[str, object] = {
            "id": f"obj_{uuid.uuid4().hex[:10]}",
            obj_field: amount_cents,
            "metadata": {
                "org_id": body.org_id,
                "auto_freeze": "true" if body.auto_freeze else "false",
            },
        }
        raw = json.dumps({"id": ev_id, "type": body.event_type, "data": {"object": obj}}).encode()
        sig = sign_stripe_payload(raw, c.stripe_webhook_secret)
        res = await container.stripe.process_webhook(raw_body=raw, signature_header=sig)
        return {
            "stripe_event_id": res.event.stripe_event_id,
            "event_type": res.event.event_type,
            "idempotent_replay": res.idempotent_replay,
            "amount_nanos": res.event.amount_nanos,
            "amount_nanos_str": str(res.event.amount_nanos),
            "journal_entry_id": res.event.journal_entry_id,
        }

    @app.post("/v1/demo/simulate")
    async def simulate_chaos(body: SimulateChaosRequest, request: Request) -> dict[str, object]:
        _principal(request).require_scope(SCOPE_ADMIN)
        if not c.enable_demo_endpoints:
            raise DemoDisabledError("Demo endpoints are disabled in this environment.")
        org_id = body.org_id
        await container.ledger.create_organization(
            org_id=org_id,
            name="Acme Agentic AI (Demo)" if org_id == "org_acme_demo" else f"{org_id} (Demo)",
            postpaid_credit_limit_nanos=0,
        )
        run_tag = uuid.uuid4().hex[:8]

        if body.scenario == "concurrency_holds":
            now = datetime.now(UTC)
            await container.credits.grant_credits(
                org_id=org_id,
                amount_nanos=usd_to_nanos("10.00"),
                grant_type="PROMOTIONAL",
                expires_at=now + timedelta(days=7),
                idempotency_key=f"demo_promo:{run_tag}",
            )
            await container.credits.grant_credits(
                org_id=org_id,
                amount_nanos=usd_to_nanos("10.00"),
                grant_type="PREPAID",
                idempotency_key=f"demo_prepaid:{run_tag}",
            )

            async def _worker(i: int) -> str:
                try:
                    h = await container.holds.place_hold(
                        org_id=org_id,
                        model="claude-sonnet-4-5",
                        estimated_max_nanos=usd_to_nanos("1.00"),
                        idempotency_key=f"chaos_hold:{run_tag}:{i}",
                    )
                    await container.metering.ingest_usage(
                        org_id=org_id,
                        idempotency_key=f"chaos_usage:{run_tag}:{i}",
                        request_id=f"req_{run_tag}_{i}",
                        model="claude-sonnet-4-5",
                        input_tokens=20_000,
                        output_tokens=4_000,
                        cache_read_input_tokens=50_000,
                        hold_id=h.id,
                    )
                    return "settled"
                except TokenLedgerError:
                    return "rejected_budget_guard"

            outcomes = await asyncio.gather(*[_worker(i) for i in range(body.concurrency)])
            recon = await container.reconciliation.run_reconciliation()
            return {
                "scenario": body.scenario,
                "attempted": body.concurrency,
                "settled": outcomes.count("settled"),
                "rejected_budget_guard": outcomes.count("rejected_budget_guard"),
                "reconciliation_status": recon.run.status,
                "ledger_invariant_ok": recon.run.ledger_invariant_ok,
                "org_summary": await container.ledger.get_org_summary(org_id),
            }

        if body.scenario == "duplicate_webhooks":
            ev_id = f"evt_demo_{run_tag}"
            payload = json.dumps(
                {
                    "id": ev_id,
                    "type": "invoice.paid",
                    "data": {
                        "object": {
                            "id": f"in_{run_tag}",
                            "amount_paid": 2500,
                            "metadata": {"org_id": org_id},
                        }
                    },
                }
            ).encode()
            sig = sign_stripe_payload(payload, c.stripe_webhook_secret)
            results = await asyncio.gather(
                *[
                    container.stripe.process_webhook(raw_body=payload, signature_header=sig)
                    for _ in range(15)
                ]
            )
            replays = sum(1 for r in results if r.idempotent_replay)
            recon = await container.reconciliation.run_reconciliation()
            return {
                "scenario": body.scenario,
                "webhooks_sent": len(results),
                "applied_once": len(results) - replays,
                "idempotent_replays_blocked": replays,
                "reconciliation_status": recon.run.status,
                "org_summary": await container.ledger.get_org_summary(org_id),
            }

        # chargeback_lifecycle ("LLM jacking"):
        # Top-up $50 -> Attacker burns $30 of Opus tokens -> Dispute Created ($50, auto-freezes org)
        # -> Dispute Lost ($20 unspent prepaid clawed back + $30 real chargeback loss booked)
        pay_raw = json.dumps(
            {
                "id": f"evt_pay_{run_tag}",
                "type": "invoice.paid",
                "data": {
                    "object": {
                        "id": f"in_{run_tag}",
                        "amount_paid": 5000,
                        "metadata": {"org_id": org_id},
                    }
                },
            }
        ).encode()
        await container.stripe.process_webhook(
            raw_body=pay_raw, signature_header=sign_stripe_payload(pay_raw, c.stripe_webhook_secret)
        )

        # Attacker burns $30.00 of Opus tokens (200k input = $3.00, 360k output = $27.00 -> $30.00)
        h_burn = await container.holds.place_hold(
            org_id=org_id,
            model="claude-opus-4-5",
            estimated_max_nanos=usd_to_nanos("35.00"),
            idempotency_key=f"cb_hold_{run_tag}",
        )
        await container.metering.ingest_usage(
            org_id=org_id,
            idempotency_key=f"cb_usage_{run_tag}",
            request_id=f"req_cb_{run_tag}",
            model="claude-opus-4-5",
            input_tokens=200_000,
            output_tokens=360_000,
            hold_id=h_burn.id,
        )

        for etype, eid, obj in [
            (
                "charge.dispute.created",
                f"evt_disp_{run_tag}",
                {
                    "id": f"dp_{run_tag}",
                    "amount": 5000,
                    "metadata": {"org_id": org_id, "auto_freeze": "true"},
                },
            ),
            (
                "charge.dispute.lost",
                f"evt_lost_{run_tag}",
                {"id": f"dp_{run_tag}", "amount": 5000, "metadata": {"org_id": org_id}},
            ),
        ]:
            raw = json.dumps({"id": eid, "type": etype, "data": {"object": obj}}).encode()
            sig = sign_stripe_payload(raw, c.stripe_webhook_secret)
            await container.stripe.process_webhook(raw_body=raw, signature_header=sig)

        recon = await container.reconciliation.run_reconciliation()
        return {
            "scenario": body.scenario,
            "events_processed": [
                "invoice.paid ($50.00)",
                "usage_burn ($30.00 Opus)",
                "charge.dispute.created (auto-freeze)",
                "charge.dispute.lost ($20.00 prepaid clawback + $30.00 chargeback loss)",
            ],
            "reconciliation_status": recon.run.status,
            "org_summary": await container.ledger.get_org_summary(org_id),
        }

    return app


app = create_app()
