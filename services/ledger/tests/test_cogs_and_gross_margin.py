from __future__ import annotations

import json
from datetime import UTC, datetime

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from token_ledger.api import LedgerContainer
from token_ledger.errors import InvalidRequestError
from token_ledger.ledger_service import (
    SYS_INFERENCE_COGS,
    SYS_PROVIDER_PAYABLE,
    SYS_USAGE_REVENUE,
)
from token_ledger.money import usd_to_nanos
from token_ledger_sdk import TokenLedgerClient


@pytest.mark.asyncio
async def test_double_entry_cogs_markup_byok_and_underwater_enterprise_margins(
    container: LedgerContainer,
) -> None:
    """Verify compound COGS journal entries, markup, BYOK 0-COGS fees, underwater contracts, and 6-assertion recon."""
    epoch = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    for oid in ("org_margin_saas", "org_margin_byok", "org_margin_underwater", "org_margin_pilot"):
        await container.ledger.create_organization(org_id=oid, name=oid)
        await container.credits.grant_credits(
            org_id=oid,
            amount_nanos=usd_to_nanos("25.00"),
            idempotency_key=f"grant:{oid}",
        )

    # 1. Hosted LLM with +25% platform markup (`markup_bps=2500`) and 5% + $0.005 BYOK fee
    await container.pricing.publish_pricing_version(
        model="custom/managed-llama-405b",
        provider="together-enterprise",
        billing_mode="PER_TOKEN",
        input_usd_per_mtok="4.00",
        output_usd_per_mtok="12.00",
        tool_call_usd="0",
        markup_bps=2500,
        cogs_ratio_bps=10_000,
        byok_fee_bps=500,
        byok_flat_fee_usd="0.005",
        effective_from=epoch,
    )

    # 100k in ($0.40) + 50k out ($0.60) = $1.00 upstream COGS; +25% markup = $1.25 revenue -> +$0.25 (+2000 bps)
    r_saas = await container.metering.ingest_usage(
        org_id="org_margin_saas",
        idempotency_key="margin:saas:1",
        request_id="req_margin_saas_1",
        model="custom/managed-llama-405b",
        deployment="managed-cloud-us",
        input_tokens=100_000,
        output_tokens=50_000,
        event_timestamp=datetime(2026, 3, 10, 12, 0, 0, tzinfo=UTC),
    )
    assert r_saas.event.computed_cost_nanos == usd_to_nanos("1.25")
    assert r_saas.event.upstream_cogs_nanos == usd_to_nanos("1.00")
    assert r_saas.event.gross_margin_nanos == usd_to_nanos("0.25")
    assert r_saas.breakdown is not None
    assert r_saas.breakdown.gross_margin_bps == 2000

    # 2. BYOK pre-flight hold -> settled without repeating `is_byok` (inherits `is_byok=True` from hold!)
    byok_hold = await container.holds.place_hold(
        org_id="org_margin_byok",
        model="custom/managed-llama-405b",
        provider="together-enterprise",
        deployment="byok-proxy-eu",
        estimated_max_nanos=usd_to_nanos("0.10"),
        is_byok=True,
        idempotency_key="hold:byok:1",
    )
    with pytest.raises(InvalidRequestError, match="conflicts with hold is_byok"):
        await container.metering.ingest_usage(
            org_id="org_margin_byok",
            idempotency_key="margin:byok:conflict",
            request_id="req_byok_conflict",
            model="custom/managed-llama-405b",
            input_tokens=100_000,
            output_tokens=50_000,
            is_byok=False,
            hold_id=byok_hold.id,
        )

    r_byok = await container.metering.ingest_usage(
        org_id="org_margin_byok",
        idempotency_key="margin:byok:1",
        request_id="req_margin_byok_1",
        model="custom/managed-llama-405b",
        deployment="byok-proxy-eu",
        input_tokens=100_000,
        output_tokens=50_000,
        hold_id=byok_hold.id,
        event_timestamp=datetime(2026, 3, 10, 12, 5, 0, tzinfo=UTC),
    )
    # 5% of $1.00 ($0.05) + $0.005 flat fee = $0.055 revenue, $0.00 COGS -> 100% (10,000 bps) gross margin!
    assert r_byok.event.is_byok is True
    assert r_byok.event.computed_cost_nanos == usd_to_nanos("0.055")
    assert r_byok.event.upstream_cogs_nanos == 0
    assert r_byok.event.gross_margin_nanos == usd_to_nanos("0.055")
    assert r_byok.breakdown is not None
    assert r_byok.breakdown.gross_margin_bps == 10_000

    # 3. Dedicated GPU cluster with wholesale COGS = 60% of list (`cogs_ratio_bps=6000`):
    #    List = $3.60/GPU-hr (1,000 nanos/ms); Wholesale COGS = $2.16/GPU-hr (600 nanos/ms).
    await container.pricing.publish_pricing_version(
        model="custom/h100-sxm-dedicated",
        provider="runpod-wholesale",
        billing_mode="PER_SECOND",
        compute_usd_per_hour="3.60",
        tool_call_usd="0",
        cogs_ratio_bps=6000,
        effective_from=epoch,
    )

    # Underwater enterprise contract: negotiated $1.80/GPU-hr (500 nanos/ms) < 600 nanos/ms wholesale COGS!
    await container.pricing.publish_pricing_override(
        org_id="org_margin_underwater",
        model="custom/h100-sxm-dedicated",
        description="Aggressive loss-leader GPU contract",
        compute_usd_per_hour="1.80",
        effective_from=epoch,
    )
    r_under = await container.metering.ingest_usage(
        org_id="org_margin_underwater",
        idempotency_key="margin:underwater:1",
        request_id="req_underwater_1",
        model="custom/h100-sxm-dedicated",
        deployment="k8s-h100-west",
        compute_ms=100_000,  # 100s: revenue = $0.05 (50M nanos), COGS = $0.06 (60M nanos) -> -$0.01 (-2000 bps)
        event_timestamp=datetime(2026, 3, 10, 13, 0, 0, tzinfo=UTC),
    )
    assert r_under.event.computed_cost_nanos == usd_to_nanos("0.05")
    assert r_under.event.upstream_cogs_nanos == usd_to_nanos("0.06")
    assert r_under.event.gross_margin_nanos == -usd_to_nanos("0.01")
    assert r_under.breakdown is not None
    assert r_under.breakdown.gross_margin_bps == -2000

    # 4. 100%-discounted pilot org ($0.00 customer revenue, $0.06 real GPU COGS -> posts USAGE_COGS journal!)
    await container.pricing.publish_pricing_override(
        org_id="org_margin_pilot",
        model="custom/h100-sxm-dedicated",
        description="100% free POC pilot",
        contract_discount_bps=10_000,
        effective_from=epoch,
    )
    r_pilot = await container.metering.ingest_usage(
        org_id="org_margin_pilot",
        idempotency_key="margin:pilot:1",
        request_id="req_pilot_1",
        model="custom/h100-sxm-dedicated",
        deployment="k8s-h100-west",
        compute_ms=100_000,
        event_timestamp=datetime(2026, 3, 10, 13, 5, 0, tzinfo=UTC),
    )
    assert r_pilot.event.computed_cost_nanos == 0
    assert r_pilot.event.upstream_cogs_nanos == usd_to_nanos("0.06")
    assert r_pilot.event.gross_margin_nanos == -usd_to_nanos("0.06")
    assert r_pilot.event.journal_entry_id is not None

    # Verify exact system ledger account balances:
    # Revenue = $1.25 + $0.055 + $0.05 + $0.00 = $1.355
    # COGS    = $1.00 + $0.00  + $0.06 + $0.06 = $1.12
    # Margin  = $1.355 - $1.12 = +$0.235
    expected_rev = usd_to_nanos("1.355")
    expected_cogs = usd_to_nanos("1.12")
    assert await container.ledger.get_account_balance(SYS_USAGE_REVENUE) == expected_rev
    assert await container.ledger.get_account_balance(SYS_INFERENCE_COGS) == expected_cogs
    assert await container.ledger.get_account_balance(SYS_PROVIDER_PAYABLE) == expected_cogs

    # 5. FinOps Gross-Margin Analytics across org, provider, and deployment
    by_org = await container.metering.get_gross_margin_analytics(group_by="org")
    assert by_org["totals"]["revenue_nanos"] == expected_rev  # type: ignore[index]
    assert by_org["totals"]["upstream_cogs_nanos"] == expected_cogs  # type: ignore[index]
    assert by_org["totals"]["gross_margin_nanos"] == usd_to_nanos("0.235")  # type: ignore[index]
    assert by_org["totals"]["byok_event_count"] == 1  # type: ignore[index]
    assert by_org["totals"]["underwater_event_count"] == 2  # type: ignore[index]

    by_provider = await container.metering.get_gross_margin_analytics(group_by="provider")
    prov_map = {g["provider"]: g for g in by_provider["groups"]}  # type: ignore[attr-defined]
    assert prov_map["together-enterprise"]["revenue_nanos"] == usd_to_nanos("1.305")
    assert prov_map["together-enterprise"]["upstream_cogs_nanos"] == usd_to_nanos("1.00")
    assert prov_map["runpod-wholesale"]["revenue_nanos"] == usd_to_nanos("0.05")
    assert prov_map["runpod-wholesale"]["upstream_cogs_nanos"] == usd_to_nanos("0.12")
    assert prov_map["runpod-wholesale"]["gross_margin_nanos"] == -usd_to_nanos("0.07")

    by_dep = await container.metering.get_gross_margin_analytics(group_by="deployment")
    dep_map = {g["deployment"]: g for g in by_dep["groups"]}  # type: ignore[attr-defined]
    assert dep_map["byok-proxy-eu"]["gross_margin_bps"] == 10_000
    assert dep_map["k8s-h100-west"]["underwater_event_count"] == 2

    # 6. 6-Assertion Snapshot Reconciliation is strictly CLEAN
    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.run.ledger_invariant_ok is True
    assert recon.run.usage_vs_ledger_diff_nanos == 0
    assert recon.run.cogs_vs_ledger_diff_nanos == 0
    assert recon.details["raw_cogs_total_nanos"] == expected_cogs
    assert recon.details["actual_provider_payable_nanos"] == expected_cogs


@pytest.mark.asyncio
async def test_finops_gross_margins_rest_api_gateway_byok_sdk_and_confidentiality_rbac(
    api_client: httpx.AsyncClient,
) -> None:
    """Verify REST/SDK margin analytics, /gateway/v1/* BYOK platform fee, and strict COGS confidentiality."""
    upstream = FastAPI()

    @upstream.post("/v1/chat/completions")
    async def _mock_chat(request: Request) -> JSONResponse:
        body = await request.json()
        return JSONResponse(
            content={
                "id": "chatcmpl_margin_gw",
                "object": "chat.completion",
                "model": body["model"],
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "OK"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 100_000, "completion_tokens": 50_000},
            }
        )

    app_container: LedgerContainer = api_client._transport.app.state.container  # type: ignore[attr-defined]
    app_container.gateway.http_transport = httpx.ASGITransport(app=upstream)
    app_container.gateway.upstream_base_url = "http://mock-margin-upstream.internal/v1"
    app_container.gateway.upstream_api_key = "sk-platform-wholesale-key"

    await api_client.post("/v1/orgs", json={"org_id": "org_finops_api", "name": "FinOps API Org"})
    await api_client.post("/v1/orgs/org_finops_api/credits", json={"amount_usd": "20.00"})

    # Publish model with $2.00/$8.00 base ($0.20 + $0.40 = $0.60 base for 100k/50k),
    # +20% markup ($0.72 managed customer price), 75% wholesale COGS ($0.45 COGS -> +$0.27 = 3750 bps margin),
    # and 5% BYOK platform fee ($0.03 BYOK customer price, $0.00 COGS -> 10000 bps margin).
    r_pub = await api_client.post(
        "/v1/pricing",
        json={
            "model": "custom/finops-gpt",
            "provider": "openai-enterprise",
            "billing_mode": "PER_TOKEN",
            "input_usd_per_mtok": "2.00",
            "output_usd_per_mtok": "8.00",
            "tool_call_usd": "0",
            "markup_bps": 2000,
            "cogs_ratio_bps": 7500,
            "byok_fee_bps": 500,
            "effective_from": "2026-01-01T00:00:00Z",
        },
    )
    assert r_pub.status_code == 201

    admin_sdk = TokenLedgerClient(http_client=api_client)
    managed_est = await admin_sdk.estimate_cost(
        model="custom/finops-gpt",
        input_tokens=100_000,
        output_tokens=50_000,
    )
    assert managed_est["estimated_cost_nanos"] == usd_to_nanos("0.72")
    assert managed_est["upstream_cogs_nanos"] == usd_to_nanos("0.45")
    assert managed_est["gross_margin_nanos"] == usd_to_nanos("0.27")
    assert managed_est["gross_margin_bps"] == 3750

    byok_est = await admin_sdk.estimate_cost(
        model="custom/finops-gpt",
        input_tokens=100_000,
        output_tokens=50_000,
        is_byok=True,
    )
    assert byok_est["estimated_cost_nanos"] == usd_to_nanos("0.03")
    assert byok_est["upstream_cogs_nanos"] == 0
    assert byok_est["gross_margin_bps"] == 10_000

    # Issue tenant key with holds:write + usage:write + org:read (non-admin)
    issued = await admin_sdk.create_api_key(
        name="tenant-gw-key",
        org_id="org_finops_api",
        scopes=["holds:write", "usage:write", "org:read"],
    )
    tenant_headers = {"Authorization": f"Bearer {issued['api_key']}"}

    # 1) Managed inference call via /gateway/v1/chat/completions -> $0.72 billed, $0.45 COGS
    r_gw_managed = await api_client.post(
        "/gateway/v1/chat/completions",
        headers={**tenant_headers, "Idempotency-Key": "gw_finops_managed"},
        content=json.dumps(
            {
                "model": "custom/finops-gpt",
                "messages": [{"role": "user", "content": "Managed call"}],
            }
        ),
    )
    assert r_gw_managed.status_code == 200
    assert r_gw_managed.headers["X-TokenLedger-Byok"] == "false"
    assert int(r_gw_managed.headers["X-TokenLedger-Cost-Nanos"]) == usd_to_nanos("0.72")

    # 2) BYOK inference call via /gateway/v1/chat/completions (`X-Upstream-Api-Key`) -> $0.03 fee, $0.00 COGS!
    r_gw_byok = await api_client.post(
        "/gateway/v1/chat/completions",
        headers={
            **tenant_headers,
            "X-Upstream-Api-Key": "sk-tenant-own-openai-key",
            "Idempotency-Key": "gw_finops_byok",
        },
        content=json.dumps(
            {
                "model": "custom/finops-gpt",
                "messages": [{"role": "user", "content": "BYOK call"}],
            }
        ),
    )
    assert r_gw_byok.status_code == 200
    assert r_gw_byok.headers["X-TokenLedger-Byok"] == "true"
    assert int(r_gw_byok.headers["X-TokenLedger-Cost-Nanos"]) == usd_to_nanos("0.03")

    # Admin FinOps analytics via Python SDK: $0.75 total revenue, $0.45 total COGS, +$0.30 (+4000 bps = 40.00%) margin
    margins = await admin_sdk.get_gross_margin_analytics(group_by="org", org_id="org_finops_api")
    assert margins["totals"]["revenue_nanos"] == usd_to_nanos("0.75")
    assert margins["totals"]["upstream_cogs_nanos"] == usd_to_nanos("0.45")
    assert margins["totals"]["gross_margin_nanos"] == usd_to_nanos("0.30")
    assert margins["totals"]["gross_margin_bps"] == 4000
    assert margins["totals"]["byok_event_count"] == 1

    # Confidentiality & RBAC checks: non-admin tenant key MUST NOT access /v1/finops/margins
    # or see internal wholesale COGS / provider_payable lines on any read endpoint!
    r_denied = await api_client.get("/v1/finops/margins", headers=tenant_headers)
    assert r_denied.status_code == 403

    t_events = (await api_client.get("/v1/usage/events", headers=tenant_headers)).json()["events"]
    assert len(t_events) == 2
    for ev in t_events:
        assert "upstream_cogs_nanos" not in ev
        assert "gross_margin_nanos" not in ev

    t_summary = (await api_client.get("/v1/usage/summary", headers=tenant_headers)).json()
    assert "upstream_cogs_nanos" not in t_summary["totals"]
    assert "gross_margin_nanos" not in t_summary["totals"]

    t_pricing = (await api_client.get("/v1/pricing", headers=tenant_headers)).json()[
        "pricing_versions"
    ]
    assert all("cogs_ratio_bps" not in pv for pv in t_pricing)

    t_entries = (await api_client.get("/v1/ledger/entries", headers=tenant_headers)).json()[
        "entries"
    ]
    assert len(t_entries) >= 2
    for entry in t_entries:
        debits = 0
        credits = 0
        for ln in entry["lines"]:
            assert ln["account_id"] not in (SYS_INFERENCE_COGS, SYS_PROVIDER_PAYABLE)
            if ln["side"] == "DEBIT":
                debits += ln["amount_nanos"]
            else:
                credits += ln["amount_nanos"]
        assert debits == credits

    r_recon = await api_client.post("/v1/reconciliation/run")
    assert r_recon.status_code == 200
    assert r_recon.json()["status"] == "CLEAN"
    assert r_recon.json()["cogs_vs_ledger_diff_nanos"] == 0
