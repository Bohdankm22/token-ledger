from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest

from token_ledger.api import LedgerContainer
from token_ledger.errors import PricingConflictError
from token_ledger.money import usd_to_nanos
from token_ledger_sdk import TokenLedgerClient


@pytest.mark.asyncio
async def test_effective_dated_enterprise_pricing_overrides_and_late_arriving_determinism(
    container: LedgerContainer,
) -> None:
    """Verify per-org custom rate cards, wildcard fallback, and late-arriving Q1 event determinism."""
    for oid in ("org_ent_contract", "org_retail_std"):
        await container.ledger.create_organization(org_id=oid, name=oid)
        await container.credits.grant_credits(
            org_id=oid,
            amount_nanos=usd_to_nanos("50.00"),
            idempotency_key=f"grant:{oid}",
        )

    q1_start = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    q2_start = datetime(2026, 4, 1, 0, 0, 0, tzinfo=UTC)

    # 1. Org-wide 15% blanket enterprise discount ("*")
    wildcard_po = await container.pricing.publish_pricing_override(
        org_id="org_ent_contract",
        model="*",
        description="Enterprise MSA 15% blanket discount",
        contract_discount_bps=1500,
        effective_from=q1_start,
    )

    # 2. Negotiated H100 GPU cluster rate ($2.52/GPU-hr = 700 nanos/ms vs $3.60/GPU-hr = 1000 nanos/ms list)
    gpu_po = await container.pricing.publish_pricing_override(
        org_id="org_ent_contract",
        model="oss/llama-3.3-70b-vllm-h100",
        description="Reserved H100 cluster @ $2.52/GPU-hr",
        compute_usd_per_hour="2.52",
        effective_from=q1_start,
    )
    assert gpu_po.compute_nanos_per_ms == 700

    # 3. Q1 model-specific GPT-4.1 negotiated rate card ($1.20 / $5.00 per MTok, $0 tool fee)
    #    List price for gpt-4.1 is $2.00 / $8.00 per MTok + $0.01/tool_call.
    q1_gpt_po = await container.pricing.publish_pricing_override(
        org_id="org_ent_contract",
        model="gpt-4.1",
        description="Q1 2026 negotiated GPT-4.1 rate card",
        input_usd_per_mtok="1.20",
        output_usd_per_mtok="5.00",
        tool_call_usd="0",
        effective_from=q1_start,
    )

    # Verify wildcard fallback on claude-sonnet-4-5 (100k in @ $3/M = $0.30, 10k out @ $15/M = $0.15 -> $0.45 list; -15% = $0.3825)
    sonnet_res = await container.metering.ingest_usage(
        org_id="org_ent_contract",
        idempotency_key="ent:sonnet:q1",
        request_id="req_sonnet_q1",
        model="claude-sonnet-4-5",
        input_tokens=100_000,
        output_tokens=10_000,
        event_timestamp=datetime(2026, 2, 15, 12, 0, 0, tzinfo=UTC),
    )
    assert sonnet_res.event.pricing_override_id == wildcard_po.id
    assert sonnet_res.event.applied_discount_bps == 1500
    assert sonnet_res.event.computed_cost_nanos == usd_to_nanos("0.3825")

    # Verify negotiated H100 GPU rate (10,000 ms = 10s @ 700 nanos/ms = 7,000,000 nanos = $0.007 vs $0.010 retail)
    ent_gpu_res = await container.metering.ingest_usage(
        org_id="org_ent_contract",
        idempotency_key="ent:gpu:q1",
        request_id="req_gpu_ent",
        model="oss/llama-3.3-70b-vllm-h100",
        compute_ms=10_000,
        event_timestamp=datetime(2026, 2, 15, 12, 5, 0, tzinfo=UTC),
    )
    retail_gpu_res = await container.metering.ingest_usage(
        org_id="org_retail_std",
        idempotency_key="retail:gpu:q1",
        request_id="req_gpu_retail",
        model="oss/llama-3.3-70b-vllm-h100",
        compute_ms=10_000,
        event_timestamp=datetime(2026, 2, 15, 12, 5, 0, tzinfo=UTC),
    )
    assert ent_gpu_res.event.pricing_override_id == gpu_po.id
    assert ent_gpu_res.event.computed_cost_nanos == 7_000_000
    assert retail_gpu_res.event.pricing_override_id is None
    assert retail_gpu_res.event.computed_cost_nanos == 10_000_000

    # 4. Renegotiate GPT-4.1 contract for Q2 ($1.00 / $4.00 per MTok + additional 10% contract discount)
    q2_gpt_po = await container.pricing.publish_pricing_override(
        org_id="org_ent_contract",
        model="gpt-4.1",
        description="Q2 2026 volume expansion GPT-4.1 rate card",
        input_usd_per_mtok="1.00",
        output_usd_per_mtok="4.00",
        tool_call_usd="0",
        contract_discount_bps=1000,
        effective_from=q2_start,
    )

    # Back-dated / overlapping override must be rejected with 409 PricingConflictError
    with pytest.raises(PricingConflictError):
        await container.pricing.publish_pricing_override(
            org_id="org_ent_contract",
            model="gpt-4.1",
            contract_discount_bps=2000,
            effective_from=q2_start,
        )

    # Q2 on-time event (100k in @ $1.00/M = $0.10 + 50k out @ $4.00/M = $0.20 -> $0.30 - 10% = $0.27)
    q2_res = await container.metering.ingest_usage(
        org_id="org_ent_contract",
        idempotency_key="ent:gpt41:q2",
        request_id="req_gpt41_q2",
        model="gpt-4.1",
        input_tokens=100_000,
        output_tokens=50_000,
        tool_calls=2,
        event_timestamp=datetime(2026, 4, 2, 10, 0, 0, tzinfo=UTC),
    )
    assert q2_res.event.pricing_override_id == q2_gpt_po.id
    assert q2_res.event.applied_discount_bps == 1000
    assert q2_res.event.computed_cost_nanos == usd_to_nanos("0.27")

    # Late-arriving Q1 event ingested AFTER Q2 contract exists!
    # Must deterministically price at Q1 contract (100k in @ $1.20/M = $0.12 + 50k out @ $5.00/M = $0.25 + 2 tools @ $0 = $0.37)
    late_q1_res = await container.metering.ingest_usage(
        org_id="org_ent_contract",
        idempotency_key="ent:gpt41:late_q1",
        request_id="req_gpt41_late_q1",
        model="gpt-4.1",
        input_tokens=100_000,
        output_tokens=50_000,
        tool_calls=2,
        event_timestamp=datetime(2026, 3, 31, 23, 59, 55, tzinfo=UTC),
    )
    assert late_q1_res.event.pricing_override_id == q1_gpt_po.id
    assert late_q1_res.event.applied_discount_bps == 0
    assert late_q1_res.event.computed_cost_nanos == usd_to_nanos("0.37")

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.run.ledger_invariant_ok is True
    assert recon.run.usage_vs_ledger_diff_nanos == 0


@pytest.mark.asyncio
async def test_graduated_volume_discount_tiers_marginal_slicing_and_path_independence(
    container: LedgerContainer,
) -> None:
    """Verify progressive marginal bracket slicing, 1-nanodollar path-independence, and UTC month reset."""
    tier_spec = [
        (usd_to_nanos("0.00"), 0),  # $0.00 – $1.00: 0% off
        (usd_to_nanos("1.00"), 2000),  # $1.00 – $3.00: 20% off
        (usd_to_nanos("3.00"), 5000),  # $3.00+:        50% off
    ]
    may_epoch = datetime(2026, 5, 1, 0, 0, 0, tzinfo=UTC)

    for oid in ("org_vol_split", "org_vol_lump"):
        await container.ledger.create_organization(org_id=oid, name=oid)
        await container.credits.grant_credits(
            org_id=oid,
            amount_nanos=usd_to_nanos("25.00"),
            idempotency_key=f"grant:{oid}",
        )
        await container.pricing.publish_volume_discount_tiers(
            org_id=oid,
            period_type="MONTHLY",
            tiers=tier_spec,
            effective_from=may_epoch,
        )

    # Using veo-2 ($0.50/sec = 500,000 nanos/ms -> 2,000 ms = $1.00 exact gross!)
    # org_vol_split sends 3 requests totaling $5.00 gross ($0.80 + $1.60 + $2.60):
    # 1) $0.80 gross (1,600 ms) in [$0.00, $0.80] -> $0.80 net, $0.00 discount
    r1 = await container.metering.ingest_usage(
        org_id="org_vol_split",
        idempotency_key="vol:split:1",
        request_id="req_split_1",
        model="veo-2",
        video_ms=1_600,
        event_timestamp=datetime(2026, 5, 10, 10, 0, 0, tzinfo=UTC),
    )
    assert r1.event.computed_cost_nanos == usd_to_nanos("0.80")
    assert r1.event.volume_discount_nanos == 0

    # 2) $1.60 gross (3,200 ms) spanning [$0.80, $2.40]:
    #    $0.20 @ 0% ($0.20) + $1.40 @ 20% off ($1.12) = $1.32 net ($0.28 volume discount)
    r2 = await container.metering.ingest_usage(
        org_id="org_vol_split",
        idempotency_key="vol:split:2",
        request_id="req_split_2",
        model="veo-2",
        video_ms=3_200,
        event_timestamp=datetime(2026, 5, 15, 12, 0, 0, tzinfo=UTC),
    )
    assert r2.event.computed_cost_nanos == usd_to_nanos("1.32")
    assert r2.event.volume_discount_nanos == usd_to_nanos("0.28")

    # 3) $2.60 gross (5,200 ms) spanning [$2.40, $5.00]:
    #    $0.60 @ 20% off ($0.48) + $2.00 @ 50% off ($1.00) = $1.48 net ($1.12 volume discount)
    r3 = await container.metering.ingest_usage(
        org_id="org_vol_split",
        idempotency_key="vol:split:3",
        request_id="req_split_3",
        model="veo-2",
        video_ms=5_200,
        event_timestamp=datetime(2026, 5, 20, 18, 0, 0, tzinfo=UTC),
    )
    assert r3.event.computed_cost_nanos == usd_to_nanos("1.48")
    assert r3.event.volume_discount_nanos == usd_to_nanos("1.12")

    # Idempotent replay of r3 must preserve exact discounted breakdown
    r3_replay = await container.metering.ingest_usage(
        org_id="org_vol_split",
        idempotency_key="vol:split:3",
        request_id="req_split_3",
        model="veo-2",
        video_ms=5_200,
        event_timestamp=datetime(2026, 5, 20, 18, 0, 0, tzinfo=UTC),
    )
    assert r3_replay.idempotent_replay is True
    assert r3_replay.event.computed_cost_nanos == usd_to_nanos("1.48")
    assert r3_replay.breakdown is not None
    assert r3_replay.breakdown.total_nanos == usd_to_nanos("1.48")
    assert r3_replay.breakdown.volume_discount_nanos == usd_to_nanos("1.12")

    # Path-independence check: org_vol_lump sends a single $5.00 gross request (10,000 ms)
    lump = await container.metering.ingest_usage(
        org_id="org_vol_lump",
        idempotency_key="vol:lump:1",
        request_id="req_lump_1",
        model="veo-2",
        video_ms=10_000,
        event_timestamp=datetime(2026, 5, 20, 18, 0, 0, tzinfo=UTC),
    )
    split_total_nanos = (
        r1.event.computed_cost_nanos + r2.event.computed_cost_nanos + r3.event.computed_cost_nanos
    )
    assert split_total_nanos == usd_to_nanos("3.60")
    assert lump.event.computed_cost_nanos == split_total_nanos
    assert lump.event.volume_discount_nanos == usd_to_nanos("1.40")

    # Crossing into June 2026 UTC calendar window resets the monthly tier accumulator back to $0.00!
    june_res = await container.metering.ingest_usage(
        org_id="org_vol_split",
        idempotency_key="vol:split:june1",
        request_id="req_split_june1",
        model="veo-2",
        video_ms=1_000,  # $0.50 gross in new month -> 0% bracket -> $0.50 net
        event_timestamp=datetime(2026, 6, 1, 0, 0, 5, tzinfo=UTC),
    )
    assert june_res.event.computed_cost_nanos == usd_to_nanos("0.50")
    assert june_res.event.volume_discount_nanos == 0

    summary = await container.metering.get_usage_summary(org_id="org_vol_split")
    assert summary["totals"]["volume_discount_nanos"] == usd_to_nanos("1.40")  # type: ignore[index]

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.run.ledger_invariant_ok is True
    assert recon.run.usage_vs_ledger_diff_nanos == 0


@pytest.mark.asyncio
async def test_enterprise_rate_cards_rest_api_sdk_holds_and_rbac_isolation(
    api_client: httpx.AsyncClient,
) -> None:
    """Verify REST endpoints, Python SDK helpers, negotiated pre-flight holds, and RBAC tenant isolation."""
    for oid in ("org_api_ent", "org_api_other"):
        r = await api_client.post("/v1/orgs", json={"org_id": oid, "name": oid})
        assert r.status_code == 201
        g = await api_client.post(f"/v1/orgs/{oid}/credits", json={"amount_usd": "20.00"})
        assert g.status_code == 201

    sdk = TokenLedgerClient(http_client=api_client)

    # Publish enterprise rate card & monthly volume tiers via Python SDK
    po = await sdk.create_pricing_override(
        org_id="org_api_ent",
        model="gpt-4.1",
        description="SDK enterprise GPT-4.1 contract ($1.00/$4.00 per MTok)",
        input_usd_per_mtok="1.00",
        output_usd_per_mtok="4.00",
        tool_call_usd="0",
        effective_from="2026-01-01T00:00:00Z",
    )
    assert po["id"].startswith("po_")

    vt = await sdk.create_volume_tiers(
        org_id="org_api_ent",
        period_type="MONTHLY",
        tiers=[
            {"min_spend_usd": "0.00", "discount_bps": 0},
            {"min_spend_usd": "0.50", "discount_bps": 2500},
        ],
        effective_from="2026-01-01T00:00:00Z",
    )
    assert len(vt["volume_tiers"]) == 2

    # Global volume tiers endpoint also works
    g_vt = await sdk.create_volume_tiers(
        period_type="MONTHLY",
        tiers=[
            {"min_spend_usd": "0.00", "discount_bps": 0},
            {"min_spend_usd": "10.00", "discount_bps": 1000},
        ],
        effective_from="2026-01-01T00:00:00Z",
    )
    assert g_vt["org_id"] is None
    listed_global = await sdk.list_volume_tiers()
    assert len(listed_global["volume_tiers"]) == 2

    # Cost estimation with vs. without org_id:
    # 100k in + 50k out on gpt-4.1:
    # - Retail list ($2/$8): $0.20 + $0.40 = $0.60 (600,000,000 nanos)
    # - Enterprise contract ($1/$4): $0.10 + $0.20 = $0.30 (300,000,000 nanos)
    retail_est = await sdk.estimate_cost(
        model="gpt-4.1",
        input_tokens=100_000,
        output_tokens=50_000,
        as_of="2026-06-15T12:00:00Z",
    )
    ent_est = await sdk.estimate_cost(
        model="gpt-4.1",
        org_id="org_api_ent",
        input_tokens=100_000,
        output_tokens=50_000,
        as_of="2026-06-15T12:00:00Z",
    )
    assert retail_est["estimated_cost_nanos"] == usd_to_nanos("0.60")
    assert retail_est["pricing_override_id"] is None
    assert ent_est["estimated_cost_nanos"] == usd_to_nanos("0.30")
    assert ent_est["pricing_override_id"] == po["id"]

    # Auto-estimated pre-flight hold for org_api_ent reserves negotiated $0.30 instead of retail $0.60!
    hold = await sdk.place_hold(
        org_id="org_api_ent",
        model="gpt-4.1",
        estimated_input_tokens=100_000,
        max_output_tokens=50_000,
        idempotency_key="hold:ent:negotiated",
    )
    assert hold["held_nanos"] == usd_to_nanos("0.30")

    # Settle hold with 200k in + 100k out ($0.60 contract gross in June -> $0.50 @ 0% + $0.10 @ 25% off = $0.575 net!)
    settled = await sdk.ingest_usage(
        {
            "org_id": "org_api_ent",
            "idempotency_key": "usage:ent:settled",
            "request_id": "req_ent_settled",
            "model": "gpt-4.1",
            "input_tokens": 200_000,
            "output_tokens": 100_000,
            "hold_id": hold["hold_id"],
            "event_timestamp": "2026-06-15T12:01:00Z",
        }
    )
    assert settled["pricing_override_id"] == po["id"]
    assert settled["volume_discount_nanos"] == usd_to_nanos("0.025")
    assert settled["computed_cost_nanos"] == usd_to_nanos("0.575")

    # RBAC & tenant boundary checks using scoped tenant API key
    issued_key = await sdk.create_api_key(
        name="ent-readonly-key",
        org_id="org_api_ent",
        scopes=["org:read"],
    )
    tenant_sdk = TokenLedgerClient(http_client=api_client, api_key=issued_key["api_key"])

    own_overrides = await tenant_sdk.list_pricing_overrides(org_id="org_api_ent")
    assert len(own_overrides["pricing_overrides"]) == 1
    own_tiers = await tenant_sdk.list_volume_tiers(org_id="org_api_ent")
    assert len(own_tiers["volume_tiers"]) == 2

    # Scoped tenant key calling estimate_cost WITHOUT org_id automatically resolves its own contract!
    implicit_est = await tenant_sdk.estimate_cost(
        model="gpt-4.1",
        input_tokens=100_000,
        output_tokens=50_000,
        as_of="2026-06-15T12:00:00Z",
    )
    assert implicit_est["estimated_cost_nanos"] == usd_to_nanos("0.30")
    assert implicit_est["pricing_override_id"] == po["id"]

    # Cross-tenant access & admin mutation attempts must fail with 403
    cross_ov = await api_client.get(
        "/v1/orgs/org_api_other/pricing-overrides",
        headers={"X-API-Key": issued_key["api_key"]},
    )
    assert cross_ov.status_code == 403

    cross_est = await api_client.post(
        "/v1/pricing/estimate",
        json={"model": "gpt-4.1", "org_id": "org_api_other", "input_tokens": 1000},
        headers={"X-API-Key": issued_key["api_key"]},
    )
    assert cross_est.status_code == 403

    unauth_publish = await api_client.post(
        "/v1/orgs/org_api_ent/pricing-overrides",
        json={
            "model": "*",
            "contract_discount_bps": 5000,
            "effective_from": "2026-07-01T00:00:00Z",
        },
        headers={"X-API-Key": issued_key["api_key"]},
    )
    assert unauth_publish.status_code == 403

    recon_resp = await api_client.post("/v1/reconciliation/run")
    assert recon_resp.status_code == 200
    assert recon_resp.json()["status"] == "CLEAN"
