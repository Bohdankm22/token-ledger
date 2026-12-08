from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest

from token_ledger.api import LedgerContainer, create_app
from token_ledger.config import Settings
from token_ledger.money import usd_per_hour_to_nanos_per_ms, usd_per_sec_to_nanos_per_ms
from token_ledger.stripe_service import sign_stripe_payload


def test_gpu_compute_time_nanodollar_conversions() -> None:
    # $3.60 / GPU-hr = $0.001 / GPU-sec = 1,000 nanos / ms
    assert usd_per_hour_to_nanos_per_ms("3.60") == 1_000
    assert usd_per_sec_to_nanos_per_ms("0.001") == 1_000
    with pytest.raises(TypeError):
        usd_per_hour_to_nanos_per_ms(3.6)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        usd_per_sec_to_nanos_per_ms(0.001)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_multi_provider_frontier_oss_gpu_and_zero_cost_ollama_lifecycle(
    api_client: httpx.AsyncClient,
) -> None:
    await api_client.post(
        "/v1/orgs",
        json={"org_id": "org_multiai", "name": "Universal AI Platform", "spend_limit_usd": "50.00"},
    )
    await api_client.post(
        "/v1/orgs/org_multiai/credits",
        json={"amount_usd": "20.00", "grant_type": "PREPAID"},
    )

    # 1. Pre-flight cost estimation & auto-estimated hold for OpenAI o4-mini reasoning tokens
    est_o4 = await api_client.post(
        "/v1/pricing/estimate",
        json={
            "model": "o4-mini",
            "input_tokens": 10_000,
            "output_tokens": 2_000,
            "reasoning_tokens": 5_000,
            "cache_read_input_tokens": 20_000,
        },
    )
    assert est_o4.status_code == 200
    # 10k * $1.10/M ($0.011) + 2k * $4.40/M ($0.0088) + 5k * $4.40/M ($0.022) + 20k * $0.275/M ($0.0055) = $0.047300
    assert est_o4.json()["provider"] == "openai"
    assert est_o4.json()["estimated_cost_usd"] == "0.047300"

    hold_o4 = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_multiai",
            "model": "o4-mini",
            "estimated_input_tokens": 20_000,
            "max_output_tokens": 4_000,
            "estimated_reasoning_tokens": 8_000,
            "deployment": "openai-us-east",
            "idempotency_key": "hold_o4_auto",
        },
    )
    assert hold_o4.status_code == 201
    # 20k * 1100 (22,000,000) + 4k * 4400 (17,600,000) + 8k * 4400 (35,200,000) = 74,800,000 nanos ($0.074800)
    assert hold_o4.json()["held_usd"] == "0.074800"
    assert hold_o4.json()["provider"] == "openai"
    assert hold_o4.json()["deployment"] == "openai-us-east"

    use_o4 = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_multiai",
            "idempotency_key": "use_o4_1",
            "request_id": "chatcmpl_o4_001",
            "model": "o4-mini",
            "deployment": "openai-us-east",
            "input_tokens": 10_000,
            "output_tokens": 2_000,
            "reasoning_tokens": 5_000,
            "cache_read_input_tokens": 20_000,
            "hold_id": hold_o4.json()["hold_id"],
        },
    )
    assert use_o4.status_code == 201
    assert use_o4.json()["computed_cost_usd"] == "0.047300"
    assert use_o4.json()["provider"] == "openai"

    # 2. Self-hosted OSS GPU cluster (vLLM on H100 @ $3.60/GPU-hr = 1,000 nanos/ms)
    hold_vllm = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_multiai",
            "model": "oss/llama-3.3-70b-vllm-h100",
            "estimated_compute_ms": 15_000,  # reserve 15s of H100 GPU = $0.015000
            "deployment": "k8s-gpu-us-west-2",
            "idempotency_key": "hold_vllm_gpu_1",
        },
    )
    assert hold_vllm.status_code == 201
    assert hold_vllm.json()["held_usd"] == "0.015000"
    assert hold_vllm.json()["provider"] == "self-hosted-vllm"

    use_vllm = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_multiai",
            "idempotency_key": "use_vllm_gpu_1",
            "request_id": "cmpl_vllm_99",
            "model": "oss/llama-3.3-70b-vllm-h100",
            "deployment": "k8s-gpu-us-west-2",
            "input_tokens": 4_096,
            "output_tokens": 1_024,
            "compute_ms": 4_250,  # 4.25s on H100 = $0.004250
            "hold_id": hold_vllm.json()["hold_id"],
        },
    )
    assert use_vllm.status_code == 201
    assert use_vllm.json()["computed_cost_usd"] == "0.004250"

    # 3. Serverless OSS DeepSeek-R1 reasoning call (unheld direct metering)
    use_ds = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_multiai",
            "idempotency_key": "use_ds_r1_1",
            "request_id": "req_ds_r1_01",
            "model": "deepseek-r1",
            "deployment": "together-serverless",
            "input_tokens": 100_000,
            "output_tokens": 10_000,
            "reasoning_tokens": 20_000,
        },
    )
    assert use_ds.status_code == 201
    # 100k * $0.55/M ($0.055) + (10k + 20k) * $2.19/M ($0.0657) = $0.120700
    assert use_ds.json()["computed_cost_usd"] == "0.120700"

    # 4. Zero-cost local OSS Ollama dev telemetry ($0.00) -> recorded without 0-amount ledger lines
    use_ollama = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_multiai",
            "idempotency_key": "use_ollama_dev_1",
            "request_id": "ollama_local_01",
            "model": "ollama/llama-3.2-3b",
            "deployment": "local-workstation",
            "input_tokens": 1_500,
            "output_tokens": 600,
            "compute_ms": 820,
        },
    )
    assert use_ollama.status_code == 201
    assert use_ollama.json()["computed_cost_nanos"] == 0
    assert use_ollama.json()["journal_entry_id"] is None

    # 5. Custom HYBRID OSS model (per-token + GPU-hour + flat per-request cold-start fee)
    pub_hybrid = await api_client.post(
        "/v1/pricing",
        json={
            "model": "oss/qwen-2.5-72b-modal",
            "provider": "modal-self-hosted",
            "billing_mode": "HYBRID",
            "input_usd_per_mtok": "0.20",
            "output_usd_per_mtok": "0.40",
            "compute_usd_per_hour": "3.60",
            "request_base_usd": "0.001",
            "tool_call_usd": "0",
            "effective_from": datetime(2025, 1, 1, tzinfo=UTC).isoformat(),
        },
    )
    assert pub_hybrid.status_code == 201

    use_hybrid = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_multiai",
            "idempotency_key": "use_qwen_hybrid_1",
            "request_id": "modal_qwen_01",
            "model": "oss/qwen-2.5-72b-modal",
            "deployment": "modal-a100-eu",
            "input_tokens": 10_000,  # $0.002000
            "output_tokens": 5_000,  # $0.002000
            "compute_ms": 2_000,  # $0.002000
            # + $0.001000 request_base_usd = $0.007000
        },
    )
    assert use_hybrid.status_code == 201
    assert use_hybrid.json()["computed_cost_usd"] == "0.007000"

    # 6. FinOps usage summary groups cleanly across all 5 providers/deployments
    finops = await api_client.get("/v1/usage/summary?org_id=org_multiai")
    assert finops.status_code == 200
    summary_body = finops.json()
    assert summary_body["totals"]["event_count"] == 5
    # $0.047300 + $0.004250 + $0.120700 + $0.000000 + $0.007000 = $0.179250
    assert summary_body["totals"]["total_cost_usd"] == "0.179250"
    assert summary_body["totals"]["reasoning_tokens"] == 25_000
    assert summary_body["totals"]["compute_ms"] == 7_070
    providers = {g["provider"] for g in summary_body["groups"]}
    assert providers == {
        "openai",
        "self-hosted-vllm",
        "deepseek-oss",
        "ollama-local",
        "modal-self-hosted",
    }

    # 7. All 5 reconciliation assertions remain strictly CLEAN
    recon = await api_client.post("/v1/reconciliation/run")
    assert recon.status_code == 200
    assert recon.json()["status"] == "CLEAN"
    assert recon.json()["usage_vs_ledger_diff_nanos"] == 0
    assert recon.json()["grant_backing_diff_nanos"] == 0


@pytest.mark.asyncio
async def test_pricing_conflict_and_validation_hardening(api_client: httpx.AsyncClient) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_val", "name": "Validation Lab"})

    # 1. Publishing a backdated/duplicate effective_from for an existing model returns 409
    r_conflict = await api_client.post(
        "/v1/pricing",
        json={
            "model": "gpt-4.1",
            "provider": "openai",
            "input_usd_per_mtok": "1.50",
            "output_usd_per_mtok": "6.00",
            "effective_from": "2024-06-01T00:00:00Z",  # before 2025-01-01 bootstrap epoch
        },
    )
    assert r_conflict.status_code == 409
    assert r_conflict.json()["error"] == "pricing_interval_conflict"

    # 2. Malformed or non-positive credit grants / holds return 400 (never 500)
    r_bad_grant = await api_client.post(
        "/v1/orgs/org_val/credits",
        json={"amount_usd": "0.00", "grant_type": "PREPAID"},
    )
    assert r_bad_grant.status_code == 400
    assert r_bad_grant.json()["error"] == "invalid_request"

    r_nan_grant = await api_client.post(
        "/v1/orgs/org_val/credits",
        json={"amount_usd": "not-a-decimal", "grant_type": "PREPAID"},
    )
    assert r_nan_grant.status_code == 400

    # Auto-estimated hold on a $0.00 free model without estimated_max_usd returns 400
    r_zero_hold = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_val",
            "model": "ollama/llama-3.2-3b",
            "estimated_input_tokens": 1_000,
            "max_output_tokens": 1_000,
            "idempotency_key": "hold_zero_ollama",
        },
    )
    assert r_zero_hold.status_code == 400
    assert r_zero_hold.json()["error"] == "invalid_request"


@pytest.mark.asyncio
async def test_production_env_rejects_default_stripe_webhook_secret(tmp_path) -> None:  # type: ignore[no-untyped-def]
    cfg = Settings(
        app_env="production",
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'prod_sec.db'}",
        stripe_webhook_secret="whsec_local_dev_secret",
        enable_demo_endpoints=False,
    )
    app = create_app(cfg)
    c: LedgerContainer = app.state.container
    await c.db.init_schema()
    await c.ledger.bootstrap_system_accounts()
    await c.pricing.bootstrap_default_catalog()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            raw = b'{"id":"evt_forged","type":"invoice.paid","data":{"object":{"amount_paid":5000,"metadata":{"org_id":"org_victim"}}}}'
            forged_sig = sign_stripe_payload(raw, "whsec_local_dev_secret")
            resp = await client.post(
                "/v1/webhooks/stripe",
                content=raw,
                headers={"Stripe-Signature": forged_sig},
            )
            assert resp.status_code == 401
            assert resp.json()["error"] == "invalid_webhook_signature"
    finally:
        await c.db.dispose()
