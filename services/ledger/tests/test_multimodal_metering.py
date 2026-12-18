from __future__ import annotations

import httpx
import pytest

from token_ledger.api import LedgerContainer
from token_ledger.errors import IdempotencyConflictError, VelocityLimitExceededError
from token_ledger.money import (
    megapixels_to_kilopixels,
    usd_per_megapixel_to_nanos_per_kilopixel,
    usd_per_minute_to_nanos_per_ms,
    usd_to_nanos,
)
from token_ledger_sdk import TokenLedgerClient, extract_usage


def test_multimodal_unit_conversions_and_zero_float_enforcement() -> None:
    # Whisper $0.006/min = 100 nanos/ms; Realtime out $0.24/min = 4,000 nanos/ms
    assert usd_per_minute_to_nanos_per_ms("0.006") == 100
    assert usd_per_minute_to_nanos_per_ms("0.24") == 4_000
    # Flux 1.1 Pro $0.05/MP = 50,000 nanos/kilopixel
    assert usd_per_megapixel_to_nanos_per_kilopixel("0.05") == 50_000
    # 1920x1080 = 2.0736 MP -> 2,074 kpx; 1024x1024 = 1.048576 MP -> 1,049 kpx
    assert megapixels_to_kilopixels("2.0736") == 2_074
    assert megapixels_to_kilopixels("1.048576") == 1_049

    for bad_fn in (
        usd_per_minute_to_nanos_per_ms,
        usd_per_megapixel_to_nanos_per_kilopixel,
        megapixels_to_kilopixels,
    ):
        with pytest.raises(TypeError):
            bad_fn(0.05)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_multimodal_whisper_realtime_flux_gpt_image_veo_and_embeddings_on_container(
    container: LedgerContainer,
) -> None:
    org_id = "org_pg_multimodal"
    await container.ledger.create_organization(org_id=org_id, name="Multimodal Studio Org")
    await container.credits.grant_credits(org_id=org_id, amount_nanos=usd_to_nanos("25.00"))

    # 1. Whisper audio transcription: 90s (90,000 ms) @ $0.006/min (100 nanos/ms) = 9,000,000 nanos ($0.009)
    res_whisper = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="mm_whisper_1",
        request_id="req_whisper_1",
        model="whisper-1",
        audio_input_ms=90_000,
    )
    assert res_whisper.event.computed_cost_nanos == 9_000_000
    assert res_whisper.breakdown is not None
    assert res_whisper.breakdown.audio_input_nanos == 9_000_000

    # 2. GPT-4o Realtime hybrid text + bidirectional voice stream:
    #    text in: 2,000 * 5,000 = 10,000,000
    #    cache read: 1,000 * 2,500 = 2,500,000
    #    text out: 500 * 20,000 = 10,000,000
    #    audio in: 30,000 ms * 1,000 ($0.06/min) = 30,000,000
    #    audio out: 45,000 ms * 4,000 ($0.24/min) = 180,000,000
    #    total = 232,500,000 nanos ($0.232500)
    res_rt = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="mm_realtime_1",
        request_id="req_rt_1",
        model="gpt-4o-realtime-preview",
        input_tokens=2_000,
        cache_read_input_tokens=1_000,
        output_tokens=500,
        audio_input_ms=30_000,
        audio_output_ms=45_000,
    )
    assert res_rt.event.computed_cost_nanos == 232_500_000

    # 3. GPT-Image-1 with pre-flight hold for 4 images ($0.16) -> actual 2 images + 200 prompt tokens
    _, est_img = await container.pricing.estimate_cost(
        "gpt-image-1",
        image_count=4,
        input_tokens=200,
    )
    assert est_img.total_nanos == 161_000_000  # 4 * $0.04 + 200 * 5,000 nanos

    hold_img = await container.holds.place_hold(
        org_id=org_id,
        model="gpt-image-1",
        estimated_max_nanos=est_img.total_nanos,
        idempotency_key="mm_hold_img_1",
    )
    res_img = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="mm_img_1",
        request_id="req_img_1",
        model="gpt-image-1",
        input_tokens=200,
        image_count=2,
        hold_id=hold_img.id,
    )
    assert res_img.event.computed_cost_nanos == 81_000_000  # 2 * $0.04 + $0.001

    # Reusing idempotency_key with different image_count must raise 409 IdempotencyConflictError
    with pytest.raises(IdempotencyConflictError):
        await container.metering.ingest_usage(
            org_id=org_id,
            idempotency_key="mm_img_1",
            request_id="req_img_1",
            model="gpt-image-1",
            input_tokens=200,
            image_count=3,
            hold_id=hold_img.id,
        )

    # 4. Flux 1.1 Pro megapixel billing ("2.0736" MP -> 2,074 kpx * 50,000 = 103,700,000 nanos)
    res_flux = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="mm_flux_1",
        request_id="req_flux_1",
        model="black-forest-labs/flux-1.1-pro",
        image_megapixels="2.0736",
    )
    assert res_flux.event.image_kilopixels == 2_074
    assert res_flux.event.computed_cost_nanos == 103_700_000

    # 5. Veo-2 video generation: 6,000 ms (6s) @ $0.50/sec (500,000 nanos/ms) = $3.00 (3,000,000,000 nanos)
    res_veo = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="mm_veo_1",
        request_id="req_veo_1",
        model="veo-2",
        video_ms=6_000,
    )
    assert res_veo.event.computed_cost_nanos == 3_000_000_000

    # 6. Embeddings (`text-embedding-3-large` & `BAAI/bge-m3`) + token velocity cap enforcement!
    await container.attribution.create_or_update_project(
        org_id=org_id,
        project_id="proj_embeddings",
        name="Vector Indexing Pipeline",
    )
    await container.budgets.create_policy(
        org_id=org_id,
        project_id="proj_embeddings",
        name="150K Embedding Tokens / Hour",
        period_type="HOURLY",
        window_mode="ROLLING",
        max_tokens=150_000,
    )
    res_emb = await container.metering.ingest_usage(
        org_id=org_id,
        project_id="proj_embeddings",
        idempotency_key="mm_emb_1",
        request_id="req_emb_1",
        model="text-embedding-3-large",
        embedding_tokens=100_000,
    )
    assert res_emb.event.computed_cost_nanos == 13_000_000  # $0.013

    with pytest.raises(VelocityLimitExceededError):
        await container.metering.ingest_usage(
            org_id=org_id,
            project_id="proj_embeddings",
            idempotency_key="mm_emb_2_over",
            request_id="req_emb_2",
            model="BAAI/bge-m3",
            embedding_tokens=60_000,  # 100k + 60k > 150k token velocity cap!
        )

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"


@pytest.mark.asyncio
async def test_multimodal_http_api_publish_estimate_sdk_session_and_finops_summary(
    api_client: httpx.AsyncClient,
) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_mm_sdk", "name": "Multimodal SaaS"})
    await api_client.post("/v1/orgs/org_mm_sdk/credits", json={"amount_usd": "10.00"})

    # Publish custom OSS Stable Diffusion 3.5 megapixel model via HTTP API
    r_pub = await api_client.post(
        "/v1/pricing",
        json={
            "model": "stabilityai/sd-3.5-large",
            "provider": "stability-oss",
            "billing_mode": "MULTIMODAL",
            "image_usd_per_megapixel": "0.035",
            "effective_from": "2025-01-01T00:00:00Z",
        },
    )
    assert r_pub.status_code == 201
    assert r_pub.json()["billing_mode"] == "MULTIMODAL"

    sdk = TokenLedgerClient(base_url="http://testserver", http_client=api_client)
    est = await sdk.estimate_cost(model="stabilityai/sd-3.5-large", image_megapixels="2.0")
    assert est["estimated_cost_nanos"] == 70_000_000  # 2.0 MP * $0.035 = $0.070000
    assert est["breakdown"]["image_nanos"] == 70_000_000

    # Auto-estimated pre-flight megapixel hold + exact settlement via `sdk.meter_inference(...)`
    async with sdk.meter_inference(
        org_id="org_mm_sdk",
        model="stabilityai/sd-3.5-large",
        deployment="runpod-sd35",
        estimated_image_megapixels="2.0",
    ) as session:
        assert session.hold_id is not None
        session.record_usage(image_count=1, image_megapixels="1.0")
    assert session.settlement is not None
    assert session.settlement["computed_cost_nanos"] == 35_000_000
    assert session.settlement["image_kilopixels"] == 1_000

    # Verify SDK `extract_usage` auto-normalizes OpenAI Embeddings & OpenAI Images responses
    norm_emb = extract_usage(
        {
            "object": "list",
            "data": [{"object": "embedding", "index": 0, "embedding": [0.1, 0.2]}],
            "usage": {"prompt_tokens": 4096, "total_tokens": 4096},
        }
    )
    assert norm_emb.embedding_tokens == 4096
    assert norm_emb.input_tokens == 0

    norm_img = extract_usage(
        {
            "created": 1735000000,
            "data": [{"b64_json": "AAA="}, {"b64_json": "BBB="}],
            "usage": {"input_tokens": 120},
        }
    )
    assert norm_img.image_count == 2
    assert norm_img.input_tokens == 120

    # FinOps summary exposes aggregated multimodal totals cleanly
    summary = await sdk.get_usage_summary(org_id="org_mm_sdk")
    assert summary["totals"]["image_count"] == 1
    assert summary["totals"]["image_kilopixels"] == 1_000

    r_recon = await api_client.post("/v1/reconciliation/run", json={})
    assert r_recon.json()["status"] == "CLEAN"
