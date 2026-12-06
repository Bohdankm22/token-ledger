from __future__ import annotations

import httpx
import pytest


@pytest.mark.asyncio
async def test_http_api_full_lifecycle_and_demo_chaos_scenarios(
    api_client: httpx.AsyncClient,
) -> None:
    health = await api_client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    # 1. Create org & grant credits via HTTP
    r_org = await api_client.post(
        "/v1/orgs",
        json={"org_id": "org_http_1", "name": "HTTP Test Labs", "spend_limit_usd": "100.00"},
    )
    assert r_org.status_code == 201
    assert r_org.json()["org_id"] == "org_http_1"

    r_grant = await api_client.post(
        "/v1/orgs/org_http_1/credits",
        json={"amount_usd": "10.00", "grant_type": "PREPAID", "idempotency_key": "http_g1"},
    )
    assert r_grant.status_code == 201

    # 2. Place hold -> ingest usage -> verify 409 on payload mismatch
    r_hold = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_http_1",
            "model": "claude-sonnet-4-5",
            "estimated_max_usd": "1.00",
            "idempotency_key": "http_h1",
        },
    )
    assert r_hold.status_code == 201
    hold_id = r_hold.json()["hold_id"]

    usage_payload = {
        "org_id": "org_http_1",
        "idempotency_key": "http_u1",
        "request_id": "req_http_1",
        "model": "claude-sonnet-4-5",
        "input_tokens": 10_000,
        "output_tokens": 2_000,
        "hold_id": hold_id,
    }
    r_use = await api_client.post("/v1/usage/events", json=usage_payload)
    assert r_use.status_code == 201
    assert r_use.json()["idempotent_replay"] is False
    assert r_use.json()["computed_cost_usd"] == "0.060000"

    # Idempotent replay succeeds identically
    r_replay = await api_client.post("/v1/usage/events", json=usage_payload)
    assert r_replay.status_code == 201
    assert r_replay.json()["idempotent_replay"] is True

    # Mutated payload with same idempotency key returns 409 Conflict
    mutated = {**usage_payload, "output_tokens": 9_999}
    r_conflict = await api_client.post("/v1/usage/events", json=mutated)
    assert r_conflict.status_code == 409
    assert r_conflict.json()["error"] == "idempotency_conflict"

    # 3. Run all 3 live console chaos scenarios via /v1/demo/simulate
    sim_holds = await api_client.post(
        "/v1/demo/simulate",
        json={"org_id": "org_acme_demo", "concurrency": 30, "scenario": "concurrency_holds"},
    )
    assert sim_holds.status_code == 200
    assert sim_holds.json()["reconciliation_status"] == "CLEAN"
    assert sim_holds.json()["settled"] > 0

    sim_dupes = await api_client.post(
        "/v1/demo/simulate",
        json={"org_id": "org_acme_demo", "scenario": "duplicate_webhooks"},
    )
    assert sim_dupes.status_code == 200
    assert sim_dupes.json()["applied_once"] == 1
    assert sim_dupes.json()["idempotent_replays_blocked"] == 14

    sim_cb = await api_client.post(
        "/v1/demo/simulate",
        json={"org_id": "org_chargeback_demo", "scenario": "chargeback_lifecycle"},
    )
    assert sim_cb.status_code == 200
    assert sim_cb.json()["reconciliation_status"] == "CLEAN"
    assert sim_cb.json()["org_summary"]["is_frozen"] is True

    # 4. Inspect overview, org summary, journal entries, holds, and pricing catalog
    overview = await api_client.get("/v1/ledger/overview")
    assert overview.status_code == 200
    assert overview.json()["invariants"]["balanced"] is True
    assert overview.json()["invariants"]["imbalance_nanos"] == 0

    entries = await api_client.get("/v1/ledger/entries?limit=20")
    assert entries.status_code == 200
    assert len(entries.json()["entries"]) > 0

    orgs = await api_client.get("/v1/orgs")
    assert orgs.status_code == 200
    assert len(orgs.json()["orgs"]) >= 3

    summary = await api_client.get("/v1/orgs/org_acme_demo/summary")
    assert summary.status_code == 200
    assert len(summary.json()["grants"]) >= 2

    pricing = await api_client.get("/v1/pricing")
    assert pricing.status_code == 200
    assert len(pricing.json()["pricing_versions"]) >= 3

    recon = await api_client.post("/v1/reconciliation/run")
    assert recon.status_code == 200
    assert recon.json()["status"] == "CLEAN"
