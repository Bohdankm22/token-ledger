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
    assert recon.json()["grant_backing_diff_nanos"] == 0

    usage_list = await api_client.get("/v1/usage/events?limit=10")
    assert usage_list.status_code == 200
    assert len(usage_list.json()["events"]) > 0

    recon_runs = await api_client.get("/v1/reconciliation/runs?limit=5")
    assert recon_runs.status_code == 200
    assert len(recon_runs.json()["runs"]) >= 1

    sweep_grants = await api_client.post("/v1/credits/sweep-expired")
    assert sweep_grants.status_code == 200
    assert "expired_count" in sweep_grants.json()


@pytest.mark.asyncio
async def test_api_key_auth_and_demo_endpoints_gate(tmp_path) -> None:  # type: ignore[no-untyped-def]
    from token_ledger.api import LedgerContainer, create_app
    from token_ledger.config import Settings

    cfg = Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'sec.db'}",
        stripe_webhook_secret="whsec_sec_test",
        enable_demo_endpoints=False,
        api_key="super_secret_ledger_key",
    )
    app = create_app(cfg)
    c: LedgerContainer = app.state.container
    await c.db.init_schema()
    await c.ledger.bootstrap_system_accounts()
    await c.pricing.bootstrap_default_catalog()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # Health check remains accessible without API key
            assert (await client.get("/health")).status_code == 200
            # Protected routes require X-API-Key or Bearer token
            assert (await client.get("/v1/orgs")).status_code == 401
            assert (
                await client.get("/v1/orgs", headers={"X-API-Key": "super_secret_ledger_key"})
            ).status_code == 200
            # Demo endpoints return 403 when enable_demo_endpoints=False
            r_demo = await client.post(
                "/v1/demo/simulate",
                headers={"Authorization": "Bearer super_secret_ledger_key"},
                json={"org_id": "org_blocked", "scenario": "concurrency_holds"},
            )
            assert r_demo.status_code == 403
            assert r_demo.json()["error"] == "demo_endpoints_disabled"
    finally:
        await c.db.dispose()
