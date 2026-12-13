from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import httpx
import pytest

from token_ledger.api import LedgerContainer
from token_ledger.budget_service import compute_period_window
from token_ledger.errors import SpendCapExceededError, VelocityLimitExceededError
from token_ledger.money import usd_to_nanos
from token_ledger_sdk import TokenLedgerClient


@pytest.mark.asyncio
async def test_calendar_utc_daily_weekly_monthly_and_rolling_auto_reset_on_container(
    container: LedgerContainer,
) -> None:
    # 1. Verify deterministic UTC calendar boundaries (including ISO Monday & Dec->Jan rollover)
    w_week = compute_period_window(
        "WEEKLY",
        "CALENDAR_UTC",
        as_of=datetime(2026, 12, 13, 23, 59, 59, tzinfo=UTC),  # Sunday
    )
    assert w_week.window_start == datetime(2026, 12, 7, 0, 0, 0, tzinfo=UTC)
    assert w_week.window_end == datetime(2026, 12, 14, 0, 0, 0, tzinfo=UTC)

    w_dec = compute_period_window(
        "MONTHLY",
        "CALENDAR_UTC",
        as_of=datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC),
    )
    assert w_dec.window_start == datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC)
    assert w_dec.window_end == datetime(2027, 1, 1, 0, 0, 0, tzinfo=UTC)

    # 2. Direct container lifecycle (runs on both SQLite WAL and PostgreSQL 16 in CI)
    org_id = "org_pg_periodic_budgets"
    await container.ledger.create_organization(org_id=org_id, name="PG Periodic Budget Org")
    await container.credits.grant_credits(org_id=org_id, amount_nanos=usd_to_nanos("50.00"))

    await container.budgets.create_policy(
        org_id=org_id,
        policy_id="bp_daily_1usd",
        name="Daily $1.00 Guardrail",
        period_type="DAILY",
        window_mode="CALENDAR_UTC",
        max_spend_nanos=usd_to_nanos("1.00"),
    )
    await container.budgets.create_policy(
        org_id=org_id,
        policy_id="bp_monthly_2_50usd",
        name="Monthly $2.50 Envelope",
        period_type="MONTHLY",
        window_mode="CALENDAR_UTC",
        max_spend_nanos=usd_to_nanos("2.50"),
    )

    t_day1_late = datetime(2026, 12, 11, 23, 59, 58, tzinfo=UTC)
    h1 = await container.holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.50"),
        idempotency_key="pg_bp_h1",
        now=t_day1_late,
    )
    h2 = await container.holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.50"),
        idempotency_key="pg_bp_h2",
        now=t_day1_late,
    )

    # At 23:59:59Z on Day 1, $1.00 in active holds blocks a further $0.10 hold
    t_day1_end = datetime(2026, 12, 11, 23, 59, 59, tzinfo=UTC)
    with pytest.raises(SpendCapExceededError):
        await container.holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.10"),
            idempotency_key="pg_bp_h3_blocked",
            now=t_day1_end,
        )

    # Already-authorized holds settle cleanly even at 100% daily cap utilization
    await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="pg_bp_u1",
        request_id="req_bp_1",
        model="gpt-4.1",
        input_tokens=250_000,
        output_tokens=0,
        hold_id=h1.id,
        event_timestamp=t_day1_end,
    )  # $0.50 settled
    await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="pg_bp_u2",
        request_id="req_bp_2",
        model="gpt-4.1",
        input_tokens=250_000,
        output_tokens=0,
        hold_id=h2.id,
        event_timestamp=t_day1_end,
    )  # $0.50 settled ($1.00 total on Dec 11)

    # 2 seconds later (00:00:01Z on Dec 12), DAILY budget auto-resets to $0.00 with zero cron!
    t_day2_start = datetime(2026, 12, 12, 0, 0, 1, tzinfo=UTC)
    statuses_day2 = await container.budgets.list_policy_statuses(
        org_id=org_id,
        as_of=t_day2_start,
    )
    by_id = {str(s["policy_id"]): s for s in statuses_day2}
    assert by_id["bp_daily_1usd"]["effective_spend_nanos"] == 0
    assert by_id["bp_daily_1usd"]["remaining_spend_usd"] == "1.000000"
    assert by_id["bp_monthly_2_50usd"]["effective_spend_usd"] == "1.000000"

    h_day2 = await container.holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("1.00"),
        idempotency_key="pg_bp_h_day2",
        now=t_day2_start,
    )
    await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="pg_bp_u_day2",
        request_id="req_bp_day2",
        model="gpt-4.1",
        input_tokens=500_000,
        output_tokens=0,
        hold_id=h_day2.id,
        event_timestamp=t_day2_start,
    )  # $1.00 settled on Dec 12 ($2.00 cumulative in Dec)

    # On Dec 13, DAILY is $0.00/$1.00, but MONTHLY is $2.00/$2.50 -> $0.60 is blocked by MONTHLY
    t_day3 = datetime(2026, 12, 13, 0, 5, 0, tzinfo=UTC)
    with pytest.raises(SpendCapExceededError, match="MONTHLY"):
        await container.holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.60"),
            idempotency_key="pg_bp_h_day3_monthly_blocked",
            now=t_day3,
        )

    # Crossing into January 2027 resets BOTH daily and monthly envelopes automatically
    t_jan1 = datetime(2027, 1, 1, 0, 0, 5, tzinfo=UTC)
    h_jan = await container.holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.60"),
        idempotency_key="pg_bp_h_jan1",
        now=t_jan1,
    )
    await container.holds.release_hold(hold_id=h_jan.id, now=t_jan1)

    # 3. Trailing ROLLING HOURLY token velocity cap with hold release + exact 1h window decay
    await container.attribution.create_or_update_project(
        org_id=org_id,
        project_id="proj_rolling_vel",
        name="Rolling Velocity Workspace",
    )
    await container.budgets.create_policy(
        org_id=org_id,
        project_id="proj_rolling_vel",
        policy_id="bp_rolling_1k_tok",
        name="1K Tokens / Rolling Hour",
        period_type="HOURLY",
        window_mode="ROLLING",
        max_tokens=1_000,
    )
    t_1400 = datetime(2026, 12, 15, 14, 0, 0, tzinfo=UTC)
    h_vel = await container.holds.place_hold(
        org_id=org_id,
        project_id="proj_rolling_vel",
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.01"),
        estimated_tokens=700,
        idempotency_key="pg_vel_h1",
        now=t_1400,
    )
    with pytest.raises(VelocityLimitExceededError):
        await container.holds.place_hold(
            org_id=org_id,
            project_id="proj_rolling_vel",
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.01"),
            estimated_tokens=400,
            idempotency_key="pg_vel_h2_blocked",
            now=datetime(2026, 12, 15, 14, 20, 0, tzinfo=UTC),
        )
    # Releasing the hold immediately frees its 700 reserved tokens
    await container.holds.release_hold(hold_id=h_vel.id, now=t_1400)

    t_1430 = datetime(2026, 12, 15, 14, 30, 0, tzinfo=UTC)
    await container.metering.ingest_usage(
        org_id=org_id,
        project_id="proj_rolling_vel",
        idempotency_key="pg_vel_u1",
        request_id="req_vel_1",
        model="ollama/llama-3.2-3b",
        deployment="local-ollama",
        input_tokens=600,
        output_tokens=400,
        event_timestamp=t_1430,
    )
    # 59m59s later (15:29:59Z), 1,000 tokens are still inside trailing 1-hour window -> blocked
    with pytest.raises(VelocityLimitExceededError):
        await container.metering.ingest_usage(
            org_id=org_id,
            project_id="proj_rolling_vel",
            idempotency_key="pg_vel_u2_blocked",
            request_id="req_vel_2",
            model="ollama/llama-3.2-3b",
            deployment="local-ollama",
            input_tokens=50,
            output_tokens=50,
            event_timestamp=datetime(2026, 12, 15, 15, 29, 59, tzinfo=UTC),
        )
    # At exact 15:30:00Z (1h elapsed), the 14:30:00Z event ages out of (ts - 1h, ts] -> admitted!
    res_after_hour = await container.metering.ingest_usage(
        org_id=org_id,
        project_id="proj_rolling_vel",
        idempotency_key="pg_vel_u3_ok",
        request_id="req_vel_3",
        model="ollama/llama-3.2-3b",
        deployment="local-ollama",
        input_tokens=500,
        output_tokens=200,
        event_timestamp=datetime(2026, 12, 15, 15, 30, 0, tzinfo=UTC),
    )
    assert res_after_hour.event.computed_cost_nanos == 0

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.run.ledger_invariant_ok is True


@pytest.mark.asyncio
async def test_org_and_project_budget_policies_oss_velocity_caps_rbac_and_sdk(
    api_client: httpx.AsyncClient,
) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_finops", "name": "FinOps Corp"})
    await api_client.post("/v1/orgs", json={"org_id": "org_neighbor", "name": "Neighbor Corp"})
    await api_client.post("/v1/orgs/org_finops/credits", json={"amount_usd": "25.00"})

    sdk = TokenLedgerClient(base_url="http://testserver", http_client=api_client)
    await sdk.create_project(org_id="org_finops", project_id="proj_rag", name="RAG Assistant")
    await sdk.create_project(org_id="org_finops", project_id="proj_oss", name="Self-Hosted OSS")

    # Configure org-wide WEEKLY spend cap + project-scoped DAILY spend cap + OSS velocity cap via SDK
    org_weekly = await sdk.create_budget_policy(
        org_id="org_finops",
        policy_id="bp_org_weekly",
        name="Org Weekly $5.00 Cap",
        period_type="WEEKLY",
        window_mode="CALENDAR_UTC",
        max_spend_usd="5.00",
    )
    assert org_weekly["max_spend_usd"] == "5.000000"

    proj_daily = await sdk.create_budget_policy(
        org_id="org_finops",
        project_id="proj_rag",
        policy_id="bp_rag_daily",
        name="RAG Daily $0.05 Cap",
        period_type="DAILY",
        window_mode="CALENDAR_UTC",
        max_spend_usd="0.05",
    )
    assert proj_daily["project_id"] == "proj_rag"

    oss_vel = await sdk.create_budget_policy(
        org_id="org_finops",
        project_id="proj_oss",
        policy_id="bp_oss_vel",
        name="OSS GPU Cluster Fair-Use Velocity Cap",
        period_type="HOURLY",
        window_mode="ROLLING",
        max_tokens=500,
        max_requests=2,
    )
    assert oss_vel["max_tokens"] == 500
    assert oss_vel["max_requests"] == 2

    # Verify RBAC & tenant isolation on budget endpoints
    key_res = await sdk.create_api_key(
        name="FinOps Read-Only Auditor",
        org_id="org_finops",
        scopes=["org:read"],
    )
    ro_headers = {"Authorization": f"Bearer {key_res['api_key']}"}
    r_list_own = await api_client.get("/v1/orgs/org_finops/budgets", headers=ro_headers)
    assert r_list_own.status_code == 200
    assert len(r_list_own.json()["policies"]) == 3

    r_list_other = await api_client.get("/v1/orgs/org_neighbor/budgets", headers=ro_headers)
    assert r_list_other.status_code == 403
    assert r_list_other.json()["error"] == "tenant_isolation_violation"

    r_create_forbidden = await api_client.post(
        "/v1/orgs/org_finops/budgets",
        headers=ro_headers,
        json={"name": "Unauthorized Policy", "period_type": "DAILY", "max_spend_usd": "10.00"},
    )
    assert r_create_forbidden.status_code == 403
    assert r_create_forbidden.json()["error"] == "insufficient_scope"

    # Project-scoped DAILY cap blocks proj_rag above $0.05 (`402`), while org-level traffic succeeds
    r_rag_ok = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_finops",
            "project_id": "proj_rag",
            "model": "gpt-4.1",
            "estimated_max_usd": "0.04",
            "estimated_input_tokens": 1000,
            "max_output_tokens": 500,
            "idempotency_key": "rag_h1",
        },
    )
    assert r_rag_ok.status_code == 201
    assert r_rag_ok.json()["estimated_tokens"] == 1500

    r_rag_blocked = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_finops",
            "project_id": "proj_rag",
            "model": "gpt-4.1",
            "estimated_max_usd": "0.02",
            "idempotency_key": "rag_h2_over",
        },
    )
    assert r_rag_blocked.status_code == 402
    assert r_rag_blocked.json()["error"] == "spend_cap_exceeded"

    # Non-proj_rag hold still succeeds within org WEEKLY $5.00 cap
    r_org_ok = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_finops",
            "model": "gpt-4.1",
            "estimated_max_usd": "0.50",
            "idempotency_key": "org_h_ok",
        },
    )
    assert r_org_ok.status_code == 201

    # $0.00 local OSS telemetry still enforces token & request velocity caps with HTTP 429!
    t_oss = "2026-12-11T18:00:00Z"
    r_oss_1 = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_finops",
            "project_id": "proj_oss",
            "idempotency_key": "oss_u1",
            "request_id": "req_oss_1",
            "model": "ollama/llama-3.2-3b",
            "deployment": "local-ollama",
            "input_tokens": 200,
            "output_tokens": 100,
            "event_timestamp": t_oss,
        },
    )
    assert r_oss_1.status_code == 201

    # 300 + 250 = 550 > 500 max_tokens -> 429 velocity_limit_exceeded
    r_oss_tok_exceeded = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_finops",
            "project_id": "proj_oss",
            "idempotency_key": "oss_u2_tok_over",
            "request_id": "req_oss_2_over",
            "model": "ollama/llama-3.2-3b",
            "deployment": "local-ollama",
            "input_tokens": 150,
            "output_tokens": 100,
            "event_timestamp": t_oss,
        },
    )
    assert r_oss_tok_exceeded.status_code == 429
    assert r_oss_tok_exceeded.json()["error"] == "velocity_limit_exceeded"

    # 300 + 150 = 450 <= 500 tokens (2/2 requests used) -> 201
    r_oss_2 = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_finops",
            "project_id": "proj_oss",
            "idempotency_key": "oss_u2_ok",
            "request_id": "req_oss_2_ok",
            "model": "ollama/llama-3.2-3b",
            "deployment": "local-ollama",
            "input_tokens": 100,
            "output_tokens": 50,
            "event_timestamp": t_oss,
        },
    )
    assert r_oss_2.status_code == 201

    # 3rd request (even 10 tokens) hits max_requests=2 -> 429 velocity_limit_exceeded
    r_oss_req_exceeded = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_finops",
            "project_id": "proj_oss",
            "idempotency_key": "oss_u3_req_over",
            "request_id": "req_oss_3_over",
            "model": "ollama/llama-3.2-3b",
            "deployment": "local-ollama",
            "input_tokens": 5,
            "output_tokens": 5,
            "event_timestamp": t_oss,
        },
    )
    assert r_oss_req_exceeded.status_code == 429
    assert r_oss_req_exceeded.json()["error"] == "velocity_limit_exceeded"

    # Live utilization endpoint reflects 450/500 tokens (9000 bps) & 2/2 requests (10000 bps)
    listed = await sdk.list_budget_policies(
        org_id="org_finops",
        project_id="proj_oss",
        as_of=t_oss,
    )
    oss_status = next(p for p in listed["policies"] if p["policy_id"] == "bp_oss_vel")
    assert oss_status["effective_tokens"] == 450
    assert oss_status["token_utilization_bps"] == 9000
    assert oss_status["effective_requests"] == 2
    assert oss_status["request_utilization_bps"] == 10000

    # Disabling the policy via SDK immediately lifts enforcement; deleting removes it cleanly
    toggled = await sdk.toggle_budget_policy(
        org_id="org_finops",
        policy_id="bp_oss_vel",
        is_enabled=False,
    )
    assert toggled["is_enabled"] is False

    r_oss_after_disable = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_finops",
            "project_id": "proj_oss",
            "idempotency_key": "oss_u3_after_disable",
            "request_id": "req_oss_3_ok",
            "model": "ollama/llama-3.2-3b",
            "deployment": "local-ollama",
            "input_tokens": 100,
            "output_tokens": 100,
            "event_timestamp": t_oss,
        },
    )
    assert r_oss_after_disable.status_code == 201

    deleted = await sdk.delete_budget_policy(org_id="org_finops", policy_id="bp_oss_vel")
    assert deleted == {"deleted": True, "policy_id": "bp_oss_vel", "org_id": "org_finops"}


@pytest.mark.asyncio
async def test_concurrent_velocity_burst_admits_exact_quota_and_reconciles_clean(
    api_client: httpx.AsyncClient,
) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_burst_vel", "name": "Burst Velocity"})
    await api_client.post("/v1/orgs/org_burst_vel/credits", json={"amount_usd": "100.00"})
    await api_client.post(
        "/v1/orgs/org_burst_vel/budgets",
        json={
            "policy_id": "bp_burst_5req",
            "name": "5 Requests / Day Hard Velocity Cap",
            "period_type": "DAILY",
            "window_mode": "CALENDAR_UTC",
            "max_requests": 5,
        },
    )

    async def _attempt_hold(idx: int) -> httpx.Response:
        return await api_client.post(
            "/v1/holds",
            json={
                "org_id": "org_burst_vel",
                "model": "gpt-4.1",
                "estimated_max_usd": "0.10",
                "estimated_input_tokens": 500,
                "max_output_tokens": 500,
                "idempotency_key": f"burst_vel_hold_{idx}",
            },
        )

    responses = await asyncio.gather(*[_attempt_hold(i) for i in range(25)])
    admitted = [r for r in responses if r.status_code == 201]
    rejected = [r for r in responses if r.status_code == 429]
    assert len(admitted) == 5
    assert len(rejected) == 20
    assert all(r.json()["error"] == "velocity_limit_exceeded" for r in rejected)

    # Settle all 5 admitted holds and confirm 5-assertion financial reconciliation is CLEAN
    for idx, r in enumerate(admitted):
        hid = r.json()["hold_id"]
        r_settle = await api_client.post(
            "/v1/usage/events",
            json={
                "org_id": "org_burst_vel",
                "idempotency_key": f"burst_vel_settle_{idx}",
                "request_id": f"req_burst_{idx}",
                "model": "gpt-4.1",
                "input_tokens": 10_000,
                "output_tokens": 2_000,
                "hold_id": hid,
            },
        )
        assert r_settle.status_code == 201

    r_recon = await api_client.post("/v1/reconciliation/run", json={})
    assert r_recon.status_code == 200
    assert r_recon.json()["status"] == "CLEAN"
