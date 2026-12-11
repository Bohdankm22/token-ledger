from __future__ import annotations

import asyncio

import httpx
import pytest

from token_ledger.api import LedgerContainer
from token_ledger.errors import ProjectOwnershipError, SpendCapExceededError
from token_ledger.money import usd_to_nanos
from token_ledger_sdk import TokenLedgerClient


@pytest.mark.asyncio
async def test_project_spend_caps_inflight_freeze_settlement_and_cross_org_guard(
    api_client: httpx.AsyncClient,
    container: LedgerContainer,
) -> None:
    # 0. Direct container check so PostgreSQL 16 CI exercises projects FOR UPDATE & constraints
    await container.ledger.create_organization(org_id="org_pg_proj", name="PG Project Org")
    await container.ledger.create_organization(org_id="org_pg_other", name="PG Other Org")
    await container.credits.grant_credits(org_id="org_pg_proj", amount_nanos=usd_to_nanos("10.00"))
    await container.attribution.create_or_update_project(
        org_id="org_pg_proj",
        project_id="proj_pg_1",
        name="PG Workspace",
        spend_limit_nanos=usd_to_nanos("0.05"),
    )
    with pytest.raises(ProjectOwnershipError):
        await container.holds.place_hold(
            org_id="org_pg_other",
            project_id="proj_pg_1",
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.01"),
            idempotency_key="pg_cross_proj_hold",
        )
    with pytest.raises(SpendCapExceededError):
        await container.holds.place_hold(
            org_id="org_pg_proj",
            project_id="proj_pg_1",
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.06"),
            idempotency_key="pg_over_cap_hold",
        )

    # 1. Full HTTP lifecycle: org has $50.00 wallet, proj_coding has $0.10 hard cap
    await api_client.post("/v1/orgs", json={"org_id": "org_hier", "name": "Enterprise AI"})
    await api_client.post("/v1/orgs", json={"org_id": "org_other", "name": "Other Tenant"})
    await api_client.post("/v1/orgs/org_hier/credits", json={"amount_usd": "50.00"})
    await api_client.post("/v1/orgs/org_other/credits", json={"amount_usd": "10.00"})

    r_proj = await api_client.post(
        "/v1/orgs/org_hier/projects",
        json={
            "project_id": "proj_coding",
            "name": "Autonomous Coding Agent",
            "spend_limit_usd": "0.10",
            "default_agent_run_limit_usd": "0.08",
            "metadata": {"cost_center": "eng-platform", "env": "prod"},
        },
    )
    assert r_proj.status_code == 201
    assert r_proj.json()["spend_limit_usd"] == "0.100000"
    assert r_proj.json()["metadata"] == {"cost_center": "eng-platform", "env": "prod"}

    await api_client.post(
        "/v1/orgs/org_hier/projects",
        json={"project_id": "proj_support", "name": "Support Bot", "spend_limit_usd": "5.00"},
    )

    # Cross-org project spoofing rejected with 403 project_org_mismatch
    r_spoof = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_other",
            "project_id": "proj_coding",
            "model": "gpt-4.1",
            "estimated_max_usd": "0.02",
            "idempotency_key": "spoof_h1",
        },
    )
    assert r_spoof.status_code == 403
    assert r_spoof.json()["error"] == "project_org_mismatch"

    # Place $0.05 hold on proj_coding with end_user_id, agent_run_id, and metadata
    r_h1 = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_hier",
            "project_id": "proj_coding",
            "end_user_id": "usr_alice",
            "agent_run_id": "run_plan_01",
            "metadata": {"step": "architect", "turn": 1},
            "model": "gpt-4.1",
            "estimated_max_usd": "0.05",
            "idempotency_key": "hier_h1",
        },
    )
    assert r_h1.status_code == 201
    hold_id = r_h1.json()["hold_id"]
    assert r_h1.json()["agent_run_limit_nanos"] == usd_to_nanos("0.08")

    # Second $0.06 hold on proj_coding trips project's $0.10 cap ($0.05 + $0.06 > $0.10)
    r_over = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_hier",
            "project_id": "proj_coding",
            "model": "gpt-4.1",
            "estimated_max_usd": "0.06",
            "idempotency_key": "hier_h_over",
        },
    )
    assert r_over.status_code == 402
    assert r_over.json()["error"] == "spend_cap_exceeded"

    # Freeze proj_coding mid-stream: new holds on proj_coding fail with 403 project_frozen,
    # sibling proj_support still works, AND in-flight hold_id on proj_coding settles cleanly!
    r_frz = await api_client.post(
        "/v1/orgs/org_hier/projects/proj_coding/freeze",
        json={"is_frozen": True},
    )
    assert r_frz.status_code == 200
    assert r_frz.json()["is_frozen"] is True

    r_blocked_new = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_hier",
            "project_id": "proj_coding",
            "model": "gpt-4.1",
            "estimated_max_usd": "0.01",
            "idempotency_key": "hier_h_frozen",
        },
    )
    assert r_blocked_new.status_code == 403
    assert r_blocked_new.json()["error"] == "project_frozen"

    r_sibling_ok = await api_client.post(
        "/v1/holds",
        json={
            "org_id": "org_hier",
            "project_id": "proj_support",
            "model": "gpt-4.1",
            "estimated_max_usd": "0.10",
            "idempotency_key": "hier_h_support",
        },
    )
    assert r_sibling_ok.status_code == 201
    await api_client.post(
        f"/v1/holds/{r_sibling_ok.json()['hold_id']}/release",
        json={"reason": "done"},
    )

    # Settle in-flight hold WITHOUT repeating project_id/end_user_id/agent_run_id/metadata -> inherited!
    r_settle = await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_hier",
            "idempotency_key": "hier_u1",
            "request_id": "req_hier_1",
            "model": "gpt-4.1",
            "input_tokens": 10_000,  # $0.020000
            "output_tokens": 1_000,  # $0.008000 -> $0.028000
            "hold_id": hold_id,
        },
    )
    assert r_settle.status_code == 201
    settled_body = r_settle.json()
    assert settled_body["project_id"] == "proj_coding"
    assert settled_body["end_user_id"] == "usr_alice"
    assert settled_body["agent_run_id"] == "run_plan_01"
    assert settled_body["metadata"] == {"step": "architect", "turn": 1}
    assert settled_body["computed_cost_usd"] == "0.028000"

    proj_detail = (await api_client.get("/v1/orgs/org_hier/projects/proj_coding")).json()
    assert proj_detail["cumulative_spend_usd"] == "0.028000"
    assert proj_detail["active_holds_usd"] == "0.000000"
    assert proj_detail["remaining_budget_usd"] == "0.072000"


@pytest.mark.asyncio
async def test_runaway_agent_run_loop_circuit_breaker_under_concurrency_and_finops_groupby(
    api_client: httpx.AsyncClient,
) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_agents", "name": "Agent Fleet Corp"})
    await api_client.post("/v1/orgs/org_agents/credits", json={"amount_usd": "20.00"})

    ledger = TokenLedgerClient(http_client=api_client)
    await ledger.create_project(
        org_id="org_agents",
        project_id="proj_fleet",
        name="Autonomous Fleet",
        spend_limit_usd="10.00",
        default_agent_run_limit_usd="0.15",  # Max $0.15 per agent_run_id
    )
    await ledger.create_project(
        org_id="org_agents",
        project_id="proj_chat",
        name="Interactive Chat",
        spend_limit_usd="5.00",
    )

    # 1. Runaway agent loop spawns 20 concurrent $0.03 steps under agent_run_id="run_loop_99".
    #    Project default_agent_run_limit_usd ($0.15) MUST stop it at <= 5 steps, protecting the $20 wallet!
    async def _agent_step(step_idx: int) -> str:
        try:
            async with ledger.meter_inference(
                org_id="org_agents",
                project_id="proj_fleet",
                end_user_id="usr_enterprise_1",
                agent_run_id="run_loop_99",
                metadata={"step": step_idx},
                model="oss/llama-3.3-70b-vllm-h100",
                estimated_compute_ms=30_000,  # reserves $0.030000 per step
            ) as sess:
                sess.record_usage(input_tokens=1_000, output_tokens=500, compute_ms=20_000)
            return "settled"
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 402:
                return "tripped_circuit_breaker"
            raise

    outcomes = await asyncio.gather(*[_agent_step(i) for i in range(20)])
    settled_steps = outcomes.count("settled")
    tripped_steps = outcomes.count("tripped_circuit_breaker")
    assert (
        1 <= settled_steps <= 7
    )  # At $0.02 actual / $0.03 hold, total run spend strictly <= $0.15
    assert tripped_steps == 20 - settled_steps
    assert tripped_steps >= 13

    # 2. Explicit per-run cap on step 1 ($0.05) is automatically inherited & enforced on step 2
    async with ledger.meter_inference(
        org_id="org_agents",
        project_id="proj_chat",
        end_user_id="usr_bob",
        agent_run_id="run_bob_tight",
        agent_run_limit_usd="0.05",
        model="oss/llama-3.3-70b-vllm-h100",
        estimated_compute_ms=30_000,  # $0.03 hold
    ) as step1:
        step1.record_usage(compute_ms=30_000)  # settles $0.030000

    # Step 2 omits agent_run_limit_usd -> inherits $0.05 cap from step 1 ($0.03 + $0.03 > $0.05 -> 402!)
    with pytest.raises(httpx.HTTPStatusError) as exc_step2:
        async with ledger.meter_inference(
            org_id="org_agents",
            project_id="proj_chat",
            end_user_id="usr_bob",
            agent_run_id="run_bob_tight",
            model="oss/llama-3.3-70b-vllm-h100",
            estimated_compute_ms=30_000,
        ):
            pass
    assert exc_step2.value.response.status_code == 402
    assert exc_step2.value.response.json()["error"] == "spend_cap_exceeded"

    # 3. Verify FinOps grouped attribution summaries across model, project, end_user, and agent_run
    by_model = await ledger.get_usage_summary(org_id="org_agents", group_by="model")
    by_proj = await ledger.get_usage_summary(org_id="org_agents", group_by="project")
    by_user = await ledger.get_usage_summary(org_id="org_agents", group_by="end_user")
    by_run = await ledger.get_usage_summary(org_id="org_agents", group_by="agent_run")

    expected_total_nanos = settled_steps * usd_to_nanos("0.02") + usd_to_nanos("0.03")
    for summary in (by_model, by_proj, by_user, by_run):
        assert summary["totals"]["total_cost_nanos"] == expected_total_nanos
        assert summary["totals"]["event_count"] == settled_steps + 1

    assert {g["project_id"] for g in by_proj["groups"]} == {"proj_fleet", "proj_chat"}
    assert {g["end_user_id"] for g in by_user["groups"]} == {"usr_enterprise_1", "usr_bob"}
    assert {g["agent_run_id"] for g in by_run["groups"]} == {"run_loop_99", "run_bob_tight"}

    run_99_cost = next(
        g["total_cost_nanos"] for g in by_run["groups"] if g["agent_run_id"] == "run_loop_99"
    )
    assert run_99_cost <= usd_to_nanos("0.15")

    # 4. All 5 double-entry & grant-backing reconciliation assertions remain strictly CLEAN
    recon = (await api_client.post("/v1/reconciliation/run")).json()
    assert recon["status"] == "CLEAN"
    assert recon["usage_vs_ledger_diff_nanos"] == 0
    assert recon["grant_backing_diff_nanos"] == 0
