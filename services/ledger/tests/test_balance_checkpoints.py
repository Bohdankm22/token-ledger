"""Day 12 tests: immutable account balance checkpoints & O(delta) point-in-time replay."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from token_ledger.api import LedgerContainer
from token_ledger.errors import CheckpointConflictError
from token_ledger.ledger_service import SYS_USAGE_REVENUE, org_prepaid_account
from token_ledger.money import usd_to_nanos
from token_ledger_sdk import TokenLedgerClient


async def test_balance_checkpoints_o_delta_pit_replay_late_arriving_events_and_sharded_system_accounts(
    container: LedgerContainer,
) -> None:
    org_id = "org_ckpt_alpha"
    prepaid_acc = org_prepaid_account(org_id)
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)

    await container.ledger.create_organization(org_id=org_id, name="Checkpoint Alpha")
    await container.credits.grant_credits(
        org_id=org_id,
        amount_nanos=usd_to_nanos("100.00"),
        grant_type="PREPAID",
        idempotency_key="grant_ckpt_alpha_1",
        effective_at=t0,
    )

    # gpt-4.1 default rate: $2.00/Mtok input (2,000 nanos/tok), $8.00/Mtok output (8,000 nanos/tok)
    # 500 input + 125 output = 1,000,000 + 1,000,000 = 2,000,000 nanos ($0.002) per event.
    per_event_nanos = 2_000_000
    initial_nanos = usd_to_nanos("100.00")

    for i in range(1, 21):
        await container.metering.ingest_usage(
            org_id=org_id,
            idempotency_key=f"ckpt_ev_{i}",
            request_id=f"req_ckpt_{i}",
            model="gpt-4.1",
            provider="openai",
            input_tokens=500,
            output_tokens=125,
            event_timestamp=t0 + timedelta(minutes=i),
        )

    # Before any checkpoint exists, querying t0+15m scans from genesis (1 grant + 15 usage = 16 lines)
    pre_ckpt_plan = await container.ledger.get_point_in_time_balance_with_plan(
        prepaid_acc, t0 + timedelta(minutes=15)
    )
    assert pre_ckpt_plan.checkpoints_used == 0
    assert pre_ckpt_plan.checkpoint_lines_skipped == 0
    assert pre_ckpt_plan.delta_lines_scanned == 16
    assert pre_ckpt_plan.balance_nanos == initial_nanos - 15 * per_event_nanos

    # 1. Snap Closed-Window Checkpoint Batch 1 at cutoff_1 = t0 + 20m across all accounts
    cutoff_1 = t0 + timedelta(minutes=20)
    batch_1 = await container.ledger.create_checkpoints(cutoff_at=cutoff_1)
    assert len(batch_1) > 64
    assert all(c.is_pure_id_prefix is True for c in batch_1)

    ckpt_prepaid_1 = next(c for c in batch_1 if c.account_id == prepaid_acc)
    assert ckpt_prepaid_1.line_count == 21
    assert ckpt_prepaid_1.balance_nanos == initial_nanos - 20 * per_event_nanos

    # 2. Ingest 10 additional events (t0+21m .. t0+30m)
    for i in range(21, 31):
        await container.metering.ingest_usage(
            org_id=org_id,
            idempotency_key=f"ckpt_ev_{i}",
            request_id=f"req_ckpt_{i}",
            model="gpt-4.1",
            provider="openai",
            input_tokens=500,
            output_tokens=125,
            event_timestamp=t0 + timedelta(minutes=i),
        )

    # Query t0+25m -> O(delta) skips 21 checkpointed lines and scans ONLY the 5 delta lines (21..25)!
    plan_25 = await container.ledger.get_point_in_time_balance_with_plan(
        prepaid_acc, t0 + timedelta(minutes=25)
    )
    assert plan_25.checkpoints_used == 1
    assert plan_25.used_pure_id_range is True
    assert plan_25.checkpoint_lines_skipped == 21
    assert plan_25.delta_lines_scanned == 5
    assert plan_25.balance_nanos == initial_nanos - 25 * per_event_nanos

    # Logical 64-shard `sys:usage_revenue` also aggregates in O(delta) across all 65 rows!
    rev_plan_25 = await container.ledger.get_point_in_time_balance_with_plan(
        SYS_USAGE_REVENUE, t0 + timedelta(minutes=25)
    )
    assert rev_plan_25.accounts_evaluated == 65
    assert rev_plan_25.checkpoints_used == 65
    assert rev_plan_25.used_pure_id_range is True
    assert rev_plan_25.checkpoint_lines_skipped == 20
    assert rev_plan_25.delta_lines_scanned == 5
    assert rev_plan_25.balance_nanos == 25 * per_event_nanos

    # Querying BEFORE cutoff_1 (t0+10m) cleanly bypasses cutoff_1 and reconstructs exact t0+10m balance
    plan_10 = await container.ledger.get_point_in_time_balance_with_plan(
        prepaid_acc, t0 + timedelta(minutes=10)
    )
    assert plan_10.checkpoints_used == 0
    assert plan_10.delta_lines_scanned == 11
    assert plan_10.balance_nanos == initial_nanos - 10 * per_event_nanos

    # 3. Snap Checkpoint Batch 2 at cutoff_2 = t0 + 30m (advances O(delta) from Batch 1)
    cutoff_2 = t0 + timedelta(minutes=30)
    batch_2 = await container.ledger.create_checkpoints(cutoff_at=cutoff_2)
    ckpt_prepaid_2 = next(c for c in batch_2 if c.account_id == prepaid_acc)
    assert ckpt_prepaid_2.id > ckpt_prepaid_1.id
    assert ckpt_prepaid_2.line_count == 31
    assert ckpt_prepaid_2.is_pure_id_prefix is True
    assert ckpt_prepaid_2.balance_nanos == initial_nanos - 30 * per_event_nanos

    # Repeating identical cutoff with zero new ledger lines is idempotent (no duplicate rows)
    batch_2_repeat = await container.ledger.create_checkpoints(cutoff_at=cutoff_2)
    assert [c.id for c in batch_2_repeat] == [c.id for c in batch_2]

    # Out-of-order retro checkpoint below latest cutoff raises 409 CheckpointConflictError
    with pytest.raises(CheckpointConflictError):
        await container.ledger.create_checkpoints(
            cutoff_at=t0 + timedelta(minutes=25),
            org_id=org_id,
        )

    # 4. Late-arriving backdated event (event_timestamp = t0+22m < cutoff_2 = t0+30m!)
    await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="ckpt_ev_late_backdated",
        request_id="req_ckpt_late",
        model="gpt-4.1",
        provider="openai",
        input_tokens=500,
        output_tokens=125,
        event_timestamp=t0 + timedelta(minutes=22),
    )

    # Querying t0+35m STILL uses pure `id > watermark` O(delta) scan (1 delta line) AND includes
    # the late-arriving backdated charge to the exact nanodollar!
    plan_35 = await container.ledger.get_point_in_time_balance_with_plan(
        prepaid_acc, t0 + timedelta(minutes=35)
    )
    assert plan_35.checkpoints_used == 1
    assert plan_35.used_pure_id_range is True
    assert plan_35.checkpoint_lines_skipped == 31
    assert plan_35.delta_lines_scanned == 1
    assert plan_35.balance_nanos == initial_nanos - 31 * per_event_nanos
    assert plan_35.balance_nanos == await container.ledger.get_account_balance(prepaid_acc)

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.details["checkpoint_drift_nanos"] == 0
    invariants = recon.details["ledger_invariants"]
    assert isinstance(invariants, dict)
    assert int(invariants["checkpointed_accounts"]) == len(batch_2)
    assert int(invariants["checkpoint_lines_skipped"]) >= 31


async def test_historical_backdated_cutoff_checkpoint_and_db_append_only_triggers(
    container: LedgerContainer,
) -> None:
    org_id = "org_ckpt_hist"
    prepaid_acc = org_prepaid_account(org_id)
    t0 = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)

    await container.ledger.create_organization(org_id=org_id, name="Historical Cutoff Org")
    await container.credits.grant_credits(
        org_id=org_id,
        amount_nanos=usd_to_nanos("50.00"),
        grant_type="PREPAID",
        idempotency_key="grant_ckpt_hist_1",
        effective_at=t0,
    )
    await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="hist_ev_10m",
        request_id="req_hist_1",
        model="gpt-4.1",
        provider="openai",
        input_tokens=500,
        output_tokens=125,
        event_timestamp=t0 + timedelta(minutes=10),
    )
    await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="hist_ev_20m",
        request_id="req_hist_2",
        model="gpt-4.1",
        provider="openai",
        input_tokens=1000,
        output_tokens=250,
        event_timestamp=t0 + timedelta(minutes=20),
    )

    # Snap a historical checkpoint at t0+12m AFTER the t0+20m line already exists below watermark!
    hist_batch = await container.ledger.create_checkpoints(
        cutoff_at=t0 + timedelta(minutes=12),
        org_id=org_id,
    )
    ckpt_hist = next(c for c in hist_batch if c.account_id == prepaid_acc)
    assert ckpt_hist.is_pure_id_prefix is False
    assert ckpt_hist.line_count == 2
    assert ckpt_hist.balance_nanos == usd_to_nanos("50.00") - 2_000_000

    # De Morgan fallback predicate reconstructs exact balances at t0+12m, t0+15m, and t0+25m!
    plan_12 = await container.ledger.get_point_in_time_balance_with_plan(
        prepaid_acc, t0 + timedelta(minutes=12)
    )
    assert plan_12.checkpoints_used == 1
    assert plan_12.used_pure_id_range is False
    assert plan_12.balance_nanos == usd_to_nanos("50.00") - 2_000_000

    assert (
        await container.ledger.get_point_in_time_balance(prepaid_acc, t0 + timedelta(minutes=15))
        == usd_to_nanos("50.00") - 2_000_000
    )
    assert (
        await container.ledger.get_point_in_time_balance(prepaid_acc, t0 + timedelta(minutes=25))
        == usd_to_nanos("50.00") - 6_000_000
    )

    # Advancing to t0+30m heals `is_pure_id_prefix` back to True!
    healed_batch = await container.ledger.create_checkpoints(
        cutoff_at=t0 + timedelta(minutes=30),
        org_id=org_id,
    )
    ckpt_healed = next(c for c in healed_batch if c.account_id == prepaid_acc)
    assert ckpt_healed.is_pure_id_prefix is True
    assert ckpt_healed.line_count == 3
    assert ckpt_healed.balance_nanos == usd_to_nanos("50.00") - 6_000_000

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.details["checkpoint_drift_nanos"] == 0

    # DB-level append-only triggers reject both UPDATE and DELETE on account_balance_checkpoints
    with pytest.raises(DBAPIError):
        async with container.db.session_factory() as session:
            await session.execute(
                text("UPDATE account_balance_checkpoints SET balance_nanos = 0 WHERE id = :cid"),
                {"cid": ckpt_healed.id},
            )
            await session.commit()

    with pytest.raises(DBAPIError):
        async with container.db.session_factory() as session:
            await session.execute(
                text("DELETE FROM account_balance_checkpoints WHERE id = :cid"),
                {"cid": ckpt_healed.id},
            )
            await session.commit()


async def test_checkpoints_and_pit_balance_rest_api_rbac_and_python_sdk(
    api_client: httpx.AsyncClient,
) -> None:
    admin_sdk = TokenLedgerClient(http_client=api_client)
    t0 = datetime(2026, 8, 1, 9, 0, tzinfo=UTC)

    await admin_sdk.create_org(org_id="org_pit_a", name="PIT Tenant A")
    await admin_sdk.create_org(org_id="org_pit_b", name="PIT Tenant B")

    r_grant = await api_client.post(
        "/v1/orgs/org_pit_a/credits",
        json={"amount_usd": "20.00", "grant_type": "PREPAID", "idempotency_key": "pit_a_grant"},
    )
    assert r_grant.status_code == 201

    for idx in (1, 2):
        await admin_sdk.ingest_usage(
            {
                "org_id": "org_pit_a",
                "idempotency_key": f"pit_a_ev_{idx}",
                "request_id": f"req_pit_a_{idx}",
                "model": "gpt-4.1",
                "provider": "openai",
                "input_tokens": 500,
                "output_tokens": 125,
                "event_timestamp": (datetime.now(UTC) + timedelta(seconds=idx)).isoformat(),
            }
        )

    cutoff_iso = (datetime.now(UTC) + timedelta(seconds=5)).isoformat()
    created_org = await admin_sdk.create_checkpoints(cutoff_at=cutoff_iso, org_id="org_pit_a")
    assert created_org["checkpoint_count"] == 4

    created_sys = await admin_sdk.create_checkpoints(
        cutoff_at=cutoff_iso,
        account_ids=[SYS_USAGE_REVENUE],
    )
    assert created_sys["checkpoint_count"] == 65

    # Ingest post-checkpoint delta event
    post_ts = (datetime.now(UTC) + timedelta(seconds=10)).isoformat()
    await admin_sdk.ingest_usage(
        {
            "org_id": "org_pit_a",
            "idempotency_key": "pit_a_ev_3",
            "request_id": "req_pit_a_3",
            "model": "gpt-4.1",
            "provider": "openai",
            "input_tokens": 500,
            "output_tokens": 125,
            "event_timestamp": post_ts,
        }
    )

    query_ts = (datetime.now(UTC) + timedelta(seconds=15)).isoformat()
    pit_res = await admin_sdk.get_point_in_time_balance(
        "org:org_pit_a:prepaid_credits",
        as_of=query_ts,
    )
    assert pit_res["balance_nanos"] == usd_to_nanos("20.00") - 6_000_000
    assert pit_res["replay_plan"] == {
        "accounts_evaluated": 1,
        "checkpoints_used": 1,
        "checkpoint_lines_skipped": 3,
        "delta_lines_scanned": 1,
        "used_pure_id_range": True,
    }

    listed = await admin_sdk.list_checkpoints(org_id="org_pit_a")
    assert len(listed["checkpoints"]) == 4

    overview = (await api_client.get("/v1/ledger/overview")).json()
    assert overview["counts"]["balance_checkpoints"] == 69
    assert overview["invariants"]["checkpointed_accounts"] == 69

    # Issue tenant-scoped read key for org_pit_a and verify strict RBAC & tenant boundary isolation
    issued_key = await admin_sdk.create_api_key(
        name="Tenant A Auditor",
        org_id="org_pit_a",
        scopes=["org:read"],
    )
    tenant_headers = {"X-API-Key": issued_key["api_key"]}

    # Tenant key can read own checkpoints (never sees sys:* checkpoints) & own account PIT balance
    r_own_ckpts = await api_client.get("/v1/ledger/checkpoints", headers=tenant_headers)
    assert r_own_ckpts.status_code == 200
    own_ckpts = r_own_ckpts.json()["checkpoints"]
    assert len(own_ckpts) == 4
    assert all(c["org_id"] == "org_pit_a" for c in own_ckpts)

    r_own_pit = await api_client.get(
        "/v1/ledger/accounts/org:org_pit_a:prepaid_credits/point-in-time",
        params={"as_of": query_ts},
        headers=tenant_headers,
    )
    assert r_own_pit.status_code == 200
    assert r_own_pit.json()["balance_nanos"] == usd_to_nanos("20.00") - 6_000_000

    # Tenant key cannot create checkpoints (403), inspect another org's account (403), or inspect sys:* (403)
    r_create_forbidden = await api_client.post(
        "/v1/ledger/checkpoints",
        json={"cutoff_at": t0.isoformat()},
        headers=tenant_headers,
    )
    assert r_create_forbidden.status_code == 403
    assert r_create_forbidden.json()["error"] == "insufficient_scope"

    r_cross_org = await api_client.get(
        "/v1/ledger/accounts/org:org_pit_b:prepaid_credits/point-in-time",
        headers=tenant_headers,
    )
    assert r_cross_org.status_code == 403
    assert r_cross_org.json()["error"] == "tenant_isolation_violation"

    r_sys_forbidden = await api_client.get(
        "/v1/ledger/accounts/sys:usage_revenue/point-in-time",
        headers=tenant_headers,
    )
    assert r_sys_forbidden.status_code == 403
    assert r_sys_forbidden.json()["error"] == "insufficient_scope"
