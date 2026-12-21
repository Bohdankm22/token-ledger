from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from sqlalchemy import select

from token_ledger.api import LedgerContainer, build_container
from token_ledger.config import Settings
from token_ledger.ledger_service import (
    SYS_INFERENCE_COGS,
    SYS_PROVIDER_PAYABLE,
    SYS_STRIPE_CLEARING,
    SYS_USAGE_REVENUE,
    deterministic_shard_index,
    format_sharded_account_id,
)
from token_ledger.models import LedgerAccount
from token_ledger.money import usd_to_nanos
from token_ledger.stripe_service import sign_stripe_payload


@pytest.mark.asyncio
async def test_50_org_concurrent_sharded_revenue_fanout_pit_replay_and_signed_stripe_shards(
    container: LedgerContainer,
) -> None:
    """Prove 50 concurrent orgs fan out across 64 revenue/COGS shards and 16 Stripe clearing shards."""
    assert container.ledger.usage_revenue_shards == 64
    assert container.ledger.stripe_clearing_shards == 16

    # Deterministic SHA-256 shard routing is pure and co-locates revenue + COGS + payable
    rev_s, cogs_s, pay_s = container.ledger.usage_shard_accounts("idem_key_alpha_42")
    expected_idx = deterministic_shard_index("idem_key_alpha_42", 64)
    assert rev_s == format_sharded_account_id(SYS_USAGE_REVENUE, expected_idx, 64)
    assert cogs_s == format_sharded_account_id(SYS_INFERENCE_COGS, expected_idx, 64)
    assert pay_s == format_sharded_account_id(SYS_PROVIDER_PAYABLE, expected_idx, 64)

    n_orgs = 50
    org_ids = [f"org_shard_{k:02d}" for k in range(n_orgs)]
    for oid in org_ids:
        await container.ledger.create_organization(org_id=oid, name=f"Sharded Tenant {oid}")
        await container.credits.grant_credits(
            org_id=oid,
            amount_nanos=usd_to_nanos("10.00"),
            idempotency_key=f"grant_init:{oid}",
        )

    t0 = datetime(2026, 7, 1, 12, 0, 0, tzinfo=UTC)

    # Fire 150 concurrent hold + settle lifecycles across all 50 organizations simultaneously!
    async def _worker(i: int) -> int:
        oid = org_ids[i % n_orgs]
        h = await container.holds.place_hold(
            org_id=oid,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.20"),
            idempotency_key=f"shard_hold:{i}",
            now=t0,
        )
        res = await container.metering.ingest_usage(
            org_id=oid,
            idempotency_key=f"shard_usage:{i}",
            request_id=f"req_shard_{i}",
            model="gpt-4.1",
            input_tokens=10_000,  # $0.02
            output_tokens=5_000,  # $0.04 -> $0.06/call
            hold_id=h.id,
            event_timestamp=t0 + timedelta(seconds=i % 30),
        )
        return res.event.computed_cost_nanos

    settled_costs = await asyncio.gather(*[_worker(i) for i in range(150)])
    expected_total_rev = sum(settled_costs)
    assert expected_total_rev == 150 * usd_to_nanos("0.06")

    # Verify physical shard distribution in ledger_accounts:
    # 150 distinct SHA-256 keys across 64 shards touches ~58 shards (well above 40),
    # and the logical root row `sys:usage_revenue` itself has 0 direct writes!
    async with container.db.session_factory() as session:
        rev_rows = (
            (
                await session.execute(
                    select(LedgerAccount).where(LedgerAccount.id.like(f"{SYS_USAGE_REVENUE}:%"))
                )
            )
            .scalars()
            .all()
        )
        root_rev = await session.get(LedgerAccount, SYS_USAGE_REVENUE)
        assert len(rev_rows) == 64
        assert root_rev is not None and root_rev.balance_nanos == 0
        nonzero_rev_shards = [r for r in rev_rows if r.balance_nanos > 0]
        assert len(nonzero_rev_shards) >= 40
        assert sum(r.balance_nanos for r in rev_rows) == expected_total_rev

    # Logical aggregation helpers transparently sum across all 64 shards
    assert await container.ledger.get_account_balance(SYS_USAGE_REVENUE) == expected_total_rev
    assert await container.ledger.get_account_balance(SYS_INFERENCE_COGS) == expected_total_rev
    assert await container.ledger.get_account_balance(SYS_PROVIDER_PAYABLE) == expected_total_rev
    assert (
        await container.ledger.get_point_in_time_balance(
            SYS_USAGE_REVENUE, t0 + timedelta(minutes=5)
        )
        == expected_total_rev
    )

    # Signed Stripe clearing shard check:
    # Pick two event IDs guaranteed to hash to DIFFERENT `sys:stripe_clearing:NN` shards,
    # where the refund event credits its shard below 0 while aggregate `sys:stripe_clearing` > 0!
    topup_ev_id = "evt_shard_topup_001"
    topup_shard = container.ledger.stripe_clearing_shard(topup_ev_id)
    refund_ev_id = next(
        f"evt_shard_refund_{k}"
        for k in range(1, 200)
        if container.ledger.stripe_clearing_shard(f"evt_shard_refund_{k}") != topup_shard
    )
    refund_shard = container.ledger.stripe_clearing_shard(refund_ev_id)
    assert topup_shard != refund_shard

    raw_topup = json.dumps(
        {
            "id": topup_ev_id,
            "type": "invoice.paid",
            "data": {
                "object": {
                    "id": "in_shard_1",
                    "amount_paid": 2500,  # $25.00
                    "metadata": {"org_id": "org_shard_00"},
                }
            },
        }
    ).encode()
    await container.stripe.process_webhook(
        raw_body=raw_topup,
        signature_header=sign_stripe_payload(raw_topup, container.stripe.webhook_secret),
    )

    raw_refund = json.dumps(
        {
            "id": refund_ev_id,
            "type": "charge.refunded",
            "data": {
                "object": {
                    "id": "ch_shard_1",
                    "amount_refunded": 500,  # $5.00 refund routed to a different shard
                    "metadata": {"org_id": "org_shard_00"},
                }
            },
        }
    ).encode()
    await container.stripe.process_webhook(
        raw_body=raw_refund,
        signature_header=sign_stripe_payload(raw_refund, container.stripe.webhook_secret),
    )

    # Initial 50 * $10.00 direct prepaid grants ($500) + $25 Stripe topup - $5 Stripe refund = $520.00
    assert await container.ledger.get_account_balance(SYS_STRIPE_CLEARING) == usd_to_nanos("520.00")

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.run.ledger_invariant_ok is True
    assert recon.run.usage_vs_ledger_diff_nanos == 0
    assert recon.run.cogs_vs_ledger_diff_nanos == 0
    assert recon.run.stripe_vs_ledger_diff_nanos == 0
    assert recon.run.active_holds_diff_nanos == 0
    assert recon.run.grant_backing_diff_nanos == 0


@pytest.mark.asyncio
async def test_sharded_overview_endpoint_single_shard_compat_and_multi_org_benchmark(
    api_client: httpx.AsyncClient,
    tmp_path: Path,
) -> None:
    """Verify GET /v1/ledger/overview logical aggregation, 1-shard config mode, and benchmark runner."""
    import sys

    bench_dir = str(Path(__file__).resolve().parents[1] / "benchmarks")
    if bench_dir not in sys.path:
        sys.path.insert(0, bench_dir)
    import bench_ingestion  # type: ignore[import-not-found]

    for k in range(5):
        oid = f"org_ov_{k}"
        await api_client.post("/v1/orgs", json={"org_id": oid, "name": oid})
        await api_client.post(f"/v1/orgs/{oid}/credits", json={"amount_usd": "10.00"})
        r_u = await api_client.post(
            "/v1/usage/events",
            json={
                "org_id": oid,
                "idempotency_key": f"ov_usage_{k}",
                "request_id": f"ov_req_{k}",
                "model": "gpt-4.1",
                "input_tokens": 50_000,
                "output_tokens": 25_000,
                "tool_calls": 0,
            },
        )
        assert r_u.status_code == 201

    ov_resp = await api_client.get("/v1/ledger/overview")
    assert ov_resp.status_code == 200
    ov = ov_resp.json()
    assert ov["invariants"]["balanced"] is True

    # Console-compatible unified logical keys (`sys:usage_revenue`, `sys:stripe_clearing`, etc.)
    sys_accs = ov["system_accounts"]
    assert set(sys_accs.keys()) >= {
        SYS_USAGE_REVENUE,
        SYS_STRIPE_CLEARING,
        SYS_INFERENCE_COGS,
        SYS_PROVIDER_PAYABLE,
    }
    assert not any(k.startswith(f"{SYS_USAGE_REVENUE}:") for k in sys_accs)
    # 5 * (50k * $2/M + 25k * $8/M) = 5 * $0.30 = $1.50
    assert sys_accs[SYS_USAGE_REVENUE]["balance_nanos"] == usd_to_nanos("1.50")
    assert sys_accs[SYS_STRIPE_CLEARING]["balance_nanos"] == usd_to_nanos("50.00")

    sharding = ov["sharding"]
    assert sharding["usage_revenue_shards"] == 64
    assert sharding["stripe_clearing_shards"] == 16
    assert sharding["accounts"][SYS_USAGE_REVENUE]["configured_shards"] == 64
    assert sharding["accounts"][SYS_USAGE_REVENUE]["active_nonzero_shards"] >= 3

    # Verify 1-shard backward-compatible configuration (`usage_revenue_shards=1, stripe_clearing_shards=1`)
    c_single = build_container(
        Settings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'single_shard.db'}",
            usage_revenue_shards=1,
            stripe_clearing_shards=1,
        )
    )
    await c_single.db.init_schema()
    await c_single.ledger.bootstrap_system_accounts()
    await c_single.pricing.bootstrap_default_catalog()
    assert c_single.ledger.usage_revenue_shard("any_key") == SYS_USAGE_REVENUE
    assert c_single.ledger.stripe_clearing_shard("any_key") == SYS_STRIPE_CLEARING
    await c_single.ledger.create_organization(org_id="org_1s", name="Single Shard Org")
    await c_single.credits.grant_credits(org_id="org_1s", amount_nanos=usd_to_nanos("5.00"))
    await c_single.metering.ingest_usage(
        org_id="org_1s",
        idempotency_key="u_1s",
        request_id="r_1s",
        model="gpt-4.1",
        input_tokens=10_000,
    )
    assert (await c_single.reconciliation.run_reconciliation()).run.status == "CLEAN"
    await c_single.db.dispose()

    # Exercise multi-org benchmark runner directly
    bench_res = await bench_ingestion.run_benchmark(
        n_events=30,
        concurrency=10,
        n_orgs=10,
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'bench_smoke.db'}",
        quiet=True,
    )
    assert bench_res.reconciliation_status == "CLEAN"
    assert bench_res.n_orgs == 10
    assert bench_res.active_revenue_shards >= 15
