"""Day 15 tests: UsageSink buffering, micro-batched rollup settlement & ADR 0006 benchmark."""

from __future__ import annotations

import importlib.util
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from sqlalchemy import func, select

from token_ledger.admission_backend import QuotaTrancheLeaseBackend, is_leased_hold_id
from token_ledger.api import LedgerContainer, create_app
from token_ledger.config import Settings
from token_ledger.errors import IdempotencyConflictError
from token_ledger.holds_service import HoldsService
from token_ledger.ledger_service import (
    SYS_INFERENCE_COGS,
    SYS_USAGE_REVENUE,
    org_held_account,
    org_prepaid_account,
)
from token_ledger.metering_service import MeteringService
from token_ledger.models import JournalEntry, UsageEvent
from token_ledger.money import usd_to_nanos
from token_ledger.rollup_service import (
    ROLLUP_ENTRY_TYPE,
    DurableJsonlUsageSink,
    InMemoryUsageSink,
    RollupSettlementService,
    build_usage_envelope,
)
from token_ledger_sdk import TokenLedgerClient

REPO_ROOT = Path(__file__).resolve().parents[3]


def _load_bench_module():
    bench_path = REPO_ROOT / "services" / "ledger" / "benchmarks" / "bench_ingestion.py"
    spec = importlib.util.spec_from_file_location("token_ledger_bench_ingestion", bench_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    import sys

    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


async def test_micro_batched_rollup_100x_write_reduction_leased_holds_and_clean_reconciliation(
    container: LedgerContainer,
) -> None:
    backend = QuotaTrancheLeaseBackend(
        tranche_size_nanos=usd_to_nanos("2.00"),
        lease_ttl_seconds=120,
        max_local_hold_nanos=usd_to_nanos("0.50"),
    )
    holds = HoldsService(
        container.db,
        container.ledger,
        container.credits,
        default_ttl_seconds=120,
        webhooks=container.webhooks,
        admission_backend=backend,
    )
    metering = MeteringService(
        container.db,
        container.ledger,
        container.credits,
        holds,
        container.pricing,
        webhooks=container.webhooks,
    )
    rollup = RollupSettlementService(
        container.db,
        container.ledger,
        container.credits,
        holds,
        container.pricing,
        metering,
        sink=InMemoryUsageSink(),
        window_seconds=60,
    )

    org_id = "org_rollup_whale"
    await container.ledger.create_organization(org_id=org_id, name="Rollup Whale Org")
    await container.credits.grant_credits(
        org_id=org_id,
        amount_nanos=usd_to_nanos("10.00"),
        grant_type="PREPAID",
        idempotency_key="grant_rollup_whale",
    )

    # Publish model with explicit markup & COGS ratio so rollup verifies revenue + COGS double-entry
    w1_ts = datetime(2026, 9, 1, 14, 0, 15, tzinfo=UTC)
    w2_ts = datetime(2026, 9, 1, 14, 1, 20, tzinfo=UTC)
    await container.pricing.publish_pricing_version(
        model="rollup-pro-v1",
        provider="openai",
        billing_mode="PER_TOKEN",
        input_usd_per_mtok="2.00",
        output_usd_per_mtok="8.00",
        markup_bps=2500,  # +25% markup over base ($0.002 -> $0.0025 billed, $0.002 COGS!)
        cogs_ratio_bps=10_000,
        effective_from=datetime(2026, 1, 1, tzinfo=UTC),
    )

    # 1. Buffer 250 leased-hold events in window 1 + 50 events in window 2 = 300 raw events
    for i in range(300):
        ev_ts = w1_ts if i < 250 else w2_ts
        h = await holds.place_hold(
            org_id=org_id,
            model="rollup-pro-v1",
            estimated_max_nanos=usd_to_nanos("0.005"),
            idempotency_key=f"rh_whale_{i}",
            now=ev_ts,
        )
        assert is_leased_hold_id(h.id)
        pub = await rollup.enqueue_usage(
            org_id=org_id,
            idempotency_key=f"ru_whale_{i}",
            request_id=f"rreq_{i}",
            model="rollup-pro-v1",
            provider="openai",
            input_tokens=500,  # base $0.001
            output_tokens=125,  # base $0.001 -> base $0.002, +25% markup = $0.0025 billed, $0.002 COGS
            hold_id=h.id,
            event_timestamp=ev_ts,
        )
        assert pub.accepted is True

    # Before flush: 0 usage_events persisted and 0 USAGE_ROLLUP_SETTLE journals posted
    async with container.db.session_factory() as session:
        pre_ue_cnt = int(
            (await session.execute(select(func.count(UsageEvent.id)))).scalar_one() or 0
        )
        assert pre_ue_cnt == 0

    # 2. Flush all 300 buffered events -> ONLY 2 rollup journals (150x write reduction)!
    rep = await rollup.flush(max_events=10_000)
    assert rep.drained_events == 300
    assert rep.settled_events == 300
    assert rep.rollup_journals_posted == 2
    assert rep.write_amplification_reduction_x == 150.0
    assert rep.remaining_pending == 0
    assert rep.total_revenue_nanos == 300 * 2_500_000  # $0.75
    assert rep.total_cogs_nanos == 300 * 2_000_000  # $0.60

    # Verify all 300 raw UsageEvents are linked to the 2 rollup JournalEntries
    async with container.db.session_factory() as session:
        ue_rows = (
            (
                await session.execute(
                    select(UsageEvent.journal_entry_id).where(UsageEvent.org_id == org_id)
                )
            )
            .scalars()
            .all()
        )
        assert len(ue_rows) == 300
        assert all(je_id is not None for je_id in ue_rows)
        distinct_rollup_jes = set(ue_rows)
        assert len(distinct_rollup_jes) == 2

        je_types = (
            (
                await session.execute(
                    select(JournalEntry.entry_type).where(JournalEntry.id.in_(distinct_rollup_jes))
                )
            )
            .scalars()
            .all()
        )
        assert set(je_types) == {ROLLUP_ENTRY_TYPE}

    # Verify aggregated system revenue & COGS balances match exact totals
    assert await container.ledger.get_account_balance(SYS_USAGE_REVENUE) == 300 * 2_500_000
    assert await container.ledger.get_account_balance(SYS_INFERENCE_COGS) == 300 * 2_000_000

    # 3. Re-buffering an already-settled event with identical payload skips idempotently;
    #    re-buffering with a mutated payload raises 409 IdempotencyConflictError!
    await rollup.enqueue_usage(
        org_id=org_id,
        idempotency_key="ru_whale_0",
        request_id="rreq_0",
        model="rollup-pro-v1",
        provider="openai",
        input_tokens=500,
        output_tokens=125,
        hold_id=None,  # Note: wait, let's test same payload first vs different payload!
        event_timestamp=w1_ts,
    )
    # Because original ru_whale_0 had hold_id=lhld_..., changing hold_id to None alters payload_hash -> 409!
    with pytest.raises(IdempotencyConflictError):
        await rollup.flush()

    # Exact idempotent replay on an unheld event
    await rollup.enqueue_usage(
        org_id=org_id,
        idempotency_key="ru_unheld_idem",
        request_id="req_unheld_1",
        model="rollup-pro-v1",
        provider="openai",
        input_tokens=500,
        output_tokens=125,
        event_timestamp=w2_ts,
    )
    rep_u1 = await rollup.flush()
    assert rep_u1.settled_events == 1

    await rollup.enqueue_usage(
        org_id=org_id,
        idempotency_key="ru_unheld_idem",
        request_id="req_unheld_1",
        model="rollup-pro-v1",
        provider="openai",
        input_tokens=500,
        output_tokens=125,
        event_timestamp=w2_ts,
    )
    rep_u2 = await rollup.flush()
    assert rep_u2.settled_events == 0
    assert rep_u2.idempotent_replays_skipped == 1

    # Sweep unused tranche backing funds & confirm 6-assertion reconciliation is strictly CLEAN!
    await holds.sweep_expired_holds(as_of=w2_ts + timedelta(hours=1))
    assert await container.ledger.get_account_balance(org_held_account(org_id)) == 0
    assert await container.ledger.get_account_balance(org_prepaid_account(org_id)) == (
        usd_to_nanos("10.00") - 301 * 2_500_000
    )
    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.run.usage_vs_ledger_diff_nanos == 0
    assert recon.run.cogs_vs_ledger_diff_nanos == 0
    assert recon.run.active_holds_diff_nanos == 0
    assert recon.run.grant_backing_diff_nanos == 0


async def test_durable_jsonl_usage_sink_survives_restart_and_graduated_volume_tiers(
    container: LedgerContainer,
    tmp_path: Path,
) -> None:
    wal_path = tmp_path / "usage_sink.jsonl"
    sink_1 = DurableJsonlUsageSink(wal_path)

    org_id = "org_rollup_wal"
    await container.ledger.create_organization(org_id=org_id, name="Rollup WAL Org")
    await container.credits.grant_credits(
        org_id=org_id,
        amount_nanos=usd_to_nanos("5.00"),
        grant_type="PREPAID",
        idempotency_key="grant_rollup_wal",
    )

    # Graduated monthly volume tiers: $0.00 -> 0%, $0.02 -> 20% discount!
    await container.pricing.publish_volume_discount_tiers(
        org_id=org_id,
        period_type="MONTHLY",
        tiers=[
            (0, 0),
            (usd_to_nanos("0.02"), 2000),
        ],
        effective_from=datetime(2026, 1, 1, tzinfo=UTC),
    )

    ts_base = datetime(2026, 10, 5, 10, 0, 0, tzinfo=UTC)
    # 20 events x $0.002 gross = $0.04 gross:
    # First $0.02 @ 0% discount = $0.020; next $0.02 @ 20% discount = $0.016 -> total $0.036!
    for i in range(20):
        env = build_usage_envelope(
            org_id=org_id,
            idempotency_key=f"wal_ev_{i}",
            request_id=f"wal_req_{i}",
            model="gpt-4.1",
            provider="openai",
            input_tokens=500,
            output_tokens=125,
            event_timestamp=ts_base + timedelta(seconds=i),
        )
        await sink_1.publish(env)
    assert await sink_1.pending_count() == 20

    # Simulate process crash/restart by instantiating a brand-new DurableJsonlUsageSink
    sink_restarted = DurableJsonlUsageSink(wal_path)
    assert await sink_restarted.pending_count() == 20

    rollup = RollupSettlementService(
        container.db,
        container.ledger,
        container.credits,
        container.holds,
        container.pricing,
        container.metering,
        sink=sink_restarted,
        window_seconds=60,
    )
    rep = await rollup.flush()
    assert rep.settled_events == 20
    assert rep.rollup_journals_posted == 1
    assert rep.total_revenue_nanos == usd_to_nanos("0.036")
    assert await sink_restarted.pending_count() == 0

    # Re-opening WAL confirms file was atomically truncated after flush
    assert await DurableJsonlUsageSink(wal_path).pending_count() == 0
    assert (await container.reconciliation.run_reconciliation()).run.status == "CLEAN"


async def test_hot_rollup_benchmark_throughput_and_write_amplification(tmp_path: Path) -> None:
    bench_mod = _load_bench_module()
    res = await bench_mod.run_hot_rollup_benchmark(
        n_events=500,
        concurrency=25,
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'bench_rollup_test.db'}",
        quiet=True,
    )
    assert res.reconciliation_status == "CLEAN"
    assert res.rollup_journals_posted == 1
    assert res.write_amplification_reduction_x == 500.0
    assert res.tranche_refills == 1
    assert res.hot_p99_ms < 5.0
    assert res.hot_lifecycles_per_sec >= 1000.0


async def test_buffered_usage_and_rollup_admin_rest_api_and_rbac(tmp_path: Path) -> None:
    cfg = Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'rollup_api.db'}",
        stripe_webhook_secret="whsec_test_secret",
        hold_admission_backend="quota_lease",
        quota_lease_tranche_nanos=usd_to_nanos("2.00"),
        rollup_window_seconds=60,
    )
    app = create_app(cfg)
    c: LedgerContainer = app.state.container
    await c.db.init_schema()
    await c.ledger.bootstrap_system_accounts()
    await c.pricing.bootstrap_default_catalog()

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            sdk = TokenLedgerClient(http_client=client)
            await sdk.create_org(org_id="org_rollup_api", name="Rollup API Org")
            await sdk.create_org(org_id="org_rollup_other", name="Other Org")
            r_grant = await client.post(
                "/v1/orgs/org_rollup_api/credits",
                json={"amount_usd": "5.00", "grant_type": "PREPAID", "idempotency_key": "r_api_g1"},
            )
            assert r_grant.status_code == 201

            fixed_iso = "2026-11-10T12:00:10+00:00"
            for i in range(10):
                h = await sdk.place_hold(
                    org_id="org_rollup_api",
                    model="gpt-4.1",
                    estimated_max_usd="0.01",
                    idempotency_key=f"r_api_h_{i}",
                )
                buf = await sdk.buffer_usage(
                    {
                        "org_id": "org_rollup_api",
                        "idempotency_key": f"r_api_u_{i}",
                        "request_id": f"req_r_api_{i}",
                        "model": "gpt-4.1",
                        "provider": "openai",
                        "input_tokens": 500,
                        "output_tokens": 125,
                        "hold_id": h["hold_id"],
                        "event_timestamp": fixed_iso,
                    }
                )
                assert buf["status"] == "buffered"
                assert buf["accepted"] is True

            pre_stats = await sdk.get_rollup_stats()
            assert pre_stats["pending_events"] == 10

            flushed = await sdk.flush_usage_rollups()
            assert flushed["settled_events"] == 10
            assert flushed["rollup_journals_posted"] == 1
            assert flushed["write_amplification_reduction_x"] == 10.0

            post_stats = await sdk.get_rollup_stats()
            assert post_stats["pending_events"] == 0
            assert post_stats["total_events_settled"] == 10

            recon = (await client.post("/v1/reconciliation/run")).json()
            assert recon["status"] == "CLEAN"

            # Verify RBAC: tenant key can buffer for own org, blocked on other org & /v1/admin/rollup/*
            issued = await sdk.create_api_key(
                name="Tenant Writer",
                org_id="org_rollup_api",
                scopes=["usage:write", "org:read"],
            )
            t_headers = {"X-API-Key": issued["api_key"]}
            r_cross = await client.post(
                "/v1/usage/events/buffered",
                json={
                    "org_id": "org_rollup_other",
                    "idempotency_key": "cross_org_buf",
                    "request_id": "req_cross",
                    "model": "gpt-4.1",
                    "input_tokens": 100,
                },
                headers=t_headers,
            )
            assert r_cross.status_code == 403
            assert (
                await client.get("/v1/admin/rollup/stats", headers=t_headers)
            ).status_code == 403
            assert (
                await client.post("/v1/admin/rollup/flush", json={}, headers=t_headers)
            ).status_code == 403
    finally:
        await c.db.dispose()
