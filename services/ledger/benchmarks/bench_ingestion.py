"""Throughput & p50/p95/p99 latency benchmark for TokenLedger hold + metered settlement.

Runs three modes:
1. **Single-org contended wallet baseline (`n_orgs=1`)** — measures maximum serialized throughput
   when every concurrent request contends on the same organization wallet & credit grants.
2. **50-org concurrent multi-tenant scaling mode (`n_orgs=50`)** — measures horizontal PostgreSQL 16
   throughput across independent tenant wallets routing to sharded hot system accounts
   (`sys:usage_revenue:00..63`, `sys:inference_cogs:00..63`, `sys:provider_payable:00..63`,
   and `sys:stripe_clearing:00..15`).
3. **Single-whale-org hot quota leasing + micro-batched rollup (`run_hot_rollup_benchmark`)** —
   combines `QuotaTrancheLeaseBackend` (`< 1 ms` p99 pre-flight hold) with `InMemoryUsageSink` +
   `RollupSettlementService` (1 balanced rollup `JournalEntry` + 1 FIFO grant drawdown per bucket)
   proving `>= 5,000` single-org hot lifecycles/sec and `100x-1,000x` write amplification reduction
   with `CLEAN` 6-assertion reconciliation (Issue #11).
"""

from __future__ import annotations

import asyncio
import os
import statistics
import tempfile
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from token_ledger.api import build_container
from token_ledger.config import Settings
from token_ledger.ledger_service import SYS_USAGE_REVENUE
from token_ledger.money import usd_to_nanos


@dataclass(frozen=True)
class BenchmarkResult:
    backend: str
    n_orgs: int
    n_events: int
    concurrency: int
    usage_revenue_shards: int
    active_revenue_shards: int
    elapsed_s: float
    lifecycles_per_sec: float
    tx_per_sec: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    mean_ms: float
    reconciliation_status: str


def _percentile(sorted_vals: list[float], pct: float) -> float:
    idx = min(len(sorted_vals) - 1, int(round((pct / 100.0) * (len(sorted_vals) - 1))))
    return sorted_vals[idx]


async def run_benchmark(
    n_events: int = 500,
    concurrency: int = 25,
    n_orgs: int = 1,
    *,
    database_url: str | None = None,
    usage_revenue_shards: int = 64,
    stripe_clearing_shards: int = 16,
    quiet: bool = False,
) -> BenchmarkResult:
    with tempfile.TemporaryDirectory() as tmp:
        db_url = (
            database_url
            or os.environ.get("BENCH_DATABASE_URL")
            or f"sqlite+aiosqlite:///{Path(tmp) / 'bench.db'}"
        )
        c = build_container(
            Settings(
                database_url=db_url,
                usage_revenue_shards=usage_revenue_shards,
                stripe_clearing_shards=stripe_clearing_shards,
            )
        )
        if not c.db.is_sqlite:
            await c.db.reset_schema()
        else:
            await c.db.init_schema()
        await c.ledger.bootstrap_system_accounts()
        await c.pricing.bootstrap_default_catalog()

        org_ids = [f"org_bench_{k:03d}" for k in range(n_orgs)]
        for oid in org_ids:
            await c.ledger.create_organization(org_id=oid, name=f"Benchmark Org {oid}")
            await c.credits.grant_credits(
                org_id=oid,
                amount_nanos=usd_to_nanos("10000.00"),
                idempotency_key=f"bench_grant:{oid}",
            )

        sem = asyncio.Semaphore(concurrency)
        latencies_ms: list[float] = []

        async def _one(i: int) -> None:
            oid = org_ids[i % n_orgs]
            async with sem:
                t0 = time.perf_counter()
                h = await c.holds.place_hold(
                    org_id=oid,
                    model="claude-sonnet-4-5",
                    estimated_max_nanos=usd_to_nanos("0.50"),
                    idempotency_key=f"bh_{n_orgs}_{i}",
                )
                await c.metering.ingest_usage(
                    org_id=oid,
                    idempotency_key=f"bu_{n_orgs}_{i}",
                    request_id=f"breq_{n_orgs}_{i}",
                    model="claude-sonnet-4-5",
                    input_tokens=12_000,
                    output_tokens=2_500,
                    cache_read_input_tokens=40_000,
                    hold_id=h.id,
                )
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)

        t_start = time.perf_counter()
        await asyncio.gather(*[_one(i) for i in range(n_events)])
        elapsed = time.perf_counter() - t_start

        recon = await c.reconciliation.run_reconciliation()
        async with c.db.read_snapshot() as session:
            _, shard_stats = await c.ledger.get_aggregated_system_accounts_in_session(session)
        active_rev_shards = int(shard_stats[SYS_USAGE_REVENUE]["active_nonzero_shards"])
        backend = "PostgreSQL 16" if not c.db.is_sqlite else "SQLite WAL (embedded)"
        latencies_ms.sort()

        res = BenchmarkResult(
            backend=backend,
            n_orgs=n_orgs,
            n_events=n_events,
            concurrency=concurrency,
            usage_revenue_shards=usage_revenue_shards,
            active_revenue_shards=active_rev_shards,
            elapsed_s=elapsed,
            lifecycles_per_sec=n_events / elapsed,
            tx_per_sec=(2 * n_events) / elapsed,
            p50_ms=_percentile(latencies_ms, 50),
            p95_ms=_percentile(latencies_ms, 95),
            p99_ms=_percentile(latencies_ms, 99),
            mean_ms=statistics.mean(latencies_ms),
            reconciliation_status=recon.run.status,
        )
        if not quiet:
            mode_label = (
                "Single-Org Hot Wallet" if n_orgs == 1 else f"{n_orgs}-Org Sharded Multi-Tenant"
            )
            print(
                f"=== TokenLedger Benchmark [{mode_label}] "
                f"({n_events} hold+settle lifecycles, concurrency={concurrency}, shards={usage_revenue_shards}) ==="
            )
            print(f"Backend:        {res.backend}")
            print(
                f"Total time:     {res.elapsed_s:.2f} s "
                f"({res.lifecycles_per_sec:.1f} lifecycles/s, {res.tx_per_sec:.1f} ledger tx/s)"
            )
            print(
                f"Active shards:  {res.active_revenue_shards}/{res.usage_revenue_shards} sys:usage_revenue shards utilized"
            )
            print(f"Latency p50:    {res.p50_ms:.2f} ms")
            print(f"Latency p95:    {res.p95_ms:.2f} ms")
            print(f"Latency p99:    {res.p99_ms:.2f} ms")
            print(f"Mean latency:   {res.mean_ms:.2f} ms")
            print(
                f"Reconciliation: {recon.run.status} "
                f"(invariant_ok={recon.run.ledger_invariant_ok}, "
                f"usage_diff={recon.run.usage_vs_ledger_diff_nanos}, "
                f"cogs_diff={recon.run.cogs_vs_ledger_diff_nanos})"
            )
        assert recon.run.status == "CLEAN", f"Benchmark reconciliation failed: {recon.details}"
        await c.db.dispose()
        return res


@dataclass(frozen=True)
class RollupBenchmarkResult:
    backend: str
    n_events: int
    concurrency: int
    hot_elapsed_s: float
    flush_elapsed_s: float
    hot_lifecycles_per_sec: float
    end_to_end_lifecycles_per_sec: float
    hot_p50_ms: float
    hot_p95_ms: float
    hot_p99_ms: float
    tranche_refills: int
    rollup_journals_posted: int
    write_amplification_reduction_x: float
    reconciliation_status: str


async def run_hot_rollup_benchmark(
    n_events: int = 2000,
    concurrency: int = 50,
    *,
    database_url: str | None = None,
    tranche_usd: str = "25.00",
    quiet: bool = False,
) -> RollupBenchmarkResult:
    """Benchmark single-whale-org hot QuotaTrancheLeaseBackend + micro-batched RollupSettlement."""
    with tempfile.TemporaryDirectory() as tmp:
        db_url = (
            database_url
            or os.environ.get("BENCH_DATABASE_URL")
            or f"sqlite+aiosqlite:///{Path(tmp) / 'bench_rollup.db'}"
        )
        c = build_container(
            Settings(
                database_url=db_url,
                hold_admission_backend="quota_lease",
                quota_lease_tranche_nanos=usd_to_nanos(tranche_usd),
                quota_lease_ttl_seconds=120,
                quota_lease_max_hold_nanos=usd_to_nanos("1.00"),
                rollup_window_seconds=60,
            )
        )
        if not c.db.is_sqlite:
            await c.db.reset_schema()
        else:
            await c.db.init_schema()
        await c.ledger.bootstrap_system_accounts()
        await c.pricing.bootstrap_default_catalog()

        org_id = "org_whale_rollup"
        await c.ledger.create_organization(org_id=org_id, name="Whale Rollup Benchmark Org")
        await c.credits.grant_credits(
            org_id=org_id,
            amount_nanos=usd_to_nanos("10000.00"),
            idempotency_key="bench_rollup_grant",
        )

        # Warm the initial $25 tranche once so hot-path metrics reflect steady-state admission
        fixed_ts = datetime(2026, 12, 27, 18, 0, 10, tzinfo=UTC)
        warm_hold = await c.holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.005"),
            idempotency_key="rh_warmup",
            now=fixed_ts,
        )
        await c.holds.release_hold(
            hold_id=warm_hold.id,
            reason="benchmark_warmup",
            now=fixed_ts,
            expected_org_id=org_id,
        )
        sem = asyncio.Semaphore(concurrency)
        hot_latencies_ms: list[float] = []

        async def _hot_one(i: int) -> None:
            async with sem:
                t0 = time.perf_counter()
                h = await c.holds.place_hold(
                    org_id=org_id,
                    model="gpt-4.1",
                    estimated_max_nanos=usd_to_nanos("0.005"),
                    idempotency_key=f"rh_{i}",
                    now=fixed_ts,
                )
                await c.rollup.enqueue_usage(
                    org_id=org_id,
                    idempotency_key=f"ru_{i}",
                    request_id=f"rreq_{i}",
                    model="gpt-4.1",
                    provider="openai",
                    input_tokens=500,
                    output_tokens=125,
                    hold_id=h.id,
                    event_timestamp=fixed_ts,
                )
                hot_latencies_ms.append((time.perf_counter() - t0) * 1000.0)

        t_hot_start = time.perf_counter()
        await asyncio.gather(*[_hot_one(i) for i in range(n_events)])
        hot_elapsed = time.perf_counter() - t_hot_start

        t_flush_start = time.perf_counter()
        flush_rep = await c.rollup.flush(max_events=n_events + 100)
        flush_elapsed = time.perf_counter() - t_flush_start

        recon = await c.reconciliation.run_reconciliation()
        lease_stats = await c.admission.get_stats(org_id=org_id)
        metrics = lease_stats["metrics"]
        tranche_refills = int(metrics["tranche_refills"]) if isinstance(metrics, dict) else 0
        backend = "PostgreSQL 16" if not c.db.is_sqlite else "SQLite WAL (embedded)"
        hot_latencies_ms.sort()

        res = RollupBenchmarkResult(
            backend=backend,
            n_events=n_events,
            concurrency=concurrency,
            hot_elapsed_s=hot_elapsed,
            flush_elapsed_s=flush_elapsed,
            hot_lifecycles_per_sec=n_events / max(hot_elapsed, 1e-6),
            end_to_end_lifecycles_per_sec=n_events / max(hot_elapsed + flush_elapsed, 1e-6),
            hot_p50_ms=_percentile(hot_latencies_ms, 50),
            hot_p95_ms=_percentile(hot_latencies_ms, 95),
            hot_p99_ms=_percentile(hot_latencies_ms, 99),
            tranche_refills=tranche_refills,
            rollup_journals_posted=flush_rep.rollup_journals_posted,
            write_amplification_reduction_x=flush_rep.write_amplification_reduction_x,
            reconciliation_status=recon.run.status,
        )
        if not quiet:
            print(
                f"=== TokenLedger Benchmark [Single-Whale Hot Quota Lease + Micro-Batched Rollup] "
                f"({n_events} lifecycles, concurrency={concurrency}) ==="
            )
            print(f"Backend:          {res.backend}")
            print(
                f"Hot-path rate:    {res.hot_lifecycles_per_sec:.1f} lifecycles/s "
                f"(hot={res.hot_elapsed_s * 1000:.1f} ms, p50={res.hot_p50_ms:.3f} ms, "
                f"p99={res.hot_p99_ms:.3f} ms)"
            )
            print(
                f"Warm rollup flush:{res.flush_elapsed_s * 1000:.1f} ms "
                f"(end-to-end={res.end_to_end_lifecycles_per_sec:.1f} lifecycles/s)"
            )
            print(
                f"Write amp:        {res.n_events} raw usage events -> "
                f"{res.rollup_journals_posted} rollup journal(s) + {res.tranche_refills} tranche refill(s) "
                f"({res.write_amplification_reduction_x:.0f}x journal reduction)"
            )
            print(f"Reconciliation:   {recon.run.status}")
        assert recon.run.status == "CLEAN", f"Rollup benchmark recon failed: {recon.details}"
        assert flush_rep.settled_events == n_events
        await c.db.dispose()
        return res


async def run_benchmark_suite() -> None:
    single = await run_benchmark(n_events=500, concurrency=25, n_orgs=1)
    print()
    multi = await run_benchmark(n_events=500, concurrency=50, n_orgs=50)
    print()
    rollup = await run_hot_rollup_benchmark(n_events=2000, concurrency=50)
    speedup = multi.lifecycles_per_sec / max(single.lifecycles_per_sec, 0.001)
    whale_speedup = rollup.hot_lifecycles_per_sec / max(single.lifecycles_per_sec, 0.001)
    print(
        f"\n>>> Scaling Summary ({multi.backend}): "
        f"1-org sync={single.lifecycles_per_sec:.1f} lifecycles/s -> "
        f"50-org sharded={multi.lifecycles_per_sec:.1f} lifecycles/s ({speedup:.2f}x) -> "
        f"1-org hot-lease+rollup={rollup.hot_lifecycles_per_sec:.1f} lifecycles/s "
        f"({whale_speedup:.1f}x, hot p99={rollup.hot_p99_ms:.3f} ms, "
        f"{rollup.write_amplification_reduction_x:.0f}x fewer journals, CLEAN)"
    )


if __name__ == "__main__":
    asyncio.run(run_benchmark_suite())
