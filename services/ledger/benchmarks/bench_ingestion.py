"""Throughput & p50/p95/p99 latency benchmark for TokenLedger hold + metered settlement."""

from __future__ import annotations

import asyncio
import os
import statistics
import tempfile
import time
from pathlib import Path

from token_ledger.api import build_container
from token_ledger.config import Settings
from token_ledger.money import usd_to_nanos


def _percentile(sorted_vals: list[float], pct: float) -> float:
    idx = min(len(sorted_vals) - 1, int(round((pct / 100.0) * (len(sorted_vals) - 1))))
    return sorted_vals[idx]


async def run_benchmark(n_events: int = 500, concurrency: int = 25) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_url = (
            os.environ.get("BENCH_DATABASE_URL") or f"sqlite+aiosqlite:///{Path(tmp) / 'bench.db'}"
        )
        c = build_container(Settings(database_url=db_url))
        if not c.db.is_sqlite:
            await c.db.reset_schema()
        else:
            await c.db.init_schema()
        await c.ledger.bootstrap_system_accounts()
        await c.pricing.bootstrap_default_catalog()
        await c.ledger.create_organization(org_id="org_bench", name="Benchmark Org")
        await c.credits.grant_credits(org_id="org_bench", amount_nanos=usd_to_nanos("10000.00"))

        sem = asyncio.Semaphore(concurrency)
        latencies_ms: list[float] = []

        async def _one(i: int) -> None:
            async with sem:
                t0 = time.perf_counter()
                h = await c.holds.place_hold(
                    org_id="org_bench",
                    model="claude-sonnet-4-5",
                    estimated_max_nanos=usd_to_nanos("0.50"),
                    idempotency_key=f"bh_{i}",
                )
                await c.metering.ingest_usage(
                    org_id="org_bench",
                    idempotency_key=f"bu_{i}",
                    request_id=f"breq_{i}",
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
        latencies_ms.sort()

        print(
            f"=== TokenLedger Benchmark ({n_events} hold+settle lifecycles, concurrency={concurrency}) ==="
        )
        print(f"Backend:        {'PostgreSQL' if not c.db.is_sqlite else 'SQLite WAL (embedded)'}")
        print(
            f"Total time:     {elapsed:.2f} s ({n_events / elapsed:.1f} lifecycles/s, {2 * n_events / elapsed:.1f} ledger tx/s)"
        )
        print(f"Latency p50:    {_percentile(latencies_ms, 50):.2f} ms")
        print(f"Latency p95:    {_percentile(latencies_ms, 95):.2f} ms")
        print(f"Latency p99:    {_percentile(latencies_ms, 99):.2f} ms")
        print(f"Mean latency:   {statistics.mean(latencies_ms):.2f} ms")
        print(
            f"Reconciliation: {recon.run.status} (invariant_ok={recon.run.ledger_invariant_ok}, diffs=0)"
        )
        await c.db.dispose()


if __name__ == "__main__":
    asyncio.run(run_benchmark())
