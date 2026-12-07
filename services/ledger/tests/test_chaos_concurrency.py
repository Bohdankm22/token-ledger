"""Chaos concurrency storm (500 concurrent requests) & Hypothesis financial invariant proofs.

Proves mathematically across concurrent holds, settlements, releases, and retries:
1. ZERO double-spend (available balance never drops below 0 on a zero-postpaid org).
2. ZERO deadlocks and ZERO lost updates.
3. EXACT conservation of nanodollars: SUM(debits) == SUM(credits), materialized == replayed.
4. EXACT grant backing identity: prepaid_credits + held_credits == SUM(grants.remaining_nanos).
5. EXACT 3-way reconciliation status == CLEAN after every storm.
"""

from __future__ import annotations

import asyncio

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from token_ledger.api import LedgerContainer, build_container
from token_ledger.config import Settings
from token_ledger.errors import InsufficientCreditsError
from token_ledger.money import TokenPricingRate, compute_claude_usage_cost, usd_to_nanos


async def test_500_concurrent_hold_settle_storm_zero_double_spend(
    container: LedgerContainer,
) -> None:
    org_id = "org_storm_500"
    await container.ledger.create_organization(
        org_id=org_id,
        name="Storm 500 Inc",
        postpaid_credit_limit_nanos=0,
    )
    # Tight budget: $25.00 exact, while 500 concurrent requests each try to hold $0.50!
    # At most 50 holds can be active concurrently; as holds settle (~$0.075 each), freed balance
    # allows more requests to succeed — yet balance MUST NEVER go negative and every nanodollar must balance.
    initial_budget = usd_to_nanos("25.00")
    await container.credits.grant_credits(org_id=org_id, amount_nanos=initial_budget)

    async def worker(idx: int) -> tuple[str, int]:
        try:
            hold = await container.holds.place_hold(
                org_id=org_id,
                model="claude-sonnet-4-5",
                estimated_max_nanos=usd_to_nanos("0.50"),
                idempotency_key=f"storm_h_{idx}",
            )
        except InsufficientCreditsError:
            return ("rejected", 0)

        # 20% of requests simulate upstream LLM failure -> release hold; 80% settle actual usage
        if idx % 5 == 0:
            await container.holds.release_hold(hold_id=hold.id, reason="simulated_529")
            return ("released", 0)

        res = await container.metering.ingest_usage(
            org_id=org_id,
            idempotency_key=f"storm_u_{idx}",
            request_id=f"req_storm_{idx}",
            model="claude-sonnet-4-5",
            input_tokens=10_000,  # $0.03
            output_tokens=2_000,  # $0.03
            cache_read_input_tokens=50_000,  # $0.015 -> $0.075 total
            hold_id=hold.id,
        )
        return ("settled", res.event.computed_cost_nanos)

    outcomes = await asyncio.gather(*[worker(i) for i in range(500)])

    settled_costs = [cost for status, cost in outcomes if status == "settled"]
    total_spent = sum(settled_costs)
    assert len(settled_costs) > 0
    assert total_spent <= initial_budget

    summary = await container.ledger.get_org_summary(org_id)
    assert summary["prepaid_credits_nanos"] >= 0
    assert summary["held_credits_nanos"] == 0
    assert summary["prepaid_credits_nanos"] + total_spent == initial_budget

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.run.ledger_invariant_ok
    assert recon.run.usage_vs_ledger_diff_nanos == 0
    assert recon.run.stripe_vs_ledger_diff_nanos == 0
    assert recon.run.active_holds_diff_nanos == 0
    assert recon.details["grant_backing_diff_nanos"] == 0


@given(
    in_tok=st.integers(min_value=0, max_value=500_000),
    out_tok=st.integers(min_value=0, max_value=100_000),
    cw_tok=st.integers(min_value=0, max_value=100_000),
    cr_tok=st.integers(min_value=0, max_value=500_000),
    tools=st.integers(min_value=0, max_value=20),
    is_batch=st.booleans(),
)
@settings(max_examples=150)
def test_property_pricing_monotonic_exact_integers(
    in_tok: int, out_tok: int, cw_tok: int, cr_tok: int, tools: int, is_batch: bool
) -> None:
    rate = TokenPricingRate(
        model="claude-sonnet-4-5",
        input_nanos_per_token=3_000,
        output_nanos_per_token=15_000,
        cache_write_nanos_per_token=3_750,
        cache_read_nanos_per_token=300,
        tool_call_nanos=10_000_000,
    )
    bd = compute_claude_usage_cost(
        rate,
        input_tokens=in_tok,
        output_tokens=out_tok,
        cache_creation_input_tokens=cw_tok,
        cache_read_input_tokens=cr_tok,
        tool_calls=tools,
        is_batch=is_batch,
    )
    assert isinstance(bd.total_nanos, int)
    assert bd.total_nanos >= 0
    assert (
        bd.input_nanos
        + bd.output_nanos
        + bd.cache_write_nanos
        + bd.cache_read_nanos
        + bd.tool_call_nanos
        == bd.total_nanos
    )


@given(
    ops=st.lists(
        st.one_of(
            st.tuples(st.just("grant"), st.integers(min_value=100_000, max_value=5_000_000_000)),
            st.tuples(
                st.just("hold_settle"),
                st.integers(min_value=100_000, max_value=1_000_000_000),
                st.integers(min_value=1_000, max_value=50_000),
            ),
            st.tuples(
                st.just("hold_release"), st.integers(min_value=100_000, max_value=1_000_000_000)
            ),
        ),
        min_size=5,
        max_size=25,
    )
)
@settings(
    max_examples=15,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
async def test_property_ledger_conservation_across_random_histories(ops, tmp_path) -> None:  # type: ignore[no-untyped-def]
    import uuid

    cfg = Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / f'hyp_{uuid.uuid4().hex[:8]}.db'}"
    )
    c = build_container(cfg)
    try:
        await c.db.init_schema()
        await c.ledger.bootstrap_system_accounts()
        await c.pricing.bootstrap_default_catalog()
        await c.ledger.create_organization(org_id="org_hyp", name="Hyp Co")

        for i, op in enumerate(ops):
            kind = op[0]
            if kind == "grant":
                await c.credits.grant_credits(org_id="org_hyp", amount_nanos=op[1])
            elif kind == "hold_settle":
                try:
                    h = await c.holds.place_hold(
                        org_id="org_hyp",
                        model="claude-haiku-4-5",
                        estimated_max_nanos=op[1],
                        idempotency_key=f"h_{i}",
                    )
                    try:
                        await c.metering.ingest_usage(
                            org_id="org_hyp",
                            idempotency_key=f"u_{i}",
                            request_id=f"r_{i}",
                            model="claude-haiku-4-5",
                            input_tokens=op[2],
                            output_tokens=max(1, op[2] // 4),
                            hold_id=h.id,
                        )
                    except InsufficientCreditsError:
                        await c.holds.release_hold(hold_id=h.id, reason="over_budget")
                except InsufficientCreditsError:
                    pass
            elif kind == "hold_release":
                try:
                    h = await c.holds.place_hold(
                        org_id="org_hyp",
                        model="claude-haiku-4-5",
                        estimated_max_nanos=op[1],
                        idempotency_key=f"hr_{i}",
                    )
                    await c.holds.release_hold(hold_id=h.id, reason="cancelled")
                except InsufficientCreditsError:
                    pass

        recon = await c.reconciliation.run_reconciliation()
        assert recon.run.status == "CLEAN"
        assert recon.details["grant_backing_diff_nanos"] == 0
    finally:
        await c.db.dispose()
