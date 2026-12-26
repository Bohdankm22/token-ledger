"""Day 14 tests: pluggable HoldAdmissionBackend, sub-ms quota tranche leasing & Redis Lua adapter."""

from __future__ import annotations

import asyncio
import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from token_ledger.admission_backend import (
    InMemoryRedisLuaEmulator,
    QuotaTrancheLeaseBackend,
    RedisLuaHoldAdmissionBackend,
    is_leased_hold_id,
)
from token_ledger.api import LedgerContainer, create_app
from token_ledger.config import Settings
from token_ledger.errors import InsufficientCreditsError, OrganizationFrozenError
from token_ledger.holds_service import HoldsService
from token_ledger.ledger_service import org_held_account, org_prepaid_account
from token_ledger.metering_service import MeteringService
from token_ledger.money import usd_to_nanos
from token_ledger.stripe_service import StripeService, sign_stripe_payload
from token_ledger_sdk import TokenLedgerClient


def _wire_leased_services(
    container: LedgerContainer,
    backend: QuotaTrancheLeaseBackend | RedisLuaHoldAdmissionBackend,
) -> tuple[HoldsService, MeteringService, StripeService]:
    holds = HoldsService(
        container.db,
        container.ledger,
        container.credits,
        default_ttl_seconds=60,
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
    stripe = StripeService(
        container.db,
        container.ledger,
        webhook_secret="whsec_test_secret",
        webhooks=container.webhooks,
        admission_backend=backend,
    )

    async def _on_freeze(oid: str, frozen: bool) -> None:
        if frozen:
            await backend.revoke_org_leases(oid, reason="org_frozen", mark_frozen=True)
        else:
            await backend.unfreeze_org(oid)

    container.ledger.register_freeze_listener(_on_freeze)
    return holds, metering, stripe


async def test_quota_tranche_leasing_sub_ms_latency_bounded_budget_and_reconciliation(
    container: LedgerContainer,
) -> None:
    backend = QuotaTrancheLeaseBackend(
        tranche_size_nanos=usd_to_nanos("1.00"),
        lease_ttl_seconds=60,
        max_local_hold_nanos=usd_to_nanos("0.25"),
    )
    holds, metering, _ = _wire_leased_services(container, backend)

    org_id = "org_whale_lease"
    await container.ledger.create_organization(org_id=org_id, name="Whale Lease Org")
    await container.credits.grant_credits(
        org_id=org_id,
        amount_nanos=usd_to_nanos("3.00"),
        grant_type="PREPAID",
        idempotency_key="grant_whale_lease",
    )

    # 1. Request #1 leases a single $1.00 tranche from DB; requests #2..#200 authorize purely in memory
    first_hold = await holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.005"),
        idempotency_key="whale_h_0",
    )
    assert is_leased_hold_id(first_hold.id)
    assert first_hold.held_nanos == usd_to_nanos("0.005")

    hot_holds = [first_hold]
    latencies_ms: list[float] = []
    for i in range(1, 200):
        t_start = time.perf_counter_ns()
        h = await holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.005"),
            idempotency_key=f"whale_h_{i}",
        )
        latencies_ms.append((time.perf_counter_ns() - t_start) / 1_000_000.0)
        assert is_leased_hold_id(h.id)
        hot_holds.append(h)

    latencies_ms.sort()
    p99_ms = latencies_ms[int(len(latencies_ms) * 0.99)]
    assert p99_ms < 1.0, f"Expected sub-millisecond p99 local hold latency, got {p99_ms:.4f} ms"

    stats = await backend.get_stats(org_id=org_id)
    metrics = stats["metrics"]
    assert isinstance(metrics, dict)
    assert metrics["tranche_refills"] == 1
    assert metrics["local_authorizations"] == 200
    assert metrics["db_fallbacks"] == 0

    # 2. Idempotent replay returns exact same local sub-hold without double deduction
    replay = await holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.005"),
        idempotency_key="whale_h_0",
    )
    assert replay.id == first_hold.id

    # 3. Local release returns headroom immediately with 0 DB writes
    rel = await holds.release_hold(hold_id=hot_holds[-1].id, reason="client_abort")
    assert rel.status == "RELEASED"

    # 4. Settle holds (under-estimate surplus, zero-cost, and overage exceeding sub-hold!)
    # gpt-4.1: 500 input ($0.001) + 125 output ($0.001) = $0.002 (< $0.005 hold -> $0.003 surplus stays in tranche!)
    for idx in range(5):
        res = await metering.ingest_usage(
            org_id=org_id,
            idempotency_key=f"whale_settle_{idx}",
            request_id=f"req_w_{idx}",
            model="gpt-4.1",
            provider="openai",
            input_tokens=500,
            output_tokens=125,
            hold_id=hot_holds[idx].id,
        )
        assert res.event.computed_cost_nanos == usd_to_nanos("0.002")

    # Overage settlement: $0.008 actual cost > $0.005 sub-hold -> draws $0.005 from backing + $0.003 from prepaid!
    overage_res = await metering.ingest_usage(
        org_id=org_id,
        idempotency_key="whale_settle_overage",
        request_id="req_w_overage",
        model="gpt-4.1",
        provider="openai",
        input_tokens=2000,
        output_tokens=500,
        hold_id=hot_holds[5].id,
    )
    assert overage_res.event.computed_cost_nanos == usd_to_nanos("0.008")

    # Release the remaining 193 active local holds and verify 6-assertion reconciliation is CLEAN
    for h in hot_holds[6:199]:
        await holds.release_hold(hold_id=h.id, reason="done")

    recon_mid = await container.reconciliation.run_reconciliation()
    assert recon_mid.run.status == "CLEAN"
    assert recon_mid.run.active_holds_diff_nanos == 0
    assert recon_mid.run.grant_backing_diff_nanos == 0

    # 5. Large hold (> max_local_hold_nanos) cleanly falls back to DB ACID path
    big_hold = await holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.50"),
        idempotency_key="whale_big_hold",
    )
    assert not is_leased_hold_id(big_hold.id)
    await holds.release_hold(hold_id=big_hold.id, reason="release_big")

    # 6. Bounded concurrency storm: 80 concurrent $0.05 holds ($4.00 demanded) against <$3.00 remaining
    async def _attempt(idx: int) -> str:
        try:
            await holds.place_hold(
                org_id=org_id,
                model="gpt-4.1",
                estimated_max_nanos=usd_to_nanos("0.05"),
                idempotency_key=f"storm_h_{idx}",
            )
            return "ok"
        except InsufficientCreditsError:
            return "rejected"

    outcomes = await asyncio.gather(*[_attempt(i) for i in range(80)])
    # Remaining balance is $3.00 - (5 * $0.002 + $0.008) = $2.982 -> at most 59 holds of $0.05 ($2.95)
    assert outcomes.count("ok") == 59
    assert outcomes.count("rejected") == 21

    # Sweep all expired local holds & backing leases in the future -> 100% funds returned to prepaid
    swept = await holds.sweep_expired_holds(as_of=datetime.now(UTC) + timedelta(minutes=5))
    assert len(swept) >= 59
    assert await container.ledger.get_account_balance(org_held_account(org_id)) == 0
    assert await container.ledger.get_account_balance(org_prepaid_account(org_id)) == (
        usd_to_nanos("3.00") - usd_to_nanos("0.018")
    )

    recon_final = await container.reconciliation.run_reconciliation()
    assert recon_final.run.status == "CLEAN"


async def test_instant_lease_revocation_on_stripe_dispute_and_in_flight_settlement(
    container: LedgerContainer,
) -> None:
    backend = QuotaTrancheLeaseBackend(
        tranche_size_nanos=usd_to_nanos("1.00"),
        lease_ttl_seconds=60,
        max_local_hold_nanos=usd_to_nanos("0.25"),
    )
    holds, metering, stripe = _wire_leased_services(container, backend)

    org_id = "org_dispute_lease"
    await container.ledger.create_organization(org_id=org_id, name="Dispute Lease Org")

    # Fund $10.00 via signed Stripe invoice.paid webhook
    pay_body = json.dumps(
        {
            "id": "evt_pay_lease_1",
            "type": "invoice.paid",
            "data": {
                "object": {
                    "id": "in_lease_1",
                    "amount_paid": 1000,
                    "metadata": {"org_id": org_id},
                }
            },
        }
    ).encode()
    await stripe.process_webhook(
        raw_body=pay_body,
        signature_header=sign_stripe_payload(pay_body, "whsec_test_secret"),
    )

    # Authorize 2 in-flight local sub-holds ($0.02 each = $0.04 committed, $0.96 unencumbered)
    h1 = await holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.02"),
        idempotency_key="disp_h1",
    )
    h2 = await holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.02"),
        idempotency_key="disp_h2",
    )
    assert await container.ledger.get_account_balance(org_held_account(org_id)) == usd_to_nanos(
        "1.00"
    )

    # Stripe charge.dispute.created arrives -> org freezes AND unencumbered $0.96 returns immediately!
    dispute_body = json.dumps(
        {
            "id": "evt_disp_lease_1",
            "type": "charge.dispute.created",
            "data": {
                "object": {
                    "id": "dp_lease_1",
                    "amount": 1000,
                    "metadata": {"org_id": org_id, "auto_freeze": "true"},
                }
            },
        }
    ).encode()
    await stripe.process_webhook(
        raw_body=dispute_body,
        signature_header=sign_stripe_payload(dispute_body, "whsec_test_secret"),
    )

    # 1. New hot-path holds are INSTANTLY rejected with 403 OrganizationFrozenError
    with pytest.raises(OrganizationFrozenError):
        await holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.01"),
            idempotency_key="disp_h3_blocked",
        )

    # 2. Unencumbered $0.96 already returned to prepaid_credits; ONLY $0.04 in-flight stays held!
    assert await container.ledger.get_account_balance(org_held_account(org_id)) == usd_to_nanos(
        "0.04"
    )
    assert await container.ledger.get_account_balance(org_prepaid_account(org_id)) == usd_to_nanos(
        "9.96"
    )
    assert (await container.reconciliation.run_reconciliation()).run.status == "CLEAN"

    # 3. Already-authorized in-flight sub-holds STILL settle cleanly ($0.01 each = $0.02 total)
    #    and unused $0.02 surplus auto-drains back to prepaid_credits once committed hits 0!
    for idx, h in enumerate((h1, h2), start=1):
        res = await metering.ingest_usage(
            org_id=org_id,
            idempotency_key=f"disp_settle_{idx}",
            request_id=f"req_disp_{idx}",
            model="gpt-4.1",
            provider="openai",
            input_tokens=1000,
            output_tokens=1000,  # $0.002 + $0.008 = $0.010
            hold_id=h.id,
        )
        assert res.event.computed_cost_nanos == usd_to_nanos("0.01")

    assert await container.ledger.get_account_balance(org_held_account(org_id)) == 0
    assert await container.ledger.get_account_balance(org_prepaid_account(org_id)) == usd_to_nanos(
        "9.98"
    )
    assert (await container.reconciliation.run_reconciliation()).run.status == "CLEAN"

    # 4. Stripe dispute won -> unfreezes org and allows fresh leased holds again
    won_body = json.dumps(
        {
            "id": "evt_won_lease_1",
            "type": "charge.dispute.won",
            "data": {
                "object": {
                    "id": "dp_lease_1",
                    "amount": 1000,
                    "metadata": {"org_id": org_id},
                }
            },
        }
    ).encode()
    await stripe.process_webhook(
        raw_body=won_body,
        signature_header=sign_stripe_payload(won_body, "whsec_test_secret"),
    )
    h4 = await holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.01"),
        idempotency_key="disp_h4_after_win",
    )
    assert is_leased_hold_id(h4.id)
    assert (await container.reconciliation.run_reconciliation()).run.status == "CLEAN"


async def test_redis_lua_admission_backend_atomic_acquire_release_settle_and_revoke(
    container: LedgerContainer,
) -> None:
    redis_emu = InMemoryRedisLuaEmulator()
    backend = RedisLuaHoldAdmissionBackend(
        redis_emu,
        tranche_size_nanos=usd_to_nanos("1.00"),
        lease_ttl_seconds=60,
        max_local_hold_nanos=usd_to_nanos("0.25"),
    )
    holds, metering, _ = _wire_leased_services(container, backend)

    org_id = "org_redis_lua"
    await container.ledger.create_organization(org_id=org_id, name="Redis Lua Org")
    await container.credits.grant_credits(
        org_id=org_id,
        amount_nanos=usd_to_nanos("5.00"),
        grant_type="PREPAID",
        idempotency_key="grant_redis_lua",
    )

    h1 = await holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.01"),
        idempotency_key="rlua_h1",
    )
    h2 = await holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.01"),
        idempotency_key="rlua_h2",
    )
    assert is_leased_hold_id(h1.id)
    assert is_leased_hold_id(h2.id)

    # Atomic Lua idempotent replay
    h1_replay = await holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.01"),
        idempotency_key="rlua_h1",
    )
    assert h1_replay.id == h1.id

    # Atomic Lua release
    rel = await holds.release_hold(hold_id=h2.id, reason="client_cancel")
    assert rel.status == "RELEASED"

    # Freeze org via LedgerService -> triggers instant REDIS_LUA_REVOKE_ORG + unencumbered DB shrink!
    await container.ledger.set_organization_frozen(org_id=org_id, is_frozen=True)
    with pytest.raises(OrganizationFrozenError):
        await holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.01"),
            idempotency_key="rlua_blocked",
        )
    # Only h1 ($0.01) stays held; $0.99 unencumbered returned to prepaid_credits
    assert await container.ledger.get_account_balance(org_held_account(org_id)) == usd_to_nanos(
        "0.01"
    )

    # Settle in-flight h1 for $0.002 -> leftover $0.008 surplus returns automatically via Redis Lua!
    await metering.ingest_usage(
        org_id=org_id,
        idempotency_key="rlua_settle_1",
        request_id="req_rlua_1",
        model="gpt-4.1",
        provider="openai",
        input_tokens=500,
        output_tokens=125,
        hold_id=h1.id,
    )
    assert await container.ledger.get_account_balance(org_held_account(org_id)) == 0
    assert await container.ledger.get_account_balance(org_prepaid_account(org_id)) == (
        usd_to_nanos("5.00") - usd_to_nanos("0.002")
    )
    assert (await container.reconciliation.run_reconciliation()).run.status == "CLEAN"


async def test_quota_lease_http_api_admin_endpoints_and_rbac(tmp_path: Path) -> None:
    cfg = Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'lease_api.db'}",
        stripe_webhook_secret="whsec_test_secret",
        hold_admission_backend="quota_lease",
        quota_lease_tranche_nanos=usd_to_nanos("1.00"),
        quota_lease_ttl_seconds=60,
        quota_lease_max_hold_nanos=usd_to_nanos("0.25"),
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
            await sdk.create_org(org_id="org_api_lease", name="API Lease Org")
            r_grant = await client.post(
                "/v1/orgs/org_api_lease/credits",
                json={"amount_usd": "5.00", "grant_type": "PREPAID", "idempotency_key": "api_l_g1"},
            )
            assert r_grant.status_code == 201

            holds_out = []
            for i in range(5):
                h = await sdk.place_hold(
                    org_id="org_api_lease",
                    model="gpt-4.1",
                    estimated_max_usd="0.01",
                    idempotency_key=f"api_lh_{i}",
                )
                assert is_leased_hold_id(h["hold_id"])
                holds_out.append(h)

            stats = await sdk.get_admission_leases(org_id="org_api_lease")
            assert stats["backend"] == "quota_lease"
            assert stats["metrics"]["tranche_refills"] == 1
            assert stats["metrics"]["local_authorizations"] == 5

            # Settle 2 and release 1
            for i in (0, 1):
                await sdk.ingest_usage(
                    {
                        "org_id": "org_api_lease",
                        "idempotency_key": f"api_lu_{i}",
                        "request_id": f"req_api_l_{i}",
                        "model": "gpt-4.1",
                        "provider": "openai",
                        "input_tokens": 500,
                        "output_tokens": 125,
                        "hold_id": holds_out[i]["hold_id"],
                    }
                )
            await sdk.release_hold(holds_out[2]["hold_id"], org_id="org_api_lease")

            # Admin manual revoke returns unencumbered $0.976 while preserving 2 in-flight holds ($0.02)
            rev = await sdk.revoke_admission_leases("org_api_lease", reason="ops_drain")
            assert rev["revoked_leases"] == 1
            assert rev["in_flight_preserved_nanos"] == usd_to_nanos("0.02")
            assert rev["released_unencumbered_nanos"] == (
                usd_to_nanos("1.00") - usd_to_nanos("0.004") - usd_to_nanos("0.02")
            )

            # Freeze via /v1/orgs/{id}/freeze blocks new leased holds with 403
            await sdk.freeze_org(org_id="org_api_lease", is_frozen=True, reason="fraud_check")
            r_blocked = await client.post(
                "/v1/holds",
                json={
                    "org_id": "org_api_lease",
                    "model": "gpt-4.1",
                    "estimated_max_usd": "0.01",
                    "idempotency_key": "api_lh_blocked",
                },
            )
            assert r_blocked.status_code == 403
            assert r_blocked.json()["error"] == "organization_frozen"

            recon = (await client.post("/v1/reconciliation/run")).json()
            assert recon["status"] == "CLEAN"

            # Tenant-scoped key gets 403 on admin admission endpoints
            issued = await sdk.create_api_key(
                name="Tenant Key",
                org_id="org_api_lease",
                scopes=["org:read"],
            )
            t_headers = {"X-API-Key": issued["api_key"]}
            assert (
                await client.get("/v1/admin/admission/leases", headers=t_headers)
            ).status_code == 403
            assert (
                await client.post(
                    "/v1/admin/admission/leases/org_api_lease/revoke", headers=t_headers
                )
            ).status_code == 403
    finally:
        await c.db.dispose()
