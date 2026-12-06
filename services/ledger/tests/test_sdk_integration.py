from __future__ import annotations

from dataclasses import dataclass

import httpx
import pytest

from token_ledger_sdk import MeteredAnthropicClient, RetryDeadLetterQueue, TokenLedgerClient


@dataclass
class _FakeUsage:
    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: int = 0
    cache_read_input_tokens: int = 0


@dataclass
class _FakeResponse:
    id: str
    usage: _FakeUsage


class _FakeMessages:
    def __init__(self, should_fail: bool = False) -> None:
        self.should_fail = should_fail

    async def create(self, **kwargs):  # type: ignore[no-untyped-def]
        if self.should_fail:
            raise RuntimeError("anthropic_upstream_529_overloaded")
        return _FakeResponse(
            id="msg_fake_001",
            usage=_FakeUsage(
                input_tokens=10_000,
                output_tokens=2_000,
                cache_read_input_tokens=50_000,
            ),
        )


class _FakeAnthropic:
    def __init__(self, should_fail: bool = False) -> None:
        self.messages = _FakeMessages(should_fail=should_fail)


async def test_metered_anthropic_client_end_to_end_and_error_release(
    api_client: httpx.AsyncClient,
) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_sdk", "name": "SDK Corp"})
    await api_client.post("/v1/orgs/org_sdk/credits", json={"amount_usd": "10.00"})

    ledger_client = TokenLedgerClient(http_client=api_client)
    metered = MeteredAnthropicClient(_FakeAnthropic(), ledger=ledger_client, org_id="org_sdk")

    resp, settlement = await metered.messages_create(
        model="claude-sonnet-4-5",
        estimated_max_usd="1.00",
        max_tokens=1024,
        messages=[{"role": "user", "content": "hi"}],
    )
    assert resp.id == "msg_fake_001"
    assert settlement is not None
    # 10k in ($0.03) + 2k out ($0.03) + 50k cache_read ($0.015) = $0.075
    assert settlement["computed_cost_usd"] == "0.075000"

    # Upstream failure -> hold automatically released, zero funds stranded
    failing = MeteredAnthropicClient(
        _FakeAnthropic(should_fail=True), ledger=ledger_client, org_id="org_sdk"
    )
    with pytest.raises(RuntimeError, match="overloaded"):
        await failing.messages_create(
            model="claude-sonnet-4-5",
            estimated_max_usd="2.00",
            messages=[{"role": "user", "content": "boom"}],
        )

    summary = (await api_client.get("/v1/orgs/org_sdk/summary")).json()
    assert summary["held_credits_usd"] == "0.000000"
    assert summary["prepaid_credits_usd"] == "9.925000"


async def test_dlq_captures_and_replays_failed_metering_delivery() -> None:
    dlq = RetryDeadLetterQueue(max_attempts=2, base_backoff_seconds=0.001)
    attempts = 0

    async def flaky_sender(_payload: dict) -> dict:
        nonlocal attempts
        attempts += 1
        raise ConnectionError("network_partition")

    res = await dlq.send_with_retry(
        idempotency_key="k1", payload={"idempotency_key": "k1"}, sender=flaky_sender
    )
    assert res is None
    assert attempts == 2
    assert len(dlq.dead_letters) == 1

    # Network recovers -> replay drains DLQ cleanly
    delivered: list[str] = []

    async def healthy_sender(payload: dict) -> dict:
        delivered.append(payload["idempotency_key"])
        return {"ok": True}

    drained = await dlq.replay_all(healthy_sender)
    assert drained == 1
    assert len(dlq.dead_letters) == 0
    assert delivered == ["k1"]
