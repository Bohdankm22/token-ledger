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


async def test_durable_dlq_persists_across_restart_and_streaming_client(
    api_client: httpx.AsyncClient,
    tmp_path,  # type: ignore[no-untyped-def]
) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_stream", "name": "Stream Corp"})
    await api_client.post("/v1/orgs/org_stream/credits", json={"amount_usd": "10.00"})

    # 1. Durable JSONL DLQ survives restart
    dlq_file = tmp_path / "dlq" / "events.jsonl"
    dlq1 = RetryDeadLetterQueue(max_attempts=2, base_backoff_seconds=0.001, storage_path=dlq_file)

    async def fail_once(_p: dict) -> dict:
        raise ConnectionError("ledger_down")

    await dlq1.send_with_retry(
        idempotency_key="persist_k1",
        payload={"idempotency_key": "persist_k1", "value": 42},
        sender=fail_once,
    )
    assert dlq_file.exists()

    # Simulate process restart by constructing a new RetryDeadLetterQueue on same storage_path
    dlq2 = RetryDeadLetterQueue(storage_path=dlq_file)
    assert len(dlq2.dead_letters) == 1
    assert dlq2.dead_letters[0].idempotency_key == "persist_k1"
    replayed: list[str] = []

    async def ok_sender(p: dict) -> dict:
        replayed.append(p["idempotency_key"])
        return {"ok": True}

    assert await dlq2.replay_all(ok_sender) == 1
    assert len(RetryDeadLetterQueue(storage_path=dlq_file).dead_letters) == 0
    assert replayed == ["persist_k1"]

    # 2. Streaming context manager: happy path + upstream error auto-release
    class _FakeStreamCtx:
        def __init__(self, fail_midstream: bool = False) -> None:
            self.fail_midstream = fail_midstream

        async def __aenter__(self):  # type: ignore[no-untyped-def]
            return self

        async def __aexit__(self, *_args):  # type: ignore[no-untyped-def]
            return None

        async def get_final_message(self) -> _FakeResponse:
            return _FakeResponse(
                id="msg_stream_001",
                usage=_FakeUsage(input_tokens=10_000, output_tokens=2_000),
            )

    class _FakeStreamMessages:
        def stream(self, **_kwargs):  # type: ignore[no-untyped-def]
            return _FakeStreamCtx()

    class _FakeStreamAnthropic:
        def __init__(self) -> None:
            self.messages = _FakeStreamMessages()

    async with TokenLedgerClient(http_client=api_client) as ledger_client:
        metered = MeteredAnthropicClient(
            _FakeStreamAnthropic(), ledger=ledger_client, org_id="org_stream"
        )
        async with metered.messages_stream(
            model="claude-sonnet-4-5",
            estimated_max_usd="1.00",
            messages=[{"role": "user", "content": "stream me"}],
        ) as stream:
            assert stream.hold_id is not None

        assert stream.settlement is not None
        assert stream.settlement["computed_cost_usd"] == "0.060000"

        # Stream raises mid-way -> hold released cleanly & original exception propagates
        with pytest.raises(RuntimeError, match="client_aborted_stream"):
            async with metered.messages_stream(
                model="claude-sonnet-4-5",
                estimated_max_usd="1.00",
                messages=[{"role": "user", "content": "abort"}],
            ):
                raise RuntimeError("client_aborted_stream")

    summary = (await api_client.get("/v1/orgs/org_stream/summary")).json()
    assert summary["held_credits_usd"] == "0.000000"
    assert summary["prepaid_credits_usd"] == "9.940000"


async def test_release_hold_network_failure_does_not_mask_upstream_llm_error(
    api_client: httpx.AsyncClient,
) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_mask", "name": "Mask Co"})
    await api_client.post("/v1/orgs/org_mask/credits", json={"amount_usd": "10.00"})

    class _BrokenReleaseLedger(TokenLedgerClient):
        async def release_hold(self, hold_id: str, reason: str = "", *, org_id: str | None = None):  # type: ignore[override]
            raise ConnectionError("ledger_unreachable_on_release")

    dlq = RetryDeadLetterQueue(max_attempts=2, base_backoff_seconds=0.001)
    ledger = _BrokenReleaseLedger(http_client=api_client)
    metered = MeteredAnthropicClient(
        _FakeAnthropic(should_fail=True), ledger=ledger, org_id="org_mask", dlq=dlq
    )

    # Caller MUST still receive the original Anthropic upstream error, NOT ConnectionError
    with pytest.raises(RuntimeError, match="anthropic_upstream_529_overloaded"):
        await metered.messages_create(
            model="claude-sonnet-4-5",
            estimated_max_usd="1.00",
            messages=[{"role": "user", "content": "fail"}],
        )
    # Failed release_hold was captured safely in the DLQ
    assert len(dlq.dead_letters) == 1
    assert dlq.dead_letters[0].operation == "release_hold"
