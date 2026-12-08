from __future__ import annotations

from dataclasses import dataclass

import httpx
import pytest

from token_ledger_sdk import (
    MeteredAnthropicClient,
    MeteredGeminiClient,
    MeteredOpenAIClient,
    RetryDeadLetterQueue,
    TokenLedgerClient,
    extract_usage,
)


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


def test_extract_usage_prevents_double_charging_across_openai_gemini_ollama_and_anthropic() -> None:
    # 1. OpenAI Chat Completions: prompt_tokens (30k) INCLUDES cached_tokens (20k),
    #    completion_tokens (7k) INCLUDES reasoning_tokens (5k)
    openai_chat_resp = {
        "id": "chatcmpl_123",
        "object": "chat.completion",
        "usage": {
            "prompt_tokens": 30_000,
            "completion_tokens": 7_000,
            "prompt_tokens_details": {"cached_tokens": 20_000},
            "completion_tokens_details": {"reasoning_tokens": 5_000},
        },
    }
    u_oai = extract_usage(openai_chat_resp, elapsed_ms=420)
    assert u_oai.provider == "openai"
    assert u_oai.input_tokens == 10_000
    assert u_oai.cache_read_input_tokens == 20_000
    assert u_oai.output_tokens == 2_000
    assert u_oai.reasoning_tokens == 5_000
    assert u_oai.compute_ms == 420

    # 2. OpenAI Responses API: object="response", input_tokens includes cached_tokens
    openai_resp_api = {
        "id": "resp_456",
        "object": "response",
        "usage": {
            "input_tokens": 15_000,
            "output_tokens": 6_000,
            "input_tokens_details": {"cached_tokens": 5_000},
            "output_tokens_details": {"reasoning_tokens": 4_000},
        },
    }
    u_resp = extract_usage(openai_resp_api)
    assert u_resp.provider == "openai"
    assert u_resp.input_tokens == 10_000
    assert u_resp.cache_read_input_tokens == 5_000
    assert u_resp.output_tokens == 2_000
    assert u_resp.reasoning_tokens == 4_000

    # 3. DeepSeek OpenAI-compatible prompt_cache_hit_tokens
    deepseek_resp = {
        "id": "ds_789",
        "usage": {
            "prompt_tokens": 50_000,
            "prompt_cache_hit_tokens": 40_000,
            "completion_tokens": 3_000,
            "completion_tokens_details": {"reasoning_tokens": 2_000},
        },
    }
    u_ds = extract_usage(deepseek_resp, provider="deepseek-oss")
    assert u_ds.input_tokens == 10_000
    assert u_ds.cache_read_input_tokens == 40_000
    assert u_ds.output_tokens == 1_000
    assert u_ds.reasoning_tokens == 2_000

    # 4. Google Gemini: prompt_token_count includes cached_content_token_count; thoughts_token_count is separate
    gemini_resp = {
        "response_id": "gem_001",
        "usage_metadata": {
            "prompt_token_count": 25_000,
            "cached_content_token_count": 15_000,
            "candidates_token_count": 3_000,
            "thoughts_token_count": 4_000,
        },
    }
    u_gem = extract_usage(gemini_resp)
    assert u_gem.provider == "google"
    assert u_gem.input_tokens == 10_000
    assert u_gem.cache_read_input_tokens == 15_000
    assert u_gem.output_tokens == 3_000
    assert u_gem.reasoning_tokens == 4_000

    # 5. Native Ollama: total_duration in nanoseconds -> compute_ms
    ollama_resp = {
        "model": "llama3.2:3b",
        "prompt_eval_count": 1_200,
        "eval_count": 400,
        "total_duration": 2_500_000_000,
    }
    u_oll = extract_usage(ollama_resp)
    assert u_oll.provider == "ollama-local"
    assert u_oll.input_tokens == 1_200
    assert u_oll.output_tokens == 400
    assert u_oll.compute_ms == 2_500


async def test_metered_openai_and_vllm_streaming_and_responses_end_to_end(
    api_client: httpx.AsyncClient,
) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_oai", "name": "OpenAI & vLLM Labs"})
    await api_client.post("/v1/orgs/org_oai/credits", json={"amount_usd": "10.00"})

    captured_stream_kwargs: list[dict[str, object]] = []

    class _FakeChatCompletions:
        async def create(self, **kwargs):  # type: ignore[no-untyped-def]
            if kwargs.get("stream"):
                captured_stream_kwargs.append(kwargs)

                async def _gen():  # type: ignore[no-untyped-def]
                    yield {"id": "cmpl_vllm_stream_1", "choices": [{"delta": {"content": "Hello"}}]}
                    yield {
                        "id": "cmpl_vllm_stream_1",
                        "choices": [],
                        "usage": {
                            "prompt_tokens": 20_000,
                            "completion_tokens": 2_000,
                            "prompt_tokens_details": {"cached_tokens": 10_000},
                        },
                    }

                return _gen()

            return {
                "id": "chatcmpl_o4_test",
                "usage": {
                    "prompt_tokens": 30_000,
                    "completion_tokens": 7_000,
                    "prompt_tokens_details": {"cached_tokens": 20_000},
                    "completion_tokens_details": {"reasoning_tokens": 5_000},
                },
            }

    class _FakeResponsesAPI:
        async def create(self, **_kwargs):  # type: ignore[no-untyped-def]
            return {
                "id": "resp_gpt41_01",
                "object": "response",
                "usage": {
                    "input_tokens": 15_000,
                    "output_tokens": 1_000,
                    "input_tokens_details": {"cached_tokens": 10_000},
                },
            }

    class _FakeOpenAI:
        def __init__(self) -> None:
            self.chat = type("_Chat", (), {"completions": _FakeChatCompletions()})()
            self.responses = _FakeResponsesAPI()

    ledger = TokenLedgerClient(http_client=api_client)
    oai = MeteredOpenAIClient(_FakeOpenAI(), ledger=ledger, org_id="org_oai")

    # 1. Auto-estimated hold (no estimated_max_usd passed!) + non-double-charged o4-mini settlement
    resp, settlement = await oai.chat_completions_create(
        model="o4-mini",
        estimated_input_tokens=30_000,
        max_completion_tokens=8_000,
        messages=[{"role": "user", "content": "Prove ledger conservation"}],
    )
    assert resp["id"] == "chatcmpl_o4_test"
    assert settlement is not None
    # 10k uncached ($0.011) + 20k cached ($0.0055) + 2k visible out ($0.0088) + 5k reasoning ($0.022) = $0.047300
    assert settlement["computed_cost_usd"] == "0.047300"

    # 2. OpenAI-compatible vLLM OSS streaming (`stream_options={"include_usage": True}` injected)
    vllm = MeteredOpenAIClient(
        _FakeOpenAI(),
        ledger=ledger,
        org_id="org_oai",
        provider="meta-oss",
        deployment="vllm-k8s-prod",
    )
    chunks = []
    async with vllm.chat_completions_stream(
        model="meta-llama/llama-3.3-70b-instruct",
        estimated_input_tokens=20_000,
        max_tokens=4_000,
        messages=[{"role": "user", "content": "Stream from vLLM"}],
    ) as stream:
        async for ch in stream:
            chunks.append(ch)

    assert len(chunks) == 2
    assert captured_stream_kwargs[0]["stream_options"] == {"include_usage": True}
    assert stream.settlement is not None
    # 10k uncached * $0.60/M ($0.0060) + 10k cached * $0.12/M ($0.0012) + 2k out * $0.60/M ($0.0012) = $0.008400
    assert stream.settlement["computed_cost_usd"] == "0.008400"
    assert stream.settlement["deployment"] == "vllm-k8s-prod"

    # 3. OpenAI Responses API (`gpt-4.1`: 5k uncached * $2/M = $0.01 + 10k cached * $0.50/M = $0.005 + 1k out * $8/M = $0.008 -> $0.023000)
    r_resp, r_settle = await oai.responses_create(
        model="gpt-4.1",
        estimated_input_tokens=20_000,
        max_output_tokens=2_000,
        input="Hello Responses API",
    )
    assert r_resp["id"] == "resp_gpt41_01"
    assert r_settle is not None
    assert r_settle["computed_cost_usd"] == "0.023000"

    # 4. Mid-stream exception releases hold cleanly
    with pytest.raises(RuntimeError, match="vllm_worker_preempted"):
        async with vllm.chat_completions_stream(
            model="meta-llama/llama-3.3-70b-instruct",
            estimated_max_usd="0.50",
            messages=[{"role": "user", "content": "Preempt"}],
        ):
            raise RuntimeError("vllm_worker_preempted")

    org_summary = (await api_client.get("/v1/orgs/org_oai/summary")).json()
    assert org_summary["held_credits_usd"] == "0.000000"


async def test_metered_gemini_client_and_custom_oss_gpu_meter_inference(
    api_client: httpx.AsyncClient,
) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_oss_gem", "name": "Gemini & OSS GPU Co"})
    await api_client.post("/v1/orgs/org_oss_gem/credits", json={"amount_usd": "5.00"})

    class _FakeGeminiModels:
        async def generate_content(self, **_kwargs):  # type: ignore[no-untyped-def]
            return {
                "response_id": "gem_25_001",
                "usage_metadata": {
                    "prompt_token_count": 30_000,
                    "cached_content_token_count": 20_000,
                    "candidates_token_count": 1_000,
                    "thoughts_token_count": 2_000,
                },
            }

        async def generate_content_stream(self, **_kwargs):  # type: ignore[no-untyped-def]
            async def _gen():  # type: ignore[no-untyped-def]
                yield {"text": "Thinking..."}
                yield {
                    "response_id": "gem_25_stream_01",
                    "usage_metadata": {
                        "prompt_token_count": 10_000,
                        "cached_content_token_count": 0,
                        "candidates_token_count": 1_000,
                        "thoughts_token_count": 1_000,
                    },
                }

            return _gen()

    class _FakeGeminiClient:
        def __init__(self) -> None:
            self.aio = type("_Aio", (), {"models": _FakeGeminiModels()})()

    ledger = TokenLedgerClient(http_client=api_client)
    gem = MeteredGeminiClient(
        _FakeGeminiClient(), ledger=ledger, org_id="org_oss_gem", deployment="vertex-us-central1"
    )

    _, gem_settle = await gem.generate_content(
        model="gemini-2.5-pro",
        estimated_input_tokens=30_000,
        max_output_tokens=4_000,
        contents="Analyze financial invariants",
    )
    assert gem_settle is not None
    # 10k uncached * 1,250 nanos ($0.012500) + 20k cached * 313 nanos ($0.006260) + 3k out/thoughts * 10,000 nanos ($0.030000) = $0.048760
    assert gem_settle["computed_cost_usd"] == "0.048760"

    async with gem.generate_content_stream(
        model="gemini-2.5-pro",
        estimated_max_usd="0.20",
        contents="Stream Gemini",
    ) as gstream:
        streamed = [c async for c in gstream]
    assert len(streamed) == 2
    assert gstream.settlement is not None
    # 10k * $1.25/M ($0.0125) + 2k * $10/M ($0.020) = $0.032500
    assert gstream.settlement["computed_cost_usd"] == "0.032500"

    # Generic custom OSS GPU runtime (`meter_inference` with PER_SECOND H100 billing)
    async with ledger.meter_inference(
        org_id="org_oss_gem",
        model="oss/llama-3.3-70b-vllm-h100",
        deployment="runpod-h100-sxm",
        estimated_compute_ms=10_000,  # reserves $0.010000
    ) as inf:
        assert inf.hold_id is not None
        inf.record_usage(input_tokens=2_048, output_tokens=512, compute_ms=3_500)

    assert inf.settlement is not None
    assert inf.settlement["computed_cost_usd"] == "0.003500"

    # Generic zero-cost local Ollama telemetry (`use_hold` auto-detects False when no hold budget is passed)
    async with ledger.meter_inference(
        org_id="org_oss_gem",
        model="ollama/llama-3.2-3b",
        deployment="laptop-ollama",
    ) as local_inf:
        assert local_inf.hold_id is None
        local_inf.record_response(
            {
                "prompt_eval_count": 800,
                "eval_count": 300,
                "total_duration": 950_000_000,
            }
        )
    assert local_inf.settlement is not None
    assert local_inf.settlement["computed_cost_nanos"] == 0

    finops = await ledger.get_usage_summary(org_id="org_oss_gem")
    assert finops["totals"]["event_count"] == 4
    # $0.048760 + $0.032500 + $0.003500 + $0.000000 = $0.084760
    assert finops["totals"]["total_cost_usd"] == "0.084760"

    recon = (await api_client.post("/v1/reconciliation/run")).json()
    assert recon["status"] == "CLEAN"
