from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from token_ledger.api import LedgerContainer
from token_ledger.money import usd_to_nanos


def _build_mock_upstream_app(captured: list[dict[str, Any]]) -> FastAPI:
    upstream = FastAPI()

    @upstream.post("/v1/chat/completions", response_model=None)
    async def mock_chat(request: Request) -> JSONResponse | StreamingResponse:
        body = await request.json()
        captured.append(
            {
                "path": "/v1/chat/completions",
                "auth": request.headers.get("authorization"),
                "body": body,
            }
        )
        mode = request.headers.get("x-mock-behavior") or body.get("mock_behavior") or "ok"
        if mode == "429":
            return JSONResponse(
                status_code=429,
                content={"error": {"message": "Upstream rate limit", "type": "rate_limit_error"}},
            )
        if mode == "503":
            return JSONResponse(
                status_code=503,
                content={"error": {"message": "Upstream GPU saturated"}},
            )

        if body.get("stream") is True:

            async def _sse() -> AsyncIterator[bytes]:
                if mode == "mid_stream_error":
                    yield b'data: {"id":"chatcmpl_err","choices":[{"delta":{"content":"Hi"}}]}\n\n'
                    yield b'data: {"type":"error","error":{"message":"GPU worker crashed"}}\n\n'
                    return

                # Deliberately split an SSE line across two chunks to test boundary reassembly!
                c1 = {
                    "id": "chatcmpl_stream_1",
                    "object": "chat.completion.chunk",
                    "choices": [{"index": 0, "delta": {"content": "Hello "}}],
                }
                c2 = {
                    "id": "chatcmpl_stream_1",
                    "object": "chat.completion.chunk",
                    "choices": [{"index": 0, "delta": {"content": "Gateway!"}}],
                }
                u_chunk = {
                    "id": "chatcmpl_stream_1",
                    "object": "chat.completion.chunk",
                    "choices": [],
                    "usage": {
                        "prompt_tokens": 1000,
                        "completion_tokens": 250,
                        "prompt_tokens_details": {"cached_tokens": 400},
                        "completion_tokens_details": {"reasoning_tokens": 50},
                    },
                }
                raw_1 = f"data: {json.dumps(c1)}\n\n".encode()
                yield raw_1[:18]
                yield raw_1[18:]
                yield f"data: {json.dumps(c2)}\n\n".encode()
                yield f"data: {json.dumps(u_chunk)}\n\n".encode()
                yield b"data: [DONE]\n\n"

            return StreamingResponse(_sse(), media_type="text/event-stream")

        return JSONResponse(
            content={
                "id": "chatcmpl_sync_1",
                "object": "chat.completion",
                "model": body["model"],
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "Non-streaming OK"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 1000,
                    "completion_tokens": 300,
                    "prompt_tokens_details": {"cached_tokens": 400},
                    "completion_tokens_details": {"reasoning_tokens": 100},
                },
            }
        )

    @upstream.post("/v1/responses", response_model=None)
    async def mock_responses(request: Request) -> JSONResponse | StreamingResponse:
        body = await request.json()
        captured.append(
            {
                "path": "/v1/responses",
                "auth": request.headers.get("authorization"),
                "body": body,
            }
        )
        if body.get("stream") is True:

            async def _resp_sse() -> AsyncIterator[bytes]:
                delta_evt = {"type": "response.output_text.delta", "delta": "Reasoned answer"}
                done_evt = {
                    "type": "response.completed",
                    "response": {
                        "id": "resp_stream_42",
                        "object": "response",
                        "usage": {
                            "input_tokens": 600,
                            "input_tokens_details": {"cached_tokens": 200},
                            "output_tokens": 350,
                            "output_tokens_details": {"reasoning_tokens": 150},
                        },
                    },
                }
                yield f"event: response.output_text.delta\ndata: {json.dumps(delta_evt)}\n\n".encode()
                yield f"event: response.completed\ndata: {json.dumps(done_evt)}\n\n".encode()

            return StreamingResponse(_resp_sse(), media_type="text/event-stream")

        return JSONResponse(
            content={
                "id": "resp_sync_42",
                "object": "response",
                "model": body["model"],
                "output_text": "Sync responses output",
                "usage": {
                    "input_tokens": 500,
                    "input_tokens_details": {"cached_tokens": 100},
                    "output_tokens": 200,
                    "output_tokens_details": {"reasoning_tokens": 50},
                },
            }
        )

    @upstream.post("/v1/embeddings")
    async def mock_embeddings(request: Request) -> JSONResponse:
        body = await request.json()
        captured.append(
            {
                "path": "/v1/embeddings",
                "auth": request.headers.get("authorization"),
                "body": body,
            }
        )
        return JSONResponse(
            content={
                "object": "list",
                "data": [{"object": "embedding", "index": 0, "embedding": [0.1, 0.2, 0.3]}],
                "model": body["model"],
                "usage": {"prompt_tokens": 20_000, "total_tokens": 20_000},
            }
        )

    return upstream


@pytest.mark.asyncio
async def test_gateway_non_streaming_chat_responses_embeddings_and_429_release_on_container(
    container: LedgerContainer,
) -> None:
    captured: list[dict[str, Any]] = []
    mock_upstream = _build_mock_upstream_app(captured)
    container.gateway.http_transport = httpx.ASGITransport(app=mock_upstream)
    container.gateway.upstream_base_url = "http://mock-upstream.internal/v1"
    container.gateway.upstream_api_key = "sk-platform-managed-secret"

    org_id = "org_gw_pg"
    await container.ledger.create_organization(org_id=org_id, name="Gateway PG Tenant")
    await container.credits.grant_credits(org_id=org_id, amount_nanos=usd_to_nanos("20.00"))
    issued = await container.auth.create_api_key(name="Gateway Tenant Key", org_id=org_id)
    principal = await container.auth.authenticate_token(issued.plaintext_key)

    # 1. Non-streaming /chat/completions: verifies tenant key is NOT leaked upstream,
    #    disjoint cached/reasoning tokens are settled, and billing headers are attached.
    resp_chat = await container.gateway.proxy_openai_endpoint(
        endpoint="chat/completions",
        principal=principal,
        raw_body=json.dumps(
            {
                "model": "gpt-4.1",
                "messages": [{"role": "user", "content": "Hello via gateway"}],
                "max_tokens": 400,
            }
        ).encode("utf-8"),
        headers={"idempotency-key": "gw_pg_chat_1"},
    )
    assert resp_chat.status_code == 200
    assert captured[-1]["auth"] == "Bearer sk-platform-managed-secret"
    # gpt-4.1: 600 uncached in * 2000 + 400 cached * 500 + 200 out * 8000 + 100 reas * 8000
    # = 1,200,000 + 200,000 + 1,600,000 + 800,000 = 3,800,000 nanos ($0.003800)
    assert resp_chat.headers["X-TokenLedger-Cost-Nanos"] == "3800000"
    assert resp_chat.headers["X-TokenLedger-Cost-Usd"] == "0.003800"

    # 2. Non-streaming /responses with BYOK `X-Upstream-Api-Key` header override
    resp_o4 = await container.gateway.proxy_openai_endpoint(
        endpoint="responses",
        principal=principal,
        raw_body=json.dumps({"model": "o4-mini", "input": "Solve 2+2"}).encode("utf-8"),
        headers={"X-Upstream-Api-Key": "sk-tenant-byok-key", "idempotency-key": "gw_pg_resp_1"},
    )
    assert resp_o4.status_code == 200
    assert captured[-1]["auth"] == "Bearer sk-tenant-byok-key"
    assert int(resp_o4.headers["X-TokenLedger-Cost-Nanos"]) > 0

    # 3. Non-streaming /embeddings (`text-embedding-3-large` @ $0.13/MTok * 20,000 = 2,600,000 nanos)
    resp_emb = await container.gateway.proxy_openai_endpoint(
        endpoint="embeddings",
        principal=principal,
        raw_body=json.dumps(
            {"model": "text-embedding-3-large", "input": "Vectorize financial ledger entries"}
        ).encode("utf-8"),
        headers={"idempotency-key": "gw_pg_emb_1"},
    )
    assert resp_emb.status_code == 200
    assert resp_emb.headers["X-TokenLedger-Cost-Nanos"] == "2600000"

    # 4. Upstream 429 releases the pre-flight hold immediately so held_credits returns to 0
    resp_429 = await container.gateway.proxy_openai_endpoint(
        endpoint="chat/completions",
        principal=principal,
        raw_body=json.dumps(
            {
                "model": "gpt-4.1",
                "mock_behavior": "429",
                "messages": [{"role": "user", "content": "Trigger upstream 429"}],
            }
        ).encode("utf-8"),
        headers={"idempotency-key": "gw_pg_429"},
    )
    assert resp_429.status_code == 429
    assert resp_429.headers["X-TokenLedger-Hold-Released"] == "true"

    summary = await container.ledger.get_org_summary(org_id)
    assert summary["held_credits_nanos"] == 0

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"


@pytest.mark.asyncio
async def test_gateway_sse_streaming_chat_responses_ollama_velocity_rbac_and_error_release(
    api_client: httpx.AsyncClient,
) -> None:
    app_container: LedgerContainer = api_client._transport.app.state.container  # type: ignore[attr-defined]
    captured: list[dict[str, Any]] = []
    mock_upstream = _build_mock_upstream_app(captured)
    app_container.gateway.http_transport = httpx.ASGITransport(app=mock_upstream)
    app_container.gateway.upstream_base_url = "http://mock-upstream.internal/v1"
    app_container.gateway.upstream_api_key = "sk-upstream-live"

    await api_client.post("/v1/orgs", json={"org_id": "org_gw_stream", "name": "Streaming Tenant"})
    await api_client.post("/v1/orgs", json={"org_id": "org_gw_other", "name": "Other Tenant"})
    await api_client.post("/v1/orgs/org_gw_stream/credits", json={"amount_usd": "15.00"})
    await api_client.post(
        "/v1/orgs/org_gw_stream/projects",
        json={"project_id": "proj_cursor", "name": "Cursor IDE Proxy"},
    )

    r_key = await api_client.post(
        "/v1/orgs/org_gw_stream/api-keys",
        json={"name": "Cursor OpenAI-Compatible Key"},
    )
    tenant_key = r_key.json()["api_key"]
    auth_headers = {"Authorization": f"Bearer {tenant_key}"}

    # 1. GET /gateway/v1/models returns OpenAI-compatible model catalog
    r_models = await api_client.get("/gateway/v1/models", headers=auth_headers)
    assert r_models.status_code == 200
    model_ids = {m["id"] for m in r_models.json()["data"]}
    assert {"gpt-4.1", "o4-mini", "text-embedding-3-large", "ollama/llama-3.2-3b"} <= model_ids

    # 2. RBAC & tenant boundary checks on /gateway/v1/*
    r_spoof = await api_client.post(
        "/gateway/v1/chat/completions",
        headers={**auth_headers, "X-TokenLedger-Org-Id": "org_gw_other"},
        json={"model": "gpt-4.1", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert r_spoof.status_code == 403
    assert r_spoof.json()["error"] == "tenant_isolation_violation"

    r_ro_key = await api_client.post(
        "/v1/orgs/org_gw_stream/api-keys",
        json={"name": "Read Only Key", "scopes": ["org:read"]},
    )
    r_ro_denied = await api_client.post(
        "/gateway/v1/chat/completions",
        headers={"Authorization": f"Bearer {r_ro_key.json()['api_key']}"},
        json={"model": "gpt-4.1", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert r_ro_denied.status_code == 403
    assert r_ro_denied.json()["error"] == "insufficient_scope"

    # 3. Streaming SSE `/gateway/v1/chat/completions` (`stream: true`):
    #    auto-injects `stream_options.include_usage = True` and settles exact disjoint tokens!
    sse_chunks: list[str] = []
    async with api_client.stream(
        "POST",
        "/gateway/v1/chat/completions",
        headers={
            **auth_headers,
            "X-TokenLedger-Project-Id": "proj_cursor",
            "X-TokenLedger-End-User-Id": "dev_bohdan",
            "X-TokenLedger-Agent-Run-Id": "cursor_session_1",
        },
        json={
            "model": "gpt-4.1",
            "stream": True,
            "max_tokens": 300,
            "messages": [{"role": "user", "content": "Stream response please"}],
        },
    ) as stream_resp:
        assert stream_resp.status_code == 200
        hold_id_1 = stream_resp.headers["X-TokenLedger-Hold-Id"]
        async for text_piece in stream_resp.aiter_text():
            sse_chunks.append(text_piece)

    assert "[DONE]" in "".join(sse_chunks)
    assert captured[-1]["body"]["stream_options"]["include_usage"] is True

    r_events = await api_client.get(
        "/v1/usage/events",
        params={"org_id": "org_gw_stream", "project_id": "proj_cursor"},
    )
    events = r_events.json()["events"]
    assert len(events) == 1
    assert events[0]["hold_id"] == hold_id_1
    assert events[0]["end_user_id"] == "dev_bohdan"
    assert events[0]["agent_run_id"] == "cursor_session_1"
    # 1000 prompt - 400 cached = 600 uncached; 250 completion - 50 reasoning = 200 output
    assert events[0]["input_tokens"] == 600
    assert events[0]["cache_read_input_tokens"] == 400
    assert events[0]["output_tokens"] == 200
    assert events[0]["reasoning_tokens"] == 50

    # 4. Streaming SSE `/gateway/v1/responses` (`stream: true`)
    resp_sse_text: list[str] = []
    async with api_client.stream(
        "POST",
        "/gateway/v1/responses",
        headers=auth_headers,
        json={"model": "o4-mini", "stream": True, "input": "Stream reasoning"},
    ) as r_stream:
        assert r_stream.status_code == 200
        async for piece in r_stream.aiter_text():
            resp_sse_text.append(piece)
    assert "response.completed" in "".join(resp_sse_text)

    # 5. Upstream 503 on `stream: true` AND mid-stream SSE error event both release holds cleanly!
    r_503 = await api_client.post(
        "/gateway/v1/chat/completions",
        headers=auth_headers,
        json={
            "model": "gpt-4.1",
            "stream": True,
            "mock_behavior": "503",
            "messages": [{"role": "user", "content": "Upstream 503"}],
        },
    )
    assert r_503.status_code == 503
    assert r_503.headers["X-TokenLedger-Hold-Released"] == "true"

    async with api_client.stream(
        "POST",
        "/gateway/v1/chat/completions",
        headers=auth_headers,
        json={
            "model": "gpt-4.1",
            "stream": True,
            "mock_behavior": "mid_stream_error",
            "messages": [{"role": "user", "content": "Mid-stream crash"}],
        },
    ) as r_mid_err:
        assert r_mid_err.status_code == 200
        _ = await r_mid_err.aread()

    # 6. $0.00 self-hosted Ollama streaming through `/gateway/v1/chat/completions` + 429 velocity cap!
    await api_client.post(
        "/v1/orgs/org_gw_stream/projects",
        json={"project_id": "proj_ollama_gw", "name": "Local Ollama Gateway"},
    )
    await api_client.post(
        "/v1/orgs/org_gw_stream/budgets",
        json={
            "project_id": "proj_ollama_gw",
            "name": "1 Req / Hour Ollama Fair Use",
            "period_type": "HOURLY",
            "window_mode": "ROLLING",
            "max_requests": 1,
        },
    )
    async with api_client.stream(
        "POST",
        "/gateway/v1/chat/completions",
        headers={**auth_headers, "X-TokenLedger-Project-Id": "proj_ollama_gw"},
        json={
            "model": "ollama/llama-3.2-3b",
            "stream": True,
            "messages": [{"role": "user", "content": "Free local OSS inference"}],
        },
    ) as r_ollama_1:
        assert r_ollama_1.status_code == 200
        assert "X-TokenLedger-Hold-Id" not in r_ollama_1.headers
        _ = await r_ollama_1.aread()

    count_before_blocked = len(captured)
    r_ollama_blocked = await api_client.post(
        "/gateway/v1/chat/completions",
        headers={**auth_headers, "X-TokenLedger-Project-Id": "proj_ollama_gw"},
        json={
            "model": "ollama/llama-3.2-3b",
            "stream": True,
            "messages": [{"role": "user", "content": "Blocked pre-flight before hitting Ollama!"}],
        },
    )
    assert r_ollama_blocked.status_code == 429
    assert r_ollama_blocked.json()["error"] == "velocity_limit_exceeded"
    assert len(captured) == count_before_blocked  # Never touched upstream!

    # Zero stranded holds & 100% CLEAN 5-assertion financial reconciliation
    r_summary = await api_client.get("/v1/orgs/org_gw_stream/summary")
    assert r_summary.json()["held_credits_nanos"] == 0

    r_recon = await api_client.post("/v1/reconciliation/run", json={})
    assert r_recon.status_code == 200
    assert r_recon.json()["status"] == "CLEAN"
