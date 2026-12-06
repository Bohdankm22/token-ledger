"""Drop-in MeteredAnthropicClient wrapper for pre-flight credit holds & exact usage settlement.

Usage:
    ledger = TokenLedgerClient(base_url="http://localhost:8000")
    metered = MeteredAnthropicClient(anthropic_client, ledger=ledger, org_id="org_acme")
    response = await metered.messages_create(
        model="claude-sonnet-4-5",
        max_tokens=4096,
        estimated_max_usd="0.25",
        messages=[{"role": "user", "content": "Explain double-entry accounting."}],
    )
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import httpx

from token_ledger_sdk.dlq import RetryDeadLetterQueue


class TokenLedgerClient:
    """Async HTTP client for the TokenLedger service (supports custom httpx transport for in-process testing)."""

    def __init__(
        self,
        base_url: str = "http://localhost:8000",
        *,
        http_client: httpx.AsyncClient | None = None,
        timeout: float = 10.0,
    ) -> None:
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(base_url=base_url, timeout=timeout)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def place_hold(
        self,
        *,
        org_id: str,
        model: str,
        estimated_max_usd: str,
        idempotency_key: str,
        ttl_seconds: int = 300,
    ) -> dict[str, Any]:
        resp = await self._client.post(
            "/v1/holds",
            json={
                "org_id": org_id,
                "model": model,
                "estimated_max_usd": estimated_max_usd,
                "idempotency_key": idempotency_key,
                "ttl_seconds": ttl_seconds,
            },
        )
        resp.raise_for_status()
        return resp.json()

    async def release_hold(
        self, hold_id: str, reason: str = "upstream_llm_error"
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/v1/holds/{hold_id}/release",
            json={"reason": reason},
        )
        resp.raise_for_status()
        return resp.json()

    async def ingest_usage(self, payload: dict[str, Any]) -> dict[str, Any]:
        resp = await self._client.post("/v1/usage/events", json=payload)
        resp.raise_for_status()
        return resp.json()


class MeteredAnthropicClient:
    """Wraps an `anthropic.AsyncAnthropic`-compatible client with pre-flight holds & guaranteed metering.

    Lifecycle per call:
    1. Place a pre-flight credit `HOLD` for `estimated_max_usd` (blocks runaway agents before invoking Claude).
    2. Invoke `anthropic_client.messages.create(...)`.
    3. If Claude raises an error, immediately `RELEASE` the hold so zero customer funds are stranded.
    4. On success, extract `response.usage` (including prompt cache write/read tokens) and settle
       the hold atomically via idempotent usage ingestion with retry + dead-letter queue fallback.
    """

    def __init__(
        self,
        anthropic_client: Any,
        *,
        ledger: TokenLedgerClient,
        org_id: str,
        dlq: RetryDeadLetterQueue | None = None,
    ) -> None:
        self.anthropic = anthropic_client
        self.ledger = ledger
        self.org_id = org_id
        self.dlq = dlq or RetryDeadLetterQueue()

    async def messages_create(
        self,
        *,
        model: str,
        estimated_max_usd: str,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        **anthropic_kwargs: Any,
    ) -> tuple[Any, dict[str, Any] | None]:
        req_id = request_id or f"req_{uuid.uuid4().hex[:16]}"
        hold = await self.ledger.place_hold(
            org_id=self.org_id,
            model=model,
            estimated_max_usd=estimated_max_usd,
            idempotency_key=f"sdk_hold:{req_id}",
        )
        hold_id = hold["hold_id"]

        try:
            response = await self.anthropic.messages.create(model=model, **anthropic_kwargs)
        except Exception:
            # Always release pre-flight hold if upstream model call fails
            await self.ledger.release_hold(hold_id, reason="upstream_anthropic_error")
            raise

        usage = getattr(response, "usage", None)
        input_tokens = int(getattr(usage, "input_tokens", 0) or 0)
        output_tokens = int(getattr(usage, "output_tokens", 0) or 0)
        cache_write = int(getattr(usage, "cache_creation_input_tokens", 0) or 0)
        cache_read = int(getattr(usage, "cache_read_input_tokens", 0) or 0)

        payload = {
            "org_id": self.org_id,
            "idempotency_key": f"sdk_usage:{req_id}",
            "request_id": getattr(response, "id", req_id),
            "model": model,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cache_creation_input_tokens": cache_write,
            "cache_read_input_tokens": cache_read,
            "tool_calls": tool_calls,
            "is_batch": is_batch,
            "hold_id": hold_id,
            "event_timestamp": datetime.now(UTC).isoformat(),
        }
        settlement = await self.dlq.send_with_retry(
            idempotency_key=payload["idempotency_key"],
            payload=payload,
            sender=self.ledger.ingest_usage,
        )
        return response, settlement
