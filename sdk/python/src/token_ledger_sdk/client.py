"""Drop-in MeteredAnthropicClient wrapper for pre-flight credit holds & exact usage settlement.

Usage:
    async with TokenLedgerClient(base_url="http://localhost:8000") as ledger:
        metered = MeteredAnthropicClient(anthropic_client, ledger=ledger, org_id="org_acme")
        response, settlement = await metered.messages_create(
            model="claude-sonnet-4-5",
            max_tokens=4096,
            estimated_max_usd="0.25",
            messages=[{"role": "user", "content": "Explain double-entry accounting."}],
        )
"""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime
from types import TracebackType
from typing import Any

import httpx

from token_ledger_sdk.dlq import RetryDeadLetterQueue

logger = logging.getLogger(__name__)


class TokenLedgerClient:
    """Async HTTP client for the TokenLedger service (supports custom httpx transport for testing)."""

    def __init__(
        self,
        base_url: str = "http://localhost:8000",
        *,
        api_key: str | None = None,
        http_client: httpx.AsyncClient | None = None,
        timeout: float = 10.0,
    ) -> None:
        self._owns_client = http_client is None
        headers = {"X-API-Key": api_key} if api_key else {}
        self._client = http_client or httpx.AsyncClient(
            base_url=base_url,
            headers=headers,
            timeout=timeout,
        )

    async def __aenter__(self) -> TokenLedgerClient:
        return self

    async def __aexit__(
        self,
        _exc_type: type[BaseException] | None,
        _exc: BaseException | None,
        _tb: TracebackType | None,
    ) -> None:
        await self.aclose()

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
        self,
        hold_id: str,
        reason: str = "upstream_llm_error",
        *,
        org_id: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"reason": reason}
        if org_id is not None:
            body["org_id"] = org_id
        resp = await self._client.post(f"/v1/holds/{hold_id}/release", json=body)
        resp.raise_for_status()
        return resp.json()

    async def ingest_usage(self, payload: dict[str, Any]) -> dict[str, Any]:
        resp = await self._client.post("/v1/usage/events", json=payload)
        resp.raise_for_status()
        return resp.json()


class MeteredMessageStream:
    """Async context manager wrapping `anthropic.messages.stream(...)` with pre-flight hold & capture."""

    def __init__(
        self,
        *,
        client: MeteredAnthropicClient,
        model: str,
        estimated_max_usd: str,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        anthropic_kwargs: dict[str, Any],
    ) -> None:
        self._client = client
        self._model = model
        self._estimated_max_usd = estimated_max_usd
        self._req_id = request_id or f"req_{uuid.uuid4().hex[:16]}"
        self._tool_calls = tool_calls
        self._is_batch = is_batch
        self._anthropic_kwargs = anthropic_kwargs
        self.hold_id: str | None = None
        self.raw_stream: Any = None
        self.final_message: Any = None
        self.settlement: dict[str, Any] | None = None
        self._stream_cm: Any = None

    async def __aenter__(self) -> MeteredMessageStream:
        hold = await self._client.ledger.place_hold(
            org_id=self._client.org_id,
            model=self._model,
            estimated_max_usd=self._estimated_max_usd,
            idempotency_key=f"sdk_hold:{self._req_id}",
        )
        self.hold_id = str(hold["hold_id"])
        try:
            self._stream_cm = self._client.anthropic.messages.stream(
                model=self._model, **self._anthropic_kwargs
            )
            self.raw_stream = await self._stream_cm.__aenter__()
        except Exception:
            await self._client._safe_release_hold(
                self.hold_id, reason="upstream_anthropic_stream_start_error"
            )
            raise
        return self

    def __getattr__(self, item: str) -> Any:
        return getattr(self.raw_stream, item)

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            if self._stream_cm is not None:
                await self._stream_cm.__aexit__(exc_type, exc, tb)
        finally:
            if exc_type is not None:
                if self.hold_id is not None:
                    await self._client._safe_release_hold(
                        self.hold_id, reason="upstream_anthropic_stream_error"
                    )
            else:
                final_msg = None
                if self.raw_stream is not None:
                    get_final = getattr(self.raw_stream, "get_final_message", None)
                    if callable(get_final):
                        final_msg = await get_final()
                    else:
                        final_msg = getattr(self.raw_stream, "final_message", None)
                self.final_message = final_msg
                if self.hold_id is not None:
                    self.settlement = await self._client._settle_response(
                        response=final_msg,
                        model=self._model,
                        req_id=self._req_id,
                        hold_id=self.hold_id,
                        tool_calls=self._tool_calls,
                        is_batch=self._is_batch,
                    )


class MeteredAnthropicClient:
    """Wraps an `anthropic.AsyncAnthropic`-compatible client with pre-flight holds & guaranteed metering.

    Lifecycle per call (`messages_create` or `messages_stream`):
    1. Place a pre-flight credit `HOLD` for `estimated_max_usd` before invoking Claude.
    2. Invoke `anthropic_client.messages.create(...)` or `messages.stream(...)`.
    3. If Claude raises an error, release the hold via retry + DLQ without masking the LLM error.
    4. On success, extract `response.usage` (including prompt cache write/read tokens) and settle
       the hold atomically via idempotent usage ingestion with retry + durable DLQ fallback.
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

    async def _safe_release_hold(self, hold_id: str, *, reason: str) -> None:
        """Release a hold with retry + DLQ fallback, never masking an upstream LLM exception."""
        payload = {"hold_id": hold_id, "reason": reason, "org_id": self.org_id}

        async def _release_sender(p: dict[str, Any]) -> Any:
            return await self.ledger.release_hold(
                str(p["hold_id"]),
                reason=str(p["reason"]),
                org_id=str(p["org_id"]),
            )

        try:
            res = await self.dlq.send_with_retry(
                idempotency_key=f"sdk_release:{hold_id}",
                payload=payload,
                sender=_release_sender,
                operation="release_hold",
            )
            if res is None:
                logger.warning("Failed to release hold %s; captured in DLQ.", hold_id)
        except Exception:  # noqa: BLE001
            logger.exception("Unexpected error while releasing hold %s", hold_id)

    async def _settle_response(
        self,
        *,
        response: Any,
        model: str,
        req_id: str,
        hold_id: str,
        tool_calls: int,
        is_batch: bool,
    ) -> dict[str, Any] | None:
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
        return await self.dlq.send_with_retry(
            idempotency_key=payload["idempotency_key"],
            payload=payload,
            sender=self.ledger.ingest_usage,
            operation="ingest_usage",
        )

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
        hold_id = str(hold["hold_id"])

        try:
            response = await self.anthropic.messages.create(model=model, **anthropic_kwargs)
        except Exception:
            await self._safe_release_hold(hold_id, reason="upstream_anthropic_error")
            raise

        settlement = await self._settle_response(
            response=response,
            model=model,
            req_id=req_id,
            hold_id=hold_id,
            tool_calls=tool_calls,
            is_batch=is_batch,
        )
        return response, settlement

    def messages_stream(
        self,
        *,
        model: str,
        estimated_max_usd: str,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        **anthropic_kwargs: Any,
    ) -> MeteredMessageStream:
        return MeteredMessageStream(
            client=self,
            model=model,
            estimated_max_usd=estimated_max_usd,
            request_id=request_id,
            tool_calls=tool_calls,
            is_batch=is_batch,
            anthropic_kwargs=anthropic_kwargs,
        )
