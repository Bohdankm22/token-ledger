"""Universal Python SDK for TokenLedger: OpenAI, vLLM/OSS, Anthropic, Gemini & custom GPU runtimes.

Supports:
- `MeteredOpenAIClient`: OpenAI (`gpt-4.1`, `o4-mini`, Responses API) AND any OpenAI-compatible
  OSS/cloud inference server (vLLM, SGLang, Ollama `/v1`, HuggingFace TGI, LiteLLM, OpenRouter,
  Together, Fireworks, Groq, DeepSeek, Mistral, Azure OpenAI).
- `MeteredAnthropicClient`: Anthropic Claude Messages & streaming with prompt-cache accounting.
- `MeteredGeminiClient`: Google Gemini (`google-genai` / Vertex AI) with thinking & context-cache accounting.
- `TokenLedgerClient.meter_inference(...)`: Universal async context manager for custom PyTorch,
  HuggingFace Transformers, Triton, Modal, RunPod, llama.cpp, or native Ollama workloads with
  automatic wall-clock `compute_ms` measurement, pre-flight holds, and durable JSONL DLQ retries.
"""

from __future__ import annotations

import hashlib
import hmac
import inspect
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from types import TracebackType
from typing import Any

import httpx

from token_ledger_sdk.dlq import RetryDeadLetterQueue
from token_ledger_sdk.usage import NormalizedUsage, extract_usage

logger = logging.getLogger(__name__)


def verify_webhook_signature(
    payload: bytes | str,
    signature_header: str,
    secret: str,
    *,
    tolerance_seconds: int = 300,
    now_epoch: int | None = None,
) -> dict[str, Any]:
    """Verify `X-TokenLedger-Signature: t=...,v1=...` HMAC-SHA256 header and return parsed JSON."""
    if not signature_header:
        raise ValueError("Missing X-TokenLedger-Signature header.")
    raw = payload.encode("utf-8") if isinstance(payload, str) else payload
    parts: dict[str, list[str]] = {}
    for chunk in signature_header.split(","):
        if "=" not in chunk:
            continue
        k, v = chunk.strip().split("=", 1)
        parts.setdefault(k, []).append(v)
    if "t" not in parts or "v1" not in parts:
        raise ValueError("Malformed X-TokenLedger-Signature header.")
    ts = int(parts["t"][0])
    now = int(time.time()) if now_epoch is None else now_epoch
    if tolerance_seconds > 0 and abs(now - ts) > tolerance_seconds:
        raise ValueError("Webhook timestamp outside replay tolerance window.")
    expected = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode() + raw,
        hashlib.sha256,
    ).hexdigest()
    if not any(hmac.compare_digest(expected, candidate) for candidate in parts["v1"]):
        raise ValueError("Webhook HMAC-SHA256 signature verification failed.")
    parsed = json.loads(raw.decode("utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError("Webhook JSON root must be an object.")
    return parsed


async def _safe_release_via_dlq(
    *,
    ledger: TokenLedgerClient,
    dlq: RetryDeadLetterQueue,
    org_id: str,
    hold_id: str,
    reason: str,
) -> None:
    """Release a hold with retry + DLQ fallback, never masking an upstream AI exception."""
    payload = {"hold_id": hold_id, "reason": reason, "org_id": org_id}

    async def _release_sender(p: dict[str, Any]) -> Any:
        return await ledger.release_hold(
            str(p["hold_id"]),
            reason=str(p["reason"]),
            org_id=str(p["org_id"]),
        )

    try:
        res = await dlq.send_with_retry(
            idempotency_key=f"sdk_release:{hold_id}",
            payload=payload,
            sender=_release_sender,
            operation="release_hold",
        )
        if res is None:
            logger.warning("Failed to release hold %s; captured in DLQ.", hold_id)
    except Exception:  # noqa: BLE001
        logger.exception("Unexpected error while releasing hold %s", hold_id)


class TokenLedgerClient:
    """Async HTTP client for TokenLedger (supports custom httpx transport for testing)."""

    def __init__(
        self,
        base_url: str = "http://localhost:8000",
        *,
        api_key: str | None = None,
        http_client: httpx.AsyncClient | None = None,
        timeout: float = 10.0,
    ) -> None:
        self._owns_client = http_client is None
        self._auth_headers: dict[str, str] = {"X-API-Key": api_key} if api_key else {}
        self._client = http_client or httpx.AsyncClient(
            base_url=base_url,
            headers=self._auth_headers,
            timeout=timeout,
        )

    def _req_headers(self) -> dict[str, str] | None:
        return dict(self._auth_headers) if self._auth_headers else None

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

    async def create_org(
        self,
        *,
        org_id: str,
        name: str,
        spend_limit_usd: str = "0",
        postpaid_credit_limit_usd: str = "0",
        low_balance_threshold_usd: str = "0",
        soft_alert_threshold_bps: int = 8000,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "org_id": org_id,
            "name": name,
            "spend_limit_usd": spend_limit_usd,
            "postpaid_credit_limit_usd": postpaid_credit_limit_usd,
            "low_balance_threshold_usd": low_balance_threshold_usd,
            "soft_alert_threshold_bps": soft_alert_threshold_bps,
        }
        resp = await self._client.post("/v1/orgs", json=body, headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def grant_credits(
        self,
        *,
        org_id: str,
        amount_usd: str,
        grant_type: str = "PREPAID",
        expires_at: str | None = None,
        idempotency_key: str | None = None,
        reference_id: str | None = None,
        tax_rate_bps: int = 0,
        tax_usd: str = "0",
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "amount_usd": amount_usd,
            "grant_type": grant_type,
            "tax_rate_bps": tax_rate_bps,
            "tax_usd": tax_usd,
        }
        if expires_at is not None:
            body["expires_at"] = expires_at
        if idempotency_key is not None:
            body["idempotency_key"] = idempotency_key
        if reference_id is not None:
            body["reference_id"] = reference_id
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/credits",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def place_hold(
        self,
        *,
        org_id: str,
        model: str,
        estimated_max_usd: str | None = None,
        estimated_input_tokens: int = 0,
        max_output_tokens: int = 0,
        estimated_reasoning_tokens: int = 0,
        estimated_compute_ms: int = 0,
        estimated_image_count: int = 0,
        estimated_image_kilopixels: int = 0,
        estimated_image_megapixels: str | None = None,
        estimated_audio_input_ms: int = 0,
        estimated_audio_output_ms: int = 0,
        estimated_video_ms: int = 0,
        estimated_embedding_tokens: int = 0,
        tool_calls: int = 0,
        is_batch: bool = False,
        is_byok: bool = False,
        provider: str | None = None,
        deployment: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        agent_run_limit_usd: str | None = None,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str,
        ttl_seconds: int = 300,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "org_id": org_id,
            "model": model,
            "idempotency_key": idempotency_key,
            "ttl_seconds": ttl_seconds,
        }
        if estimated_max_usd is not None:
            body["estimated_max_usd"] = estimated_max_usd
        if estimated_input_tokens > 0:
            body["estimated_input_tokens"] = estimated_input_tokens
        if max_output_tokens > 0:
            body["max_output_tokens"] = max_output_tokens
        if estimated_reasoning_tokens > 0:
            body["estimated_reasoning_tokens"] = estimated_reasoning_tokens
        if estimated_compute_ms > 0:
            body["estimated_compute_ms"] = estimated_compute_ms
        if estimated_image_count > 0:
            body["estimated_image_count"] = estimated_image_count
        if estimated_image_kilopixels > 0:
            body["estimated_image_kilopixels"] = estimated_image_kilopixels
        if estimated_image_megapixels is not None:
            body["estimated_image_megapixels"] = estimated_image_megapixels
        if estimated_audio_input_ms > 0:
            body["estimated_audio_input_ms"] = estimated_audio_input_ms
        if estimated_audio_output_ms > 0:
            body["estimated_audio_output_ms"] = estimated_audio_output_ms
        if estimated_video_ms > 0:
            body["estimated_video_ms"] = estimated_video_ms
        if estimated_embedding_tokens > 0:
            body["estimated_embedding_tokens"] = estimated_embedding_tokens
        if tool_calls > 0:
            body["tool_calls"] = tool_calls
        if is_batch:
            body["is_batch"] = True
        if is_byok:
            body["is_byok"] = True
        if provider is not None:
            body["provider"] = provider
        if deployment is not None:
            body["deployment"] = deployment
        if project_id is not None:
            body["project_id"] = project_id
        if end_user_id is not None:
            body["end_user_id"] = end_user_id
        if agent_run_id is not None:
            body["agent_run_id"] = agent_run_id
        if agent_run_limit_usd is not None:
            body["agent_run_limit_usd"] = agent_run_limit_usd
        if metadata is not None:
            body["metadata"] = metadata

        resp = await self._client.post("/v1/holds", json=body, headers=self._req_headers())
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
        resp = await self._client.post(
            f"/v1/holds/{hold_id}/release", json=body, headers=self._req_headers()
        )
        resp.raise_for_status()
        return resp.json()

    async def estimate_cost(
        self,
        *,
        model: str,
        org_id: str | None = None,
        input_tokens: int = 0,
        output_tokens: int = 0,
        reasoning_tokens: int = 0,
        cache_creation_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        compute_ms: int = 0,
        tool_calls: int = 0,
        image_count: int = 0,
        image_kilopixels: int = 0,
        image_megapixels: str | None = None,
        audio_input_ms: int = 0,
        audio_output_ms: int = 0,
        video_ms: int = 0,
        embedding_tokens: int = 0,
        is_batch: bool = False,
        is_byok: bool = False,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "model": model,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "reasoning_tokens": reasoning_tokens,
            "cache_creation_input_tokens": cache_creation_input_tokens,
            "cache_read_input_tokens": cache_read_input_tokens,
            "compute_ms": compute_ms,
            "tool_calls": tool_calls,
            "image_count": image_count,
            "image_kilopixels": image_kilopixels,
            "audio_input_ms": audio_input_ms,
            "audio_output_ms": audio_output_ms,
            "video_ms": video_ms,
            "embedding_tokens": embedding_tokens,
            "is_batch": is_batch,
            "is_byok": is_byok,
        }
        if org_id is not None:
            body["org_id"] = org_id
        if image_megapixels is not None:
            body["image_megapixels"] = image_megapixels
        if as_of is not None:
            body["as_of"] = as_of
        resp = await self._client.post(
            "/v1/pricing/estimate",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def create_pricing_override(
        self,
        *,
        org_id: str,
        effective_from: str,
        model: str = "*",
        description: str = "",
        contract_discount_bps: int = 0,
        input_usd_per_mtok: str | None = None,
        output_usd_per_mtok: str | None = None,
        cache_write_usd_per_mtok: str | None = None,
        cache_read_usd_per_mtok: str | None = None,
        reasoning_usd_per_mtok: str | None = None,
        compute_usd_per_hour: str | None = None,
        request_base_usd: str | None = None,
        tool_call_usd: str | None = None,
        image_usd_per_unit: str | None = None,
        image_usd_per_megapixel: str | None = None,
        audio_input_usd_per_minute: str | None = None,
        audio_output_usd_per_minute: str | None = None,
        video_usd_per_second: str | None = None,
        embedding_usd_per_mtok: str | None = None,
        batch_discount_bps: int | None = None,
        markup_bps: int | None = None,
        byok_fee_bps: int | None = None,
        byok_flat_fee_usd: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "model": model,
            "description": description,
            "contract_discount_bps": contract_discount_bps,
            "effective_from": effective_from,
        }
        for key, val in (
            ("input_usd_per_mtok", input_usd_per_mtok),
            ("output_usd_per_mtok", output_usd_per_mtok),
            ("cache_write_usd_per_mtok", cache_write_usd_per_mtok),
            ("cache_read_usd_per_mtok", cache_read_usd_per_mtok),
            ("reasoning_usd_per_mtok", reasoning_usd_per_mtok),
            ("compute_usd_per_hour", compute_usd_per_hour),
            ("request_base_usd", request_base_usd),
            ("tool_call_usd", tool_call_usd),
            ("image_usd_per_unit", image_usd_per_unit),
            ("image_usd_per_megapixel", image_usd_per_megapixel),
            ("audio_input_usd_per_minute", audio_input_usd_per_minute),
            ("audio_output_usd_per_minute", audio_output_usd_per_minute),
            ("video_usd_per_second", video_usd_per_second),
            ("embedding_usd_per_mtok", embedding_usd_per_mtok),
            ("batch_discount_bps", batch_discount_bps),
            ("markup_bps", markup_bps),
            ("byok_fee_bps", byok_fee_bps),
            ("byok_flat_fee_usd", byok_flat_fee_usd),
        ):
            if val is not None:
                body[key] = val
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/pricing-overrides",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def list_pricing_overrides(self, *, org_id: str) -> dict[str, Any]:
        resp = await self._client.get(
            f"/v1/orgs/{org_id}/pricing-overrides",
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def create_volume_tiers(
        self,
        *,
        tiers: list[dict[str, Any]],
        effective_from: str,
        period_type: str = "MONTHLY",
        org_id: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "period_type": period_type,
            "tiers": tiers,
            "effective_from": effective_from,
        }
        path = (
            f"/v1/orgs/{org_id}/volume-tiers" if org_id is not None else "/v1/pricing/volume-tiers"
        )
        resp = await self._client.post(path, json=body, headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def list_volume_tiers(self, *, org_id: str | None = None) -> dict[str, Any]:
        path = (
            f"/v1/orgs/{org_id}/volume-tiers" if org_id is not None else "/v1/pricing/volume-tiers"
        )
        resp = await self._client.get(path, headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def ingest_usage(self, payload: dict[str, Any]) -> dict[str, Any]:
        resp = await self._client.post(
            "/v1/usage/events", json=payload, headers=self._req_headers()
        )
        resp.raise_for_status()
        return resp.json()

    async def buffer_usage(self, payload: dict[str, Any]) -> dict[str, Any]:
        resp = await self._client.post(
            "/v1/usage/events/buffered", json=payload, headers=self._req_headers()
        )
        resp.raise_for_status()
        return resp.json()

    async def flush_usage_rollups(self, *, max_events: int = 10_000) -> dict[str, Any]:
        resp = await self._client.post(
            "/v1/admin/rollup/flush",
            json={"max_events": max_events},
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def get_rollup_stats(self) -> dict[str, Any]:
        resp = await self._client.get(
            "/v1/admin/rollup/stats",
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def close_billing_period(
        self,
        *,
        org_id: str,
        period_start: str,
        period_end: str,
        due_days: int = 30,
        idempotency_key: str | None = None,
        stripe_customer_id: str | None = None,
        currency: str = "usd",
        tax_rate_bps: int = 0,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "period_start": period_start,
            "period_end": period_end,
            "due_days": due_days,
            "currency": currency,
            "tax_rate_bps": tax_rate_bps,
        }
        if idempotency_key is not None:
            body["idempotency_key"] = idempotency_key
        if stripe_customer_id is not None:
            body["stripe_customer_id"] = stripe_customer_id
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/invoices/close",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def list_invoices(
        self,
        *,
        org_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if status is not None:
            params["status"] = status
        path = f"/v1/orgs/{org_id}/invoices" if org_id is not None else "/v1/invoices"
        resp = await self._client.get(path, params=params, headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def get_invoice(self, invoice_id: str) -> dict[str, Any]:
        resp = await self._client.get(
            f"/v1/invoices/{invoice_id}",
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def void_invoice(
        self,
        invoice_id: str,
        *,
        reason: str = "admin_voided",
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/v1/invoices/{invoice_id}/void",
            json={"reason": reason},
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def mark_invoice_paid(
        self,
        invoice_id: str,
        *,
        stripe_invoice_id: str | None = None,
        payment_journal_entry_id: str | None = None,
        paid_at: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if stripe_invoice_id is not None:
            body["stripe_invoice_id"] = stripe_invoice_id
        if payment_journal_entry_id is not None:
            body["payment_journal_entry_id"] = payment_journal_entry_id
        if paid_at is not None:
            body["paid_at"] = paid_at
        resp = await self._client.post(
            f"/v1/invoices/{invoice_id}/mark-paid",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def configure_auto_topup(
        self,
        *,
        org_id: str,
        auto_topup_threshold_usd: str,
        auto_topup_amount_usd: str,
        monthly_topup_cap_usd: str = "0",
        cooldown_seconds: int = 300,
        is_enabled: bool = True,
        stripe_customer_id: str | None = None,
        stripe_payment_method_id: str | None = None,
        currency: str = "usd",
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "is_enabled": is_enabled,
            "auto_topup_threshold_usd": auto_topup_threshold_usd,
            "auto_topup_amount_usd": auto_topup_amount_usd,
            "monthly_topup_cap_usd": monthly_topup_cap_usd,
            "cooldown_seconds": cooldown_seconds,
            "currency": currency,
        }
        if stripe_customer_id is not None:
            body["stripe_customer_id"] = stripe_customer_id
        if stripe_payment_method_id is not None:
            body["stripe_payment_method_id"] = stripe_payment_method_id
        resp = await self._client.put(
            f"/v1/orgs/{org_id}/auto-topup",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def get_auto_topup_status(self, *, org_id: str) -> dict[str, Any]:
        resp = await self._client.get(
            f"/v1/orgs/{org_id}/auto-topup",
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def evaluate_auto_topup(
        self,
        *,
        org_id: str,
        trigger_source: str = "manual_evaluate",
        trigger_reference_id: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"trigger_source": trigger_source}
        if trigger_reference_id is not None:
            body["trigger_reference_id"] = trigger_reference_id
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/auto-topup/evaluate",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def list_auto_topup_attempts(
        self,
        *,
        org_id: str,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if status is not None:
            params["status"] = status
        resp = await self._client.get(
            f"/v1/orgs/{org_id}/auto-topup/attempts",
            params=params,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def release_auto_topup_lock(
        self,
        *,
        org_id: str,
        reason: str = "admin_released",
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/auto-topup/release-lock",
            json={"reason": reason},
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def create_credit_memo(
        self,
        *,
        org_id: str,
        memo_type: str,
        amount_usd: str,
        reason_code: str,
        reason_detail: str,
        idempotency_key: str,
        tax_adjustment_usd: str = "0",
        invoice_id: str | None = None,
        reference_id: str | None = None,
        expires_at: str | None = None,
        effective_at: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "memo_type": memo_type,
            "amount_usd": amount_usd,
            "tax_adjustment_usd": tax_adjustment_usd,
            "reason_code": reason_code,
            "reason_detail": reason_detail,
            "idempotency_key": idempotency_key,
        }
        if invoice_id is not None:
            body["invoice_id"] = invoice_id
        if reference_id is not None:
            body["reference_id"] = reference_id
        if expires_at is not None:
            body["expires_at"] = expires_at
        if effective_at is not None:
            body["effective_at"] = effective_at
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/credit-memos",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def list_credit_memos(
        self,
        *,
        org_id: str | None = None,
        memo_type: str | None = None,
        reason_code: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if memo_type is not None:
            params["memo_type"] = memo_type
        if reason_code is not None:
            params["reason_code"] = reason_code
        path = f"/v1/orgs/{org_id}/credit-memos" if org_id is not None else "/v1/credit-memos"
        resp = await self._client.get(path, params=params, headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def get_credit_memo(self, memo_id: str) -> dict[str, Any]:
        resp = await self._client.get(
            f"/v1/credit-memos/{memo_id}",
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def get_usage_summary(
        self,
        *,
        org_id: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        group_by: str = "model",
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"group_by": group_by}
        if org_id is not None:
            params["org_id"] = org_id
        if project_id is not None:
            params["project_id"] = project_id
        if end_user_id is not None:
            params["end_user_id"] = end_user_id
        if agent_run_id is not None:
            params["agent_run_id"] = agent_run_id
        resp = await self._client.get(
            "/v1/usage/summary", params=params, headers=self._req_headers()
        )
        resp.raise_for_status()
        return resp.json()

    async def get_gross_margin_analytics(
        self,
        *,
        group_by: str = "org",
        org_id: str | None = None,
        provider: str | None = None,
        deployment: str | None = None,
        project_id: str | None = None,
        from_timestamp: str | None = None,
        to_timestamp: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"group_by": group_by}
        if org_id is not None:
            params["org_id"] = org_id
        if provider is not None:
            params["provider"] = provider
        if deployment is not None:
            params["deployment"] = deployment
        if project_id is not None:
            params["project_id"] = project_id
        if from_timestamp is not None:
            params["from_timestamp"] = from_timestamp
        if to_timestamp is not None:
            params["to_timestamp"] = to_timestamp
        resp = await self._client.get(
            "/v1/finops/margins",
            params=params,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def create_checkpoints(
        self,
        *,
        cutoff_at: str | None = None,
        org_id: str | None = None,
        account_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if cutoff_at is not None:
            body["cutoff_at"] = cutoff_at
        if org_id is not None:
            body["org_id"] = org_id
        if account_ids is not None:
            body["account_ids"] = account_ids
        resp = await self._client.post(
            "/v1/ledger/checkpoints",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def list_checkpoints(
        self,
        *,
        org_id: str | None = None,
        account_id: str | None = None,
        checkpoint_batch_id: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if org_id is not None:
            params["org_id"] = org_id
        if account_id is not None:
            params["account_id"] = account_id
        if checkpoint_batch_id is not None:
            params["checkpoint_batch_id"] = checkpoint_batch_id
        resp = await self._client.get(
            "/v1/ledger/checkpoints",
            params=params,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def get_point_in_time_balance(
        self,
        account_id: str,
        *,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {}
        if as_of is not None:
            params["as_of"] = as_of
        resp = await self._client.get(
            f"/v1/ledger/accounts/{account_id}/point-in-time",
            params=params,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def get_schema_migrations(self) -> dict[str, Any]:
        resp = await self._client.get(
            "/v1/admin/schema/migrations",
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def apply_schema_migrations(
        self,
        *,
        target_version: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if target_version is not None:
            body["target_version"] = target_version
        resp = await self._client.post(
            "/v1/admin/schema/migrations/apply",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def list_storage_partitions(
        self,
        *,
        table_name: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {}
        if table_name is not None:
            params["table_name"] = table_name
        resp = await self._client.get(
            "/v1/admin/storage/partitions",
            params=params,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def ensure_storage_partitions(
        self,
        *,
        table_name: str,
        reference_time: str | None = None,
        months_back: int = 0,
        months_ahead: int = 3,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "table_name": table_name,
            "months_back": months_back,
            "months_ahead": months_ahead,
            "dry_run": dry_run,
        }
        if reference_time is not None:
            body["reference_time"] = reference_time
        resp = await self._client.post(
            "/v1/admin/storage/partitions/ensure",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def get_admission_leases(
        self,
        *,
        org_id: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {}
        if org_id is not None:
            params["org_id"] = org_id
        resp = await self._client.get(
            "/v1/admin/admission/leases",
            params=params,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def revoke_admission_leases(
        self,
        org_id: str,
        *,
        reason: str = "admin_revoked",
        mark_frozen: bool = False,
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/v1/admin/admission/leases/{org_id}/revoke",
            json={"reason": reason, "mark_frozen": mark_frozen},
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def create_project(
        self,
        *,
        org_id: str,
        project_id: str,
        name: str,
        spend_limit_usd: str = "0",
        default_agent_run_limit_usd: str = "0",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "project_id": project_id,
            "name": name,
            "spend_limit_usd": spend_limit_usd,
            "default_agent_run_limit_usd": default_agent_run_limit_usd,
        }
        if metadata is not None:
            body["metadata"] = metadata
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/projects", json=body, headers=self._req_headers()
        )
        resp.raise_for_status()
        return resp.json()

    async def list_projects(self, *, org_id: str) -> dict[str, Any]:
        resp = await self._client.get(f"/v1/orgs/{org_id}/projects", headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def get_project(self, *, org_id: str, project_id: str) -> dict[str, Any]:
        resp = await self._client.get(
            f"/v1/orgs/{org_id}/projects/{project_id}", headers=self._req_headers()
        )
        resp.raise_for_status()
        return resp.json()

    async def freeze_project(
        self, *, org_id: str, project_id: str, is_frozen: bool = True
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/projects/{project_id}/freeze",
            json={"is_frozen": is_frozen},
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def create_budget_policy(
        self,
        *,
        org_id: str,
        name: str,
        period_type: str,
        window_mode: str = "CALENDAR_UTC",
        project_id: str | None = None,
        max_spend_usd: str = "0",
        max_tokens: int = 0,
        max_requests: int = 0,
        is_enabled: bool = True,
        policy_id: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "name": name,
            "period_type": period_type,
            "window_mode": window_mode,
            "max_spend_usd": max_spend_usd,
            "max_tokens": max_tokens,
            "max_requests": max_requests,
            "is_enabled": is_enabled,
        }
        if project_id is not None:
            body["project_id"] = project_id
        if policy_id is not None:
            body["policy_id"] = policy_id
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/budgets",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def list_budget_policies(
        self,
        *,
        org_id: str,
        project_id: str | None = None,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {}
        if project_id is not None:
            params["project_id"] = project_id
        if as_of is not None:
            params["as_of"] = as_of
        resp = await self._client.get(
            f"/v1/orgs/{org_id}/budgets",
            params=params,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def toggle_budget_policy(
        self,
        *,
        org_id: str,
        policy_id: str,
        is_enabled: bool,
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/budgets/{policy_id}/toggle",
            json={"is_enabled": is_enabled},
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def delete_budget_policy(
        self,
        *,
        org_id: str,
        policy_id: str,
    ) -> dict[str, Any]:
        resp = await self._client.delete(
            f"/v1/orgs/{org_id}/budgets/{policy_id}",
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def freeze_org(
        self,
        *,
        org_id: str,
        is_frozen: bool = True,
        reason: str = "admin_action",
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"is_frozen": is_frozen, "reason": reason}
        if idempotency_key is not None:
            body["idempotency_key"] = idempotency_key
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/freeze",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def update_org_alerts(
        self,
        *,
        org_id: str,
        spend_limit_usd: str | None = None,
        low_balance_threshold_usd: str | None = None,
        soft_alert_threshold_bps: int | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if spend_limit_usd is not None:
            body["spend_limit_usd"] = spend_limit_usd
        if low_balance_threshold_usd is not None:
            body["low_balance_threshold_usd"] = low_balance_threshold_usd
        if soft_alert_threshold_bps is not None:
            body["soft_alert_threshold_bps"] = soft_alert_threshold_bps
        resp = await self._client.patch(
            f"/v1/orgs/{org_id}/alerts",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def create_webhook_endpoint(
        self,
        *,
        url: str,
        org_id: str | None = None,
        events: list[str] | None = None,
        description: str = "",
        signing_secret: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"url": url, "description": description}
        if events is not None:
            body["events"] = events
        if signing_secret is not None:
            body["signing_secret"] = signing_secret
        path = f"/v1/orgs/{org_id}/webhooks" if org_id is not None else "/v1/webhooks/endpoints"
        resp = await self._client.post(path, json=body, headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def list_webhook_endpoints(self, *, org_id: str | None = None) -> dict[str, Any]:
        path = f"/v1/orgs/{org_id}/webhooks" if org_id is not None else "/v1/webhooks/endpoints"
        resp = await self._client.get(path, headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def toggle_webhook_endpoint(
        self,
        *,
        org_id: str,
        endpoint_id: str,
        is_active: bool,
    ) -> dict[str, Any]:
        resp = await self._client.post(
            f"/v1/orgs/{org_id}/webhooks/{endpoint_id}/toggle",
            json={"is_active": is_active},
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def delete_webhook_endpoint(self, *, org_id: str, endpoint_id: str) -> dict[str, Any]:
        resp = await self._client.delete(
            f"/v1/orgs/{org_id}/webhooks/{endpoint_id}",
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def list_webhook_deliveries(
        self,
        *,
        org_id: str | None = None,
        endpoint_id: str | None = None,
        event_type: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit}
        if endpoint_id is not None:
            params["endpoint_id"] = endpoint_id
        if event_type is not None:
            params["event_type"] = event_type
        if status is not None:
            params["status"] = status
        path = (
            f"/v1/orgs/{org_id}/webhooks/deliveries"
            if org_id is not None
            else "/v1/webhooks/deliveries"
        )
        resp = await self._client.get(path, params=params, headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def dispatch_due_webhooks(
        self,
        *,
        as_of: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"limit": limit}
        if as_of is not None:
            body["as_of"] = as_of
        resp = await self._client.post(
            "/v1/webhooks/dispatch-due",
            json=body,
            headers=self._req_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def whoami(self) -> dict[str, Any]:
        resp = await self._client.get("/v1/auth/whoami", headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def create_api_key(
        self,
        *,
        name: str,
        org_id: str | None = None,
        scopes: list[str] | None = None,
        expires_at: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"name": name}
        if scopes is not None:
            body["scopes"] = scopes
        if expires_at is not None:
            body["expires_at"] = expires_at
        path = f"/v1/orgs/{org_id}/api-keys" if org_id is not None else "/v1/api-keys"
        resp = await self._client.post(path, json=body, headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def list_api_keys(self, *, org_id: str | None = None) -> dict[str, Any]:
        path = f"/v1/orgs/{org_id}/api-keys" if org_id is not None else "/v1/api-keys"
        resp = await self._client.get(path, headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def revoke_api_key(self, key_id: str) -> dict[str, Any]:
        resp = await self._client.post(f"/v1/api-keys/{key_id}/revoke", headers=self._req_headers())
        resp.raise_for_status()
        return resp.json()

    async def rotate_api_key(
        self,
        key_id: str,
        *,
        name: str | None = None,
        scopes: list[str] | None = None,
        expires_at: str | None = None,
        clear_expiry: bool = False,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"clear_expiry": clear_expiry}
        if name is not None:
            body["name"] = name
        if scopes is not None:
            body["scopes"] = scopes
        if expires_at is not None:
            body["expires_at"] = expires_at
        resp = await self._client.post(
            f"/v1/api-keys/{key_id}/rotate", json=body, headers=self._req_headers()
        )
        resp.raise_for_status()
        return resp.json()

    def meter_inference(
        self,
        *,
        org_id: str,
        model: str,
        provider: str | None = None,
        deployment: str = "self-hosted",
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        agent_run_limit_usd: str | None = None,
        metadata: dict[str, Any] | None = None,
        estimated_max_usd: str | None = None,
        estimated_input_tokens: int = 0,
        max_output_tokens: int = 0,
        estimated_reasoning_tokens: int = 0,
        estimated_compute_ms: int = 0,
        estimated_image_count: int = 0,
        estimated_image_kilopixels: int = 0,
        estimated_image_megapixels: str | None = None,
        estimated_audio_input_ms: int = 0,
        estimated_audio_output_ms: int = 0,
        estimated_video_ms: int = 0,
        estimated_embedding_tokens: int = 0,
        use_hold: bool | None = None,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        dlq: RetryDeadLetterQueue | None = None,
    ) -> MeteredInferenceSession:
        """Universal async context manager for custom OSS / multimodal / GPU / Ollama inference."""
        return MeteredInferenceSession(
            ledger=self,
            org_id=org_id,
            model=model,
            provider=provider,
            deployment=deployment,
            project_id=project_id,
            end_user_id=end_user_id,
            agent_run_id=agent_run_id,
            agent_run_limit_usd=agent_run_limit_usd,
            metadata=metadata,
            estimated_max_usd=estimated_max_usd,
            estimated_input_tokens=estimated_input_tokens,
            max_output_tokens=max_output_tokens,
            estimated_reasoning_tokens=estimated_reasoning_tokens,
            estimated_compute_ms=estimated_compute_ms,
            estimated_image_count=estimated_image_count,
            estimated_image_kilopixels=estimated_image_kilopixels,
            estimated_image_megapixels=estimated_image_megapixels,
            estimated_audio_input_ms=estimated_audio_input_ms,
            estimated_audio_output_ms=estimated_audio_output_ms,
            estimated_video_ms=estimated_video_ms,
            estimated_embedding_tokens=estimated_embedding_tokens,
            use_hold=use_hold,
            request_id=request_id,
            tool_calls=tool_calls,
            is_batch=is_batch,
            dlq=dlq,
        )


class MeteredInferenceSession:
    """Generic async context manager metering any custom AI, multimodal, or OSS model execution."""

    def __init__(
        self,
        *,
        ledger: TokenLedgerClient,
        org_id: str,
        model: str,
        provider: str | None = None,
        deployment: str = "self-hosted",
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        agent_run_limit_usd: str | None = None,
        metadata: dict[str, Any] | None = None,
        estimated_max_usd: str | None = None,
        estimated_input_tokens: int = 0,
        max_output_tokens: int = 0,
        estimated_reasoning_tokens: int = 0,
        estimated_compute_ms: int = 0,
        estimated_image_count: int = 0,
        estimated_image_kilopixels: int = 0,
        estimated_image_megapixels: str | None = None,
        estimated_audio_input_ms: int = 0,
        estimated_audio_output_ms: int = 0,
        estimated_video_ms: int = 0,
        estimated_embedding_tokens: int = 0,
        use_hold: bool | None = None,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        dlq: RetryDeadLetterQueue | None = None,
    ) -> None:
        self.ledger = ledger
        self.org_id = org_id
        self.model = model
        self.provider = provider
        self.deployment = deployment
        self.project_id = project_id
        self.end_user_id = end_user_id
        self.agent_run_id = agent_run_id
        self.agent_run_limit_usd = agent_run_limit_usd
        self.metadata = metadata
        self._estimated_max_usd = estimated_max_usd
        self._estimated_input_tokens = estimated_input_tokens
        self._max_output_tokens = max_output_tokens
        self._estimated_reasoning_tokens = estimated_reasoning_tokens
        self._estimated_compute_ms = estimated_compute_ms
        self._estimated_image_count = estimated_image_count
        self._estimated_image_kilopixels = estimated_image_kilopixels
        self._estimated_image_megapixels = estimated_image_megapixels
        self._estimated_audio_input_ms = estimated_audio_input_ms
        self._estimated_audio_output_ms = estimated_audio_output_ms
        self._estimated_video_ms = estimated_video_ms
        self._estimated_embedding_tokens = estimated_embedding_tokens
        has_hold_budget = (
            estimated_max_usd is not None
            or estimated_input_tokens > 0
            or max_output_tokens > 0
            or estimated_reasoning_tokens > 0
            or estimated_compute_ms > 0
            or estimated_image_count > 0
            or estimated_image_kilopixels > 0
            or estimated_image_megapixels is not None
            or estimated_audio_input_ms > 0
            or estimated_audio_output_ms > 0
            or estimated_video_ms > 0
            or estimated_embedding_tokens > 0
        )
        self._use_hold = has_hold_budget if use_hold is None else use_hold
        self.request_id = request_id or f"req_{uuid.uuid4().hex[:16]}"
        self._idem_base = self.request_id
        self.tool_calls = tool_calls
        self.is_batch = is_batch
        self.dlq = dlq or RetryDeadLetterQueue()

        self.hold_id: str | None = None
        self.settlement: dict[str, Any] | None = None
        self._start_ns: int = 0
        self._recorded: NormalizedUsage | None = None
        self._recorded_image_megapixels: str | None = None
        self._explicit_compute_ms: int | None = None

    async def __aenter__(self) -> MeteredInferenceSession:
        if self._use_hold:
            hold = await self.ledger.place_hold(
                org_id=self.org_id,
                model=self.model,
                estimated_max_usd=self._estimated_max_usd,
                estimated_input_tokens=self._estimated_input_tokens,
                max_output_tokens=self._max_output_tokens,
                estimated_reasoning_tokens=self._estimated_reasoning_tokens,
                estimated_compute_ms=self._estimated_compute_ms,
                estimated_image_count=self._estimated_image_count,
                estimated_image_kilopixels=self._estimated_image_kilopixels,
                estimated_image_megapixels=self._estimated_image_megapixels,
                estimated_audio_input_ms=self._estimated_audio_input_ms,
                estimated_audio_output_ms=self._estimated_audio_output_ms,
                estimated_video_ms=self._estimated_video_ms,
                estimated_embedding_tokens=self._estimated_embedding_tokens,
                tool_calls=self.tool_calls,
                is_batch=self.is_batch,
                provider=self.provider,
                deployment=self.deployment,
                project_id=self.project_id,
                end_user_id=self.end_user_id,
                agent_run_id=self.agent_run_id,
                agent_run_limit_usd=self.agent_run_limit_usd,
                metadata=self.metadata,
                idempotency_key=f"sdk_hold:{self._idem_base}",
            )
            self.hold_id = str(hold["hold_id"])
        self._start_ns = time.perf_counter_ns()
        return self

    def record_usage(
        self,
        *,
        input_tokens: int = 0,
        output_tokens: int = 0,
        reasoning_tokens: int = 0,
        cache_creation_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        compute_ms: int | None = None,
        image_count: int = 0,
        image_kilopixels: int = 0,
        image_megapixels: str | None = None,
        audio_input_ms: int = 0,
        audio_output_ms: int = 0,
        video_ms: int = 0,
        embedding_tokens: int = 0,
        tool_calls: int | None = None,
        request_id: str | None = None,
    ) -> None:
        if request_id is not None:
            self.request_id = request_id
        if tool_calls is not None:
            self.tool_calls = tool_calls
        self._explicit_compute_ms = compute_ms
        self._recorded_image_megapixels = image_megapixels
        self._recorded = NormalizedUsage(
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            reasoning_tokens=reasoning_tokens,
            cache_creation_input_tokens=cache_creation_input_tokens,
            cache_read_input_tokens=cache_read_input_tokens,
            compute_ms=compute_ms or 0,
            image_count=image_count,
            image_kilopixels=image_kilopixels,
            audio_input_ms=audio_input_ms,
            audio_output_ms=audio_output_ms,
            video_ms=video_ms,
            embedding_tokens=embedding_tokens,
            request_id=self.request_id,
            provider=self.provider or "custom",
        )

    def record_response(self, response: Any, *, provider: str = "auto") -> NormalizedUsage:
        elapsed_ms = max(0, (time.perf_counter_ns() - self._start_ns) // 1_000_000)
        norm = extract_usage(
            response,
            provider=provider if provider != "auto" else (self.provider or "auto"),
            elapsed_ms=elapsed_ms,
            default_request_id=self.request_id,
        )
        if norm.request_id:
            self.request_id = norm.request_id
        if self.provider is None and norm.provider != "custom":
            self.provider = norm.provider
        self._explicit_compute_ms = norm.compute_ms
        self._recorded = norm
        return norm

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        _exc: BaseException | None,
        _tb: TracebackType | None,
    ) -> None:
        elapsed_ms = max(0, (time.perf_counter_ns() - self._start_ns) // 1_000_000)
        if exc_type is not None:
            if self.hold_id is not None:
                await _safe_release_via_dlq(
                    ledger=self.ledger,
                    dlq=self.dlq,
                    org_id=self.org_id,
                    hold_id=self.hold_id,
                    reason="upstream_inference_error",
                )
            return

        rec = self._recorded or NormalizedUsage(
            compute_ms=elapsed_ms,
            request_id=self.request_id,
            provider=self.provider or "custom",
        )
        final_compute_ms = (
            self._explicit_compute_ms if self._explicit_compute_ms is not None else elapsed_ms
        )
        payload: dict[str, Any] = {
            "org_id": self.org_id,
            "idempotency_key": f"sdk_usage:{self._idem_base}",
            "request_id": rec.request_id or self.request_id,
            "model": self.model,
            "deployment": self.deployment,
            "input_tokens": rec.input_tokens,
            "output_tokens": rec.output_tokens,
            "reasoning_tokens": rec.reasoning_tokens,
            "cache_creation_input_tokens": rec.cache_creation_input_tokens,
            "cache_read_input_tokens": rec.cache_read_input_tokens,
            "compute_ms": final_compute_ms,
            "tool_calls": self.tool_calls,
            "image_count": rec.image_count,
            "image_kilopixels": rec.image_kilopixels,
            "audio_input_ms": rec.audio_input_ms,
            "audio_output_ms": rec.audio_output_ms,
            "video_ms": rec.video_ms,
            "embedding_tokens": rec.embedding_tokens,
            "is_batch": self.is_batch,
            "hold_id": self.hold_id,
            "event_timestamp": datetime.now(UTC).isoformat(),
        }
        if self._recorded_image_megapixels is not None:
            payload["image_megapixels"] = self._recorded_image_megapixels
        if self.provider is not None:
            payload["provider"] = self.provider
        if self.project_id is not None:
            payload["project_id"] = self.project_id
        if self.end_user_id is not None:
            payload["end_user_id"] = self.end_user_id
        if self.agent_run_id is not None:
            payload["agent_run_id"] = self.agent_run_id
        if self.agent_run_limit_usd is not None:
            payload["agent_run_limit_usd"] = self.agent_run_limit_usd
        if self.metadata is not None:
            payload["metadata"] = self.metadata

        self.settlement = await self.dlq.send_with_retry(
            idempotency_key=payload["idempotency_key"],
            payload=payload,
            sender=self.ledger.ingest_usage,
            operation="ingest_usage",
        )


class _BaseMeteredProviderClient:
    """Shared hold placement, DLQ release, and normalized settlement across provider clients."""

    default_provider: str = "custom"

    def __init__(
        self,
        *,
        ledger: TokenLedgerClient,
        org_id: str,
        provider: str | None = None,
        deployment: str = "cloud-api",
        project_id: str | None = None,
        dlq: RetryDeadLetterQueue | None = None,
    ) -> None:
        self.ledger = ledger
        self.org_id = org_id
        self.provider = provider or self.default_provider
        self.deployment = deployment
        self.project_id = project_id
        self.dlq = dlq or RetryDeadLetterQueue()

    async def _safe_release_hold(self, hold_id: str, *, reason: str) -> None:
        await _safe_release_via_dlq(
            ledger=self.ledger,
            dlq=self.dlq,
            org_id=self.org_id,
            hold_id=hold_id,
            reason=reason,
        )

    async def _place_optional_hold(
        self,
        *,
        model: str,
        req_id: str,
        use_hold: bool,
        estimated_max_usd: str | None,
        estimated_input_tokens: int = 0,
        max_output_tokens: int = 0,
        estimated_reasoning_tokens: int = 0,
        estimated_compute_ms: int = 0,
        estimated_image_count: int = 0,
        estimated_image_kilopixels: int = 0,
        estimated_image_megapixels: str | None = None,
        estimated_audio_input_ms: int = 0,
        estimated_audio_output_ms: int = 0,
        estimated_video_ms: int = 0,
        estimated_embedding_tokens: int = 0,
        tool_calls: int = 0,
        is_batch: bool = False,
        deployment: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        agent_run_limit_usd: str | None = None,
        ledger_metadata: dict[str, Any] | None = None,
    ) -> str | None:
        if not use_hold:
            return None
        hold = await self.ledger.place_hold(
            org_id=self.org_id,
            model=model,
            estimated_max_usd=estimated_max_usd,
            estimated_input_tokens=estimated_input_tokens,
            max_output_tokens=max_output_tokens,
            estimated_reasoning_tokens=estimated_reasoning_tokens,
            estimated_compute_ms=estimated_compute_ms,
            tool_calls=tool_calls,
            is_batch=is_batch,
            provider=self.provider,
            deployment=deployment or self.deployment,
            project_id=project_id if project_id is not None else self.project_id,
            end_user_id=end_user_id,
            agent_run_id=agent_run_id,
            agent_run_limit_usd=agent_run_limit_usd,
            metadata=ledger_metadata,
            idempotency_key=f"sdk_hold:{req_id}",
        )
        return str(hold["hold_id"])

    async def _settle_normalized(
        self,
        *,
        norm: NormalizedUsage,
        model: str,
        req_id: str,
        hold_id: str | None,
        tool_calls: int,
        is_batch: bool,
        deployment: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        agent_run_limit_usd: str | None = None,
        ledger_metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        resolved_proj = project_id if project_id is not None else self.project_id
        payload: dict[str, Any] = {
            "org_id": self.org_id,
            "idempotency_key": f"sdk_usage:{req_id}",
            "request_id": norm.request_id or req_id,
            "model": model,
            "provider": self.provider,
            "deployment": deployment or self.deployment,
            "input_tokens": norm.input_tokens,
            "output_tokens": norm.output_tokens,
            "reasoning_tokens": norm.reasoning_tokens,
            "cache_creation_input_tokens": norm.cache_creation_input_tokens,
            "cache_read_input_tokens": norm.cache_read_input_tokens,
            "compute_ms": norm.compute_ms,
            "tool_calls": tool_calls,
            "is_batch": is_batch,
            "hold_id": hold_id,
            "event_timestamp": datetime.now(UTC).isoformat(),
        }
        if resolved_proj is not None:
            payload["project_id"] = resolved_proj
        if end_user_id is not None:
            payload["end_user_id"] = end_user_id
        if agent_run_id is not None:
            payload["agent_run_id"] = agent_run_id
        if agent_run_limit_usd is not None and hold_id is None:
            payload["agent_run_limit_usd"] = agent_run_limit_usd
        if ledger_metadata is not None:
            payload["metadata"] = ledger_metadata
        return await self.dlq.send_with_retry(
            idempotency_key=payload["idempotency_key"],
            payload=payload,
            sender=self.ledger.ingest_usage,
            operation="ingest_usage",
        )


# =============================================================================
# OpenAI & OpenAI-Compatible OSS Servers (vLLM, Ollama /v1, SGLang, TGI, LiteLLM,
# OpenRouter, Together, Fireworks, Groq, DeepSeek, Mistral, Azure OpenAI)
# =============================================================================


class MeteredOpenAIStream:
    """Async context manager + iterator wrapping OpenAI/vLLM `chat.completions.create(stream=True)`."""

    def __init__(
        self,
        *,
        client: MeteredOpenAIClient,
        model: str,
        estimated_max_usd: str | None,
        estimated_input_tokens: int,
        max_output_tokens: int,
        estimated_reasoning_tokens: int,
        estimated_compute_ms: int,
        use_hold: bool,
        request_id: str | None,
        tool_calls: int,
        is_batch: bool,
        deployment: str | None,
        openai_kwargs: dict[str, Any],
    ) -> None:
        self._client = client
        self._model = model
        self._estimated_max_usd = estimated_max_usd
        self._estimated_input_tokens = estimated_input_tokens
        self._max_output_tokens = max_output_tokens
        self._estimated_reasoning_tokens = estimated_reasoning_tokens
        self._estimated_compute_ms = estimated_compute_ms
        self._use_hold = use_hold
        self._req_id = request_id or f"req_{uuid.uuid4().hex[:16]}"
        self._tool_calls = tool_calls
        self._is_batch = is_batch
        self._deployment = deployment
        self._openai_kwargs = dict(openai_kwargs)

        self.hold_id: str | None = None
        self.raw_stream: Any = None
        self.last_usage_chunk: Any = None
        self.stream_response_id: str | None = None
        self.settlement: dict[str, Any] | None = None
        self._start_ns: int = 0

    async def __aenter__(self) -> MeteredOpenAIStream:
        self.hold_id = await self._client._place_optional_hold(
            model=self._model,
            req_id=self._req_id,
            use_hold=self._use_hold,
            estimated_max_usd=self._estimated_max_usd,
            estimated_input_tokens=self._estimated_input_tokens,
            max_output_tokens=self._max_output_tokens,
            estimated_reasoning_tokens=self._estimated_reasoning_tokens,
            estimated_compute_ms=self._estimated_compute_ms,
            tool_calls=self._tool_calls,
            is_batch=self._is_batch,
            deployment=self._deployment,
        )
        self._start_ns = time.perf_counter_ns()
        stream_opts = dict(self._openai_kwargs.pop("stream_options", None) or {})
        stream_opts.setdefault("include_usage", True)
        self._openai_kwargs.pop("stream", None)
        try:
            created = self._client.openai.chat.completions.create(
                model=self._model,
                stream=True,
                stream_options=stream_opts,
                **self._openai_kwargs,
            )
            self.raw_stream = await created if inspect.isawaitable(created) else created
        except Exception:
            if self.hold_id is not None:
                await self._client._safe_release_hold(
                    self.hold_id, reason="upstream_openai_stream_start_error"
                )
            raise
        return self

    def __aiter__(self) -> AsyncIterator[Any]:
        return self._iter_chunks()

    async def _iter_chunks(self) -> AsyncIterator[Any]:
        async for chunk in self.raw_stream:
            cid = chunk.get("id") if isinstance(chunk, dict) else getattr(chunk, "id", None)
            if cid:
                self.stream_response_id = str(cid)
            cusage = (
                chunk.get("usage") if isinstance(chunk, dict) else getattr(chunk, "usage", None)
            )
            if cusage is not None:
                self.last_usage_chunk = chunk
            yield chunk

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        elapsed_ms = max(0, (time.perf_counter_ns() - self._start_ns) // 1_000_000)
        try:
            if self.raw_stream is not None:
                aexit = getattr(self.raw_stream, "__aexit__", None)
                aclose = getattr(self.raw_stream, "aclose", None) or getattr(
                    self.raw_stream, "close", None
                )
                if callable(aexit):
                    await aexit(exc_type, exc, tb)
                elif callable(aclose):
                    res = aclose()
                    if inspect.isawaitable(res):
                        await res
        finally:
            if exc_type is not None:
                if self.hold_id is not None:
                    await self._client._safe_release_hold(
                        self.hold_id, reason="upstream_openai_stream_error"
                    )
            else:
                norm = extract_usage(
                    self.last_usage_chunk,
                    provider=self._client.provider,
                    elapsed_ms=elapsed_ms,
                    default_request_id=self.stream_response_id or self._req_id,
                )
                self.settlement = await self._client._settle_normalized(
                    norm=norm,
                    model=self._model,
                    req_id=self._req_id,
                    hold_id=self.hold_id,
                    tool_calls=self._tool_calls,
                    is_batch=self._is_batch,
                    deployment=self._deployment,
                )


class MeteredOpenAIClient(_BaseMeteredProviderClient):
    """Wraps `openai.AsyncOpenAI` or any OpenAI-compatible OSS client (vLLM, Ollama `/v1`, LiteLLM, etc.)."""

    default_provider = "openai"

    def __init__(
        self,
        openai_client: Any,
        *,
        ledger: TokenLedgerClient,
        org_id: str,
        provider: str = "openai",
        deployment: str = "cloud-api",
        project_id: str | None = None,
        dlq: RetryDeadLetterQueue | None = None,
    ) -> None:
        super().__init__(
            ledger=ledger,
            org_id=org_id,
            provider=provider,
            deployment=deployment,
            project_id=project_id,
            dlq=dlq,
        )
        self.openai = openai_client

    async def chat_completions_create(
        self,
        *,
        model: str,
        estimated_max_usd: str | None = None,
        estimated_input_tokens: int = 4096,
        max_output_tokens: int | None = None,
        estimated_reasoning_tokens: int = 0,
        estimated_compute_ms: int = 0,
        use_hold: bool = True,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        deployment: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        agent_run_limit_usd: str | None = None,
        ledger_metadata: dict[str, Any] | None = None,
        **openai_kwargs: Any,
    ) -> tuple[Any, dict[str, Any] | None]:
        req_id = request_id or f"req_{uuid.uuid4().hex[:16]}"
        resolved_max_out = int(
            max_output_tokens
            if max_output_tokens is not None
            else (
                openai_kwargs.get("max_completion_tokens")
                or openai_kwargs.get("max_tokens")
                or 1024
            )
        )
        hold_id = await self._place_optional_hold(
            model=model,
            req_id=req_id,
            use_hold=use_hold,
            estimated_max_usd=estimated_max_usd,
            estimated_input_tokens=estimated_input_tokens,
            max_output_tokens=resolved_max_out,
            estimated_reasoning_tokens=estimated_reasoning_tokens,
            estimated_compute_ms=estimated_compute_ms,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
            project_id=project_id,
            end_user_id=end_user_id,
            agent_run_id=agent_run_id,
            agent_run_limit_usd=agent_run_limit_usd,
            ledger_metadata=ledger_metadata,
        )

        start_ns = time.perf_counter_ns()
        try:
            response = await self.openai.chat.completions.create(model=model, **openai_kwargs)
        except Exception:
            if hold_id is not None:
                await self._safe_release_hold(hold_id, reason="upstream_openai_error")
            raise
        elapsed_ms = max(0, (time.perf_counter_ns() - start_ns) // 1_000_000)

        norm = extract_usage(
            response,
            provider=self.provider,
            elapsed_ms=elapsed_ms,
            default_request_id=req_id,
        )
        settlement = await self._settle_normalized(
            norm=norm,
            model=model,
            req_id=req_id,
            hold_id=hold_id,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
            project_id=project_id,
            end_user_id=end_user_id,
            agent_run_id=agent_run_id,
            agent_run_limit_usd=agent_run_limit_usd,
            ledger_metadata=ledger_metadata,
        )
        return response, settlement

    def chat_completions_stream(
        self,
        *,
        model: str,
        estimated_max_usd: str | None = None,
        estimated_input_tokens: int = 4096,
        max_output_tokens: int | None = None,
        estimated_reasoning_tokens: int = 0,
        estimated_compute_ms: int = 0,
        use_hold: bool = True,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        deployment: str | None = None,
        **openai_kwargs: Any,
    ) -> MeteredOpenAIStream:
        resolved_max_out = int(
            max_output_tokens
            if max_output_tokens is not None
            else (
                openai_kwargs.get("max_completion_tokens")
                or openai_kwargs.get("max_tokens")
                or 1024
            )
        )
        return MeteredOpenAIStream(
            client=self,
            model=model,
            estimated_max_usd=estimated_max_usd,
            estimated_input_tokens=estimated_input_tokens,
            max_output_tokens=resolved_max_out,
            estimated_reasoning_tokens=estimated_reasoning_tokens,
            estimated_compute_ms=estimated_compute_ms,
            use_hold=use_hold,
            request_id=request_id,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
            openai_kwargs=openai_kwargs,
        )

    async def responses_create(
        self,
        *,
        model: str,
        estimated_max_usd: str | None = None,
        estimated_input_tokens: int = 4096,
        max_output_tokens: int | None = None,
        estimated_reasoning_tokens: int = 0,
        estimated_compute_ms: int = 0,
        use_hold: bool = True,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        deployment: str | None = None,
        **response_kwargs: Any,
    ) -> tuple[Any, dict[str, Any] | None]:
        req_id = request_id or f"req_{uuid.uuid4().hex[:16]}"
        resolved_max_out = int(
            max_output_tokens
            if max_output_tokens is not None
            else (response_kwargs.get("max_output_tokens") or 1024)
        )
        hold_id = await self._place_optional_hold(
            model=model,
            req_id=req_id,
            use_hold=use_hold,
            estimated_max_usd=estimated_max_usd,
            estimated_input_tokens=estimated_input_tokens,
            max_output_tokens=resolved_max_out,
            estimated_reasoning_tokens=estimated_reasoning_tokens,
            estimated_compute_ms=estimated_compute_ms,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
        )

        start_ns = time.perf_counter_ns()
        try:
            response = await self.openai.responses.create(model=model, **response_kwargs)
        except Exception:
            if hold_id is not None:
                await self._safe_release_hold(hold_id, reason="upstream_openai_responses_error")
            raise
        elapsed_ms = max(0, (time.perf_counter_ns() - start_ns) // 1_000_000)

        norm = extract_usage(
            response,
            provider=self.provider,
            elapsed_ms=elapsed_ms,
            default_request_id=req_id,
        )
        settlement = await self._settle_normalized(
            norm=norm,
            model=model,
            req_id=req_id,
            hold_id=hold_id,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
        )
        return response, settlement


# =============================================================================
# Google Gemini (`google-genai` / Vertex AI)
# =============================================================================


def _resolve_gemini_models_endpoint(gemini_client: Any) -> Any:
    aio = getattr(gemini_client, "aio", None)
    if aio is not None and getattr(aio, "models", None) is not None:
        return aio.models
    if getattr(gemini_client, "models", None) is not None:
        return gemini_client.models
    return gemini_client


class MeteredGeminiStream:
    """Async context manager + iterator wrapping Gemini `generate_content_stream(...)`."""

    def __init__(
        self,
        *,
        client: MeteredGeminiClient,
        model: str,
        estimated_max_usd: str | None,
        estimated_input_tokens: int,
        max_output_tokens: int,
        estimated_reasoning_tokens: int,
        use_hold: bool,
        request_id: str | None,
        tool_calls: int,
        is_batch: bool,
        deployment: str | None,
        gemini_kwargs: dict[str, Any],
    ) -> None:
        self._client = client
        self._model = model
        self._estimated_max_usd = estimated_max_usd
        self._estimated_input_tokens = estimated_input_tokens
        self._max_output_tokens = max_output_tokens
        self._estimated_reasoning_tokens = estimated_reasoning_tokens
        self._use_hold = use_hold
        self._req_id = request_id or f"req_{uuid.uuid4().hex[:16]}"
        self._tool_calls = tool_calls
        self._is_batch = is_batch
        self._deployment = deployment
        self._gemini_kwargs = gemini_kwargs

        self.hold_id: str | None = None
        self.raw_stream: Any = None
        self.last_chunk: Any = None
        self.settlement: dict[str, Any] | None = None
        self._start_ns: int = 0

    async def __aenter__(self) -> MeteredGeminiStream:
        self.hold_id = await self._client._place_optional_hold(
            model=self._model,
            req_id=self._req_id,
            use_hold=self._use_hold,
            estimated_max_usd=self._estimated_max_usd,
            estimated_input_tokens=self._estimated_input_tokens,
            max_output_tokens=self._max_output_tokens,
            estimated_reasoning_tokens=self._estimated_reasoning_tokens,
            tool_calls=self._tool_calls,
            is_batch=self._is_batch,
            deployment=self._deployment,
        )
        self._start_ns = time.perf_counter_ns()
        endpoint = _resolve_gemini_models_endpoint(self._client.gemini)
        try:
            created = endpoint.generate_content_stream(model=self._model, **self._gemini_kwargs)
            self.raw_stream = await created if inspect.isawaitable(created) else created
        except Exception:
            if self.hold_id is not None:
                await self._client._safe_release_hold(
                    self.hold_id, reason="upstream_gemini_stream_start_error"
                )
            raise
        return self

    def __aiter__(self) -> AsyncIterator[Any]:
        return self._iter_chunks()

    async def _iter_chunks(self) -> AsyncIterator[Any]:
        async for chunk in self.raw_stream:
            meta = (
                chunk.get("usage_metadata")
                if isinstance(chunk, dict)
                else getattr(chunk, "usage_metadata", None)
            )
            if meta is not None:
                self.last_chunk = chunk
            yield chunk

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        _exc: BaseException | None,
        _tb: TracebackType | None,
    ) -> None:
        elapsed_ms = max(0, (time.perf_counter_ns() - self._start_ns) // 1_000_000)
        if exc_type is not None:
            if self.hold_id is not None:
                await self._client._safe_release_hold(
                    self.hold_id, reason="upstream_gemini_stream_error"
                )
            return

        norm = extract_usage(
            self.last_chunk,
            provider="google",
            elapsed_ms=elapsed_ms,
            default_request_id=self._req_id,
        )
        self.settlement = await self._client._settle_normalized(
            norm=norm,
            model=self._model,
            req_id=self._req_id,
            hold_id=self.hold_id,
            tool_calls=self._tool_calls,
            is_batch=self._is_batch,
            deployment=self._deployment,
        )


class MeteredGeminiClient(_BaseMeteredProviderClient):
    """Wraps a `google.genai.Client` (or async Vertex Gemini client) with holds & usage settlement."""

    default_provider = "google"

    def __init__(
        self,
        gemini_client: Any,
        *,
        ledger: TokenLedgerClient,
        org_id: str,
        provider: str = "google",
        deployment: str = "google-ai",
        project_id: str | None = None,
        dlq: RetryDeadLetterQueue | None = None,
    ) -> None:
        super().__init__(
            ledger=ledger,
            org_id=org_id,
            provider=provider,
            deployment=deployment,
            project_id=project_id,
            dlq=dlq,
        )
        self.gemini = gemini_client

    async def generate_content(
        self,
        *,
        model: str,
        estimated_max_usd: str | None = None,
        estimated_input_tokens: int = 4096,
        max_output_tokens: int = 2048,
        estimated_reasoning_tokens: int = 0,
        use_hold: bool = True,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        deployment: str | None = None,
        **gemini_kwargs: Any,
    ) -> tuple[Any, dict[str, Any] | None]:
        req_id = request_id or f"req_{uuid.uuid4().hex[:16]}"
        hold_id = await self._place_optional_hold(
            model=model,
            req_id=req_id,
            use_hold=use_hold,
            estimated_max_usd=estimated_max_usd,
            estimated_input_tokens=estimated_input_tokens,
            max_output_tokens=max_output_tokens,
            estimated_reasoning_tokens=estimated_reasoning_tokens,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
        )
        endpoint = _resolve_gemini_models_endpoint(self.gemini)
        start_ns = time.perf_counter_ns()
        try:
            response = await endpoint.generate_content(model=model, **gemini_kwargs)
        except Exception:
            if hold_id is not None:
                await self._safe_release_hold(hold_id, reason="upstream_gemini_error")
            raise
        elapsed_ms = max(0, (time.perf_counter_ns() - start_ns) // 1_000_000)

        norm = extract_usage(
            response,
            provider="google",
            elapsed_ms=elapsed_ms,
            default_request_id=req_id,
        )
        settlement = await self._settle_normalized(
            norm=norm,
            model=model,
            req_id=req_id,
            hold_id=hold_id,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
        )
        return response, settlement

    def generate_content_stream(
        self,
        *,
        model: str,
        estimated_max_usd: str | None = None,
        estimated_input_tokens: int = 4096,
        max_output_tokens: int = 2048,
        estimated_reasoning_tokens: int = 0,
        use_hold: bool = True,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        deployment: str | None = None,
        **gemini_kwargs: Any,
    ) -> MeteredGeminiStream:
        return MeteredGeminiStream(
            client=self,
            model=model,
            estimated_max_usd=estimated_max_usd,
            estimated_input_tokens=estimated_input_tokens,
            max_output_tokens=max_output_tokens,
            estimated_reasoning_tokens=estimated_reasoning_tokens,
            use_hold=use_hold,
            request_id=request_id,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
            gemini_kwargs=gemini_kwargs,
        )


# =============================================================================
# Anthropic Claude (`anthropic.AsyncAnthropic`)
# =============================================================================


class MeteredMessageStream:
    """Async context manager wrapping `anthropic.messages.stream(...)` with pre-flight hold & capture."""

    def __init__(
        self,
        *,
        client: MeteredAnthropicClient,
        model: str,
        estimated_max_usd: str | None,
        estimated_input_tokens: int = 4096,
        max_output_tokens: int = 1024,
        use_hold: bool = True,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        deployment: str | None = None,
        anthropic_kwargs: dict[str, Any],
    ) -> None:
        self._client = client
        self._model = model
        self._estimated_max_usd = estimated_max_usd
        self._estimated_input_tokens = estimated_input_tokens
        self._max_output_tokens = max_output_tokens
        self._use_hold = use_hold
        self._req_id = request_id or f"req_{uuid.uuid4().hex[:16]}"
        self._tool_calls = tool_calls
        self._is_batch = is_batch
        self._deployment = deployment
        self._anthropic_kwargs = anthropic_kwargs
        self.hold_id: str | None = None
        self.raw_stream: Any = None
        self.final_message: Any = None
        self.settlement: dict[str, Any] | None = None
        self._stream_cm: Any = None
        self._start_ns: int = 0

    async def __aenter__(self) -> MeteredMessageStream:
        self.hold_id = await self._client._place_optional_hold(
            model=self._model,
            req_id=self._req_id,
            use_hold=self._use_hold,
            estimated_max_usd=self._estimated_max_usd,
            estimated_input_tokens=self._estimated_input_tokens,
            max_output_tokens=self._max_output_tokens,
            tool_calls=self._tool_calls,
            is_batch=self._is_batch,
            deployment=self._deployment,
        )
        self._start_ns = time.perf_counter_ns()
        try:
            self._stream_cm = self._client.anthropic.messages.stream(
                model=self._model, **self._anthropic_kwargs
            )
            self.raw_stream = await self._stream_cm.__aenter__()
        except Exception:
            if self.hold_id is not None:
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
        elapsed_ms = max(0, (time.perf_counter_ns() - self._start_ns) // 1_000_000)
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
                norm = extract_usage(
                    final_msg,
                    provider="anthropic",
                    elapsed_ms=elapsed_ms,
                    default_request_id=self._req_id,
                )
                self.settlement = await self._client._settle_normalized(
                    norm=norm,
                    model=self._model,
                    req_id=self._req_id,
                    hold_id=self.hold_id,
                    tool_calls=self._tool_calls,
                    is_batch=self._is_batch,
                    deployment=self._deployment,
                )


class MeteredAnthropicClient(_BaseMeteredProviderClient):
    """Wraps an `anthropic.AsyncAnthropic`-compatible client with pre-flight holds & guaranteed metering."""

    default_provider = "anthropic"

    def __init__(
        self,
        anthropic_client: Any,
        *,
        ledger: TokenLedgerClient,
        org_id: str,
        provider: str = "anthropic",
        deployment: str = "cloud-api",
        project_id: str | None = None,
        dlq: RetryDeadLetterQueue | None = None,
    ) -> None:
        super().__init__(
            ledger=ledger,
            org_id=org_id,
            provider=provider,
            deployment=deployment,
            project_id=project_id,
            dlq=dlq,
        )
        self.anthropic = anthropic_client

    async def messages_create(
        self,
        *,
        model: str,
        estimated_max_usd: str | None = None,
        estimated_input_tokens: int = 4096,
        max_output_tokens: int | None = None,
        use_hold: bool = True,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        deployment: str | None = None,
        **anthropic_kwargs: Any,
    ) -> tuple[Any, dict[str, Any] | None]:
        req_id = request_id or f"req_{uuid.uuid4().hex[:16]}"
        resolved_max_out = int(
            max_output_tokens
            if max_output_tokens is not None
            else (anthropic_kwargs.get("max_tokens") or 1024)
        )
        hold_id = await self._place_optional_hold(
            model=model,
            req_id=req_id,
            use_hold=use_hold,
            estimated_max_usd=estimated_max_usd,
            estimated_input_tokens=estimated_input_tokens,
            max_output_tokens=resolved_max_out,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
        )

        start_ns = time.perf_counter_ns()
        try:
            response = await self.anthropic.messages.create(model=model, **anthropic_kwargs)
        except Exception:
            if hold_id is not None:
                await self._safe_release_hold(hold_id, reason="upstream_anthropic_error")
            raise
        elapsed_ms = max(0, (time.perf_counter_ns() - start_ns) // 1_000_000)

        norm = extract_usage(
            response,
            provider="anthropic",
            elapsed_ms=elapsed_ms,
            default_request_id=req_id,
        )
        settlement = await self._settle_normalized(
            norm=norm,
            model=model,
            req_id=req_id,
            hold_id=hold_id,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
        )
        return response, settlement

    def messages_stream(
        self,
        *,
        model: str,
        estimated_max_usd: str | None = None,
        estimated_input_tokens: int = 4096,
        max_output_tokens: int | None = None,
        use_hold: bool = True,
        request_id: str | None = None,
        tool_calls: int = 0,
        is_batch: bool = False,
        deployment: str | None = None,
        **anthropic_kwargs: Any,
    ) -> MeteredMessageStream:
        resolved_max_out = int(
            max_output_tokens
            if max_output_tokens is not None
            else (anthropic_kwargs.get("max_tokens") or 1024)
        )
        return MeteredMessageStream(
            client=self,
            model=model,
            estimated_max_usd=estimated_max_usd,
            estimated_input_tokens=estimated_input_tokens,
            max_output_tokens=resolved_max_out,
            use_hold=use_hold,
            request_id=request_id,
            tool_calls=tool_calls,
            is_batch=is_batch,
            deployment=deployment,
            anthropic_kwargs=anthropic_kwargs,
        )
