"""Effective-dated universal AI & OSS model pricing catalog with write-invalidated caching.

Pricing versions have half-open validity intervals `[effective_from, effective_to)`,
so late-arriving / out-of-order usage events are always priced under the exact rate table
active when the inference request actually occurred without hitting Postgres on every request.

Supports:
- Frontier commercial APIs (`PER_TOKEN`): Anthropic Claude, OpenAI GPT/o-series, Google Gemini
- Serverless OSS providers (`PER_TOKEN`): DeepSeek-R1, Meta Llama 3.3 (Together / Fireworks / Groq / OpenRouter)
- Self-hosted GPU / cloud OSS clusters (`PER_SECOND` / `HYBRID`): vLLM, SGLang, TGI, Triton, RunPod, Modal
- Zero-cost local OSS telemetry (`PER_TOKEN` @ $0): Ollama / llama.cpp developer environments
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    InvalidRequestError,
    PricingConflictError,
    PricingNotFoundError,
)
from token_ledger.models import (
    Organization,
    PricingOverride,
    PricingVersion,
    VolumeDiscountTier,
)
from token_ledger.money import (
    GraduatedBracket,
    TokenPricingRate,
    UsageCostBreakdown,
    compute_usage_cost,
    megapixels_to_kilopixels,
    usd_per_hour_to_nanos_per_ms,
    usd_per_megapixel_to_nanos_per_kilopixel,
    usd_per_minute_to_nanos_per_ms,
    usd_per_mtok_to_nanos_per_token,
    usd_per_sec_to_nanos_per_ms,
    usd_to_nanos,
)

VALID_BILLING_MODES = ("PER_TOKEN", "PER_SECOND", "HYBRID", "MULTIMODAL")
VALID_VOLUME_TIER_PERIODS = ("DAILY", "MONTHLY")


def _norm(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


DEFAULT_MODEL_RATES: list[dict[str, object]] = [
    # --- Anthropic Claude ---
    {
        "id": "pv_claude_sonnet_4_v1",
        "model": "claude-sonnet-4-5",
        "provider": "anthropic",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "3.00",
        "output_usd_mtok": "15.00",
        "cache_write_usd_mtok": "3.75",
        "cache_read_usd_mtok": "0.30",
        "reasoning_usd_mtok": "15.00",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0.01",
        "batch_discount_bps": 5000,
        "long_context_threshold": 200_000,
        "long_context_multiplier_bps": 20_000,
    },
    {
        "id": "pv_claude_opus_4_v1",
        "model": "claude-opus-4-5",
        "provider": "anthropic",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "15.00",
        "output_usd_mtok": "75.00",
        "cache_write_usd_mtok": "18.75",
        "cache_read_usd_mtok": "1.50",
        "reasoning_usd_mtok": "75.00",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0.01",
        "batch_discount_bps": 5000,
        "long_context_threshold": 200_000,
        "long_context_multiplier_bps": 20_000,
    },
    {
        "id": "pv_claude_haiku_4_v1",
        "model": "claude-haiku-4-5",
        "provider": "anthropic",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "0.80",
        "output_usd_mtok": "4.00",
        "cache_write_usd_mtok": "1.00",
        "cache_read_usd_mtok": "0.08",
        "reasoning_usd_mtok": "4.00",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0.01",
        "batch_discount_bps": 5000,
        "long_context_threshold": 200_000,
        "long_context_multiplier_bps": 20_000,
    },
    # --- OpenAI ---
    {
        "id": "pv_openai_gpt_4_1_v1",
        "model": "gpt-4.1",
        "provider": "openai",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "2.00",
        "output_usd_mtok": "8.00",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0.50",
        "reasoning_usd_mtok": "8.00",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0.01",
        "batch_discount_bps": 5000,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    {
        "id": "pv_openai_o4_mini_v1",
        "model": "o4-mini",
        "provider": "openai",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "1.10",
        "output_usd_mtok": "4.40",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0.275",
        "reasoning_usd_mtok": "4.40",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0.01",
        "batch_discount_bps": 5000,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    # --- Google Gemini ---
    {
        "id": "pv_google_gemini_2_5_pro_v1",
        "model": "gemini-2.5-pro",
        "provider": "google",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "1.25",
        "output_usd_mtok": "10.00",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0.3125",
        "reasoning_usd_mtok": "10.00",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0.01",
        "batch_discount_bps": 5000,
        "long_context_threshold": 200_000,
        "long_context_multiplier_bps": 20_000,
    },
    # --- Open-Source Models (Serverless Token APIs) ---
    {
        "id": "pv_oss_deepseek_r1_v1",
        "model": "deepseek-r1",
        "provider": "deepseek-oss",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "0.55",
        "output_usd_mtok": "2.19",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0.14",
        "reasoning_usd_mtok": "2.19",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0",
        "batch_discount_bps": 5000,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    {
        "id": "pv_oss_llama_3_3_70b_v1",
        "model": "meta-llama/llama-3.3-70b-instruct",
        "provider": "meta-oss",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "0.60",
        "output_usd_mtok": "0.60",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0.12",
        "reasoning_usd_mtok": "0.60",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0",
        "batch_discount_bps": 5000,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    # --- Self-Hosted OSS GPU Compute (vLLM / SGLang / TGI on H100 @ $3.60/GPU-hr = 1,000 nanos/ms) ---
    {
        "id": "pv_oss_vllm_h100_v1",
        "model": "oss/llama-3.3-70b-vllm-h100",
        "provider": "self-hosted-vllm",
        "billing_mode": "PER_SECOND",
        "input_usd_mtok": "0",
        "output_usd_mtok": "0",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0",
        "reasoning_usd_mtok": "0",
        "compute_usd_per_hour": "3.60",
        "request_base_usd": "0",
        "tool_call_usd": "0",
        "batch_discount_bps": 0,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    # --- Local OSS Free Dev Tier (Ollama / llama.cpp @ $0.00 for zero-cost telemetry) ---
    {
        "id": "pv_oss_ollama_llama3_2_v1",
        "model": "ollama/llama-3.2-3b",
        "provider": "ollama-local",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "0",
        "output_usd_mtok": "0",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0",
        "reasoning_usd_mtok": "0",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0",
        "batch_discount_bps": 0,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    # --- Embeddings (OpenAI & Open-Source Vector Models) ---
    {
        "id": "pv_openai_text_emb_3_small_v1",
        "model": "text-embedding-3-small",
        "provider": "openai",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "0.02",
        "embedding_usd_mtok": "0.02",
        "output_usd_mtok": "0",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0",
        "reasoning_usd_mtok": "0",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0",
        "batch_discount_bps": 5000,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    {
        "id": "pv_openai_text_emb_3_large_v1",
        "model": "text-embedding-3-large",
        "provider": "openai",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "0.13",
        "embedding_usd_mtok": "0.13",
        "output_usd_mtok": "0",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0",
        "reasoning_usd_mtok": "0",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0",
        "batch_discount_bps": 5000,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    {
        "id": "pv_oss_bge_m3_v1",
        "model": "BAAI/bge-m3",
        "provider": "oss-embeddings",
        "billing_mode": "PER_TOKEN",
        "input_usd_mtok": "0.01",
        "embedding_usd_mtok": "0.01",
        "output_usd_mtok": "0",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0",
        "reasoning_usd_mtok": "0",
        "compute_usd_per_hour": "0",
        "request_base_usd": "0",
        "tool_call_usd": "0",
        "batch_discount_bps": 5000,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    # --- Multimodal Audio / Realtime Voice / Image / Video Models ---
    {
        "id": "pv_openai_whisper_1_v1",
        "model": "whisper-1",
        "provider": "openai",
        "billing_mode": "MULTIMODAL",
        "input_usd_mtok": "0",
        "output_usd_mtok": "0",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0",
        "audio_input_usd_per_minute": "0.006",
        "tool_call_usd": "0",
        "batch_discount_bps": 5000,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    {
        "id": "pv_openai_gpt_4o_realtime_v1",
        "model": "gpt-4o-realtime-preview",
        "provider": "openai",
        "billing_mode": "MULTIMODAL",
        "input_usd_mtok": "5.00",
        "output_usd_mtok": "20.00",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "2.50",
        "audio_input_usd_per_minute": "0.06",
        "audio_output_usd_per_minute": "0.24",
        "tool_call_usd": "0.01",
        "batch_discount_bps": 0,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    {
        "id": "pv_openai_gpt_image_1_v1",
        "model": "gpt-image-1",
        "provider": "openai",
        "billing_mode": "MULTIMODAL",
        "input_usd_mtok": "5.00",
        "output_usd_mtok": "0",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "1.25",
        "image_usd_per_unit": "0.04",
        "tool_call_usd": "0",
        "batch_discount_bps": 5000,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    {
        "id": "pv_bfl_flux_1_1_pro_v1",
        "model": "black-forest-labs/flux-1.1-pro",
        "provider": "bfl-oss",
        "billing_mode": "MULTIMODAL",
        "input_usd_mtok": "0",
        "output_usd_mtok": "0",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0",
        "image_usd_per_megapixel": "0.05",
        "tool_call_usd": "0",
        "batch_discount_bps": 5000,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
    {
        "id": "pv_google_veo_2_v1",
        "model": "veo-2",
        "provider": "google",
        "billing_mode": "MULTIMODAL",
        "input_usd_mtok": "0",
        "output_usd_mtok": "0",
        "cache_write_usd_mtok": "0",
        "cache_read_usd_mtok": "0",
        "video_usd_per_second": "0.50",
        "tool_call_usd": "0",
        "batch_discount_bps": 0,
        "long_context_threshold": 0,
        "long_context_multiplier_bps": 10_000,
    },
]

# Backward-compatible alias
DEFAULT_CLAUDE_RATES = DEFAULT_MODEL_RATES


def _to_token_rate(pv: PricingVersion, override: PricingOverride | None = None) -> TokenPricingRate:
    if override is None:
        return TokenPricingRate(
            model=pv.model,
            provider=pv.provider,
            billing_mode=pv.billing_mode,
            input_nanos_per_token=pv.input_nanos_per_token,
            output_nanos_per_token=pv.output_nanos_per_token,
            cache_write_nanos_per_token=pv.cache_write_nanos_per_token,
            cache_read_nanos_per_token=pv.cache_read_nanos_per_token,
            reasoning_nanos_per_token=pv.reasoning_nanos_per_token,
            compute_nanos_per_ms=pv.compute_nanos_per_ms,
            request_base_nanos=pv.request_base_nanos,
            tool_call_nanos=pv.tool_call_nanos,
            image_nanos_per_unit=pv.image_nanos_per_unit,
            image_nanos_per_kilopixel=pv.image_nanos_per_kilopixel,
            audio_input_nanos_per_ms=pv.audio_input_nanos_per_ms,
            audio_output_nanos_per_ms=pv.audio_output_nanos_per_ms,
            video_nanos_per_ms=pv.video_nanos_per_ms,
            embedding_nanos_per_token=pv.embedding_nanos_per_token,
            batch_discount_bps=pv.batch_discount_bps,
            long_context_threshold=pv.long_context_threshold,
            long_context_multiplier_bps=pv.long_context_multiplier_bps,
            markup_bps=pv.markup_bps,
            cogs_ratio_bps=pv.cogs_ratio_bps,
            byok_fee_bps=pv.byok_fee_bps,
            byok_flat_fee_nanos=pv.byok_flat_fee_nanos,
        )

    def _pick(ov_val: int | None, base_val: int) -> int:
        return ov_val if ov_val is not None else base_val

    return TokenPricingRate(
        model=pv.model,
        provider=pv.provider,
        billing_mode=pv.billing_mode,
        input_nanos_per_token=_pick(override.input_nanos_per_token, pv.input_nanos_per_token),
        output_nanos_per_token=_pick(override.output_nanos_per_token, pv.output_nanos_per_token),
        cache_write_nanos_per_token=_pick(
            override.cache_write_nanos_per_token, pv.cache_write_nanos_per_token
        ),
        cache_read_nanos_per_token=_pick(
            override.cache_read_nanos_per_token, pv.cache_read_nanos_per_token
        ),
        reasoning_nanos_per_token=_pick(
            override.reasoning_nanos_per_token, pv.reasoning_nanos_per_token
        ),
        compute_nanos_per_ms=_pick(override.compute_nanos_per_ms, pv.compute_nanos_per_ms),
        request_base_nanos=_pick(override.request_base_nanos, pv.request_base_nanos),
        tool_call_nanos=_pick(override.tool_call_nanos, pv.tool_call_nanos),
        image_nanos_per_unit=_pick(override.image_nanos_per_unit, pv.image_nanos_per_unit),
        image_nanos_per_kilopixel=_pick(
            override.image_nanos_per_kilopixel, pv.image_nanos_per_kilopixel
        ),
        audio_input_nanos_per_ms=_pick(
            override.audio_input_nanos_per_ms, pv.audio_input_nanos_per_ms
        ),
        audio_output_nanos_per_ms=_pick(
            override.audio_output_nanos_per_ms, pv.audio_output_nanos_per_ms
        ),
        video_nanos_per_ms=_pick(override.video_nanos_per_ms, pv.video_nanos_per_ms),
        embedding_nanos_per_token=_pick(
            override.embedding_nanos_per_token, pv.embedding_nanos_per_token
        ),
        batch_discount_bps=_pick(override.batch_discount_bps, pv.batch_discount_bps),
        long_context_threshold=pv.long_context_threshold,
        long_context_multiplier_bps=pv.long_context_multiplier_bps,
        markup_bps=_pick(override.markup_bps, pv.markup_bps),
        cogs_ratio_bps=pv.cogs_ratio_bps,
        byok_fee_bps=_pick(override.byok_fee_bps, pv.byok_fee_bps),
        byok_flat_fee_nanos=_pick(override.byok_flat_fee_nanos, pv.byok_flat_fee_nanos),
        contract_discount_bps=override.contract_discount_bps,
        pricing_override_id=override.id,
    )


class PricingService:
    def __init__(self, db: Database) -> None:
        self.db = db
        self._cache: dict[str, list[PricingVersion]] = {}
        self._override_cache: dict[tuple[str, str], list[PricingOverride]] = {}

    def clear_cache(self, model: str | None = None, *, org_id: str | None = None) -> None:
        if org_id is not None:
            if model is not None:
                self._override_cache.pop((org_id, model), None)
            else:
                for k in [key for key in self._override_cache if key[0] == org_id]:
                    self._override_cache.pop(k, None)
            return
        if model is None:
            self._cache.clear()
            self._override_cache.clear()
        else:
            self._cache.pop(model, None)

    async def bootstrap_default_catalog(self) -> None:
        epoch = datetime(2025, 1, 1, tzinfo=UTC)
        async with self.db.transaction(lock_keys=["pricing_catalog"]) as session:
            for item in DEFAULT_MODEL_RATES:
                if await session.get(PricingVersion, str(item["id"])) is None:
                    session.add(
                        PricingVersion(
                            id=str(item["id"]),
                            model=str(item["model"]),
                            provider=str(item.get("provider", "custom")),
                            billing_mode=str(item.get("billing_mode", "PER_TOKEN")),
                            input_nanos_per_token=usd_per_mtok_to_nanos_per_token(
                                str(item["input_usd_mtok"])
                            ),
                            output_nanos_per_token=usd_per_mtok_to_nanos_per_token(
                                str(item["output_usd_mtok"])
                            ),
                            cache_write_nanos_per_token=usd_per_mtok_to_nanos_per_token(
                                str(item["cache_write_usd_mtok"])
                            ),
                            cache_read_nanos_per_token=usd_per_mtok_to_nanos_per_token(
                                str(item["cache_read_usd_mtok"])
                            ),
                            reasoning_nanos_per_token=usd_per_mtok_to_nanos_per_token(
                                str(item.get("reasoning_usd_mtok", "0"))
                            ),
                            compute_nanos_per_ms=usd_per_hour_to_nanos_per_ms(
                                str(item.get("compute_usd_per_hour", "0"))
                            ),
                            request_base_nanos=usd_to_nanos(str(item.get("request_base_usd", "0"))),
                            tool_call_nanos=usd_to_nanos(str(item["tool_call_usd"])),
                            image_nanos_per_unit=usd_to_nanos(
                                str(item.get("image_usd_per_unit", "0"))
                            ),
                            image_nanos_per_kilopixel=usd_per_megapixel_to_nanos_per_kilopixel(
                                str(item.get("image_usd_per_megapixel", "0"))
                            ),
                            audio_input_nanos_per_ms=usd_per_minute_to_nanos_per_ms(
                                str(item.get("audio_input_usd_per_minute", "0"))
                            ),
                            audio_output_nanos_per_ms=usd_per_minute_to_nanos_per_ms(
                                str(item.get("audio_output_usd_per_minute", "0"))
                            ),
                            video_nanos_per_ms=usd_per_sec_to_nanos_per_ms(
                                str(item.get("video_usd_per_second", "0"))
                            ),
                            embedding_nanos_per_token=usd_per_mtok_to_nanos_per_token(
                                str(item.get("embedding_usd_mtok", "0"))
                            ),
                            batch_discount_bps=int(item["batch_discount_bps"]),  # type: ignore[arg-type]
                            long_context_threshold=int(item["long_context_threshold"]),  # type: ignore[arg-type]
                            long_context_multiplier_bps=int(item["long_context_multiplier_bps"]),  # type: ignore[arg-type]
                            markup_bps=int(item.get("markup_bps", 0)),  # type: ignore[call-overload]
                            cogs_ratio_bps=int(item.get("cogs_ratio_bps", 10_000)),  # type: ignore[call-overload]
                            byok_fee_bps=int(item.get("byok_fee_bps", 500)),  # type: ignore[call-overload]
                            byok_flat_fee_nanos=usd_to_nanos(
                                str(item.get("byok_flat_fee_usd", "0"))
                            ),
                            effective_from=epoch,
                            effective_to=None,
                        )
                    )
        self.clear_cache()

    async def publish_pricing_version(
        self,
        *,
        model: str,
        input_usd_per_mtok: str = "0",
        output_usd_per_mtok: str = "0",
        cache_write_usd_per_mtok: str = "0",
        cache_read_usd_per_mtok: str = "0",
        effective_from: datetime,
        provider: str | None = None,
        billing_mode: str = "PER_TOKEN",
        reasoning_usd_per_mtok: str = "0",
        compute_usd_per_hour: str = "0",
        request_base_usd: str = "0",
        tool_call_usd: str = "0.01",
        image_usd_per_unit: str = "0",
        image_usd_per_megapixel: str = "0",
        audio_input_usd_per_minute: str = "0",
        audio_output_usd_per_minute: str = "0",
        video_usd_per_second: str = "0",
        embedding_usd_per_mtok: str = "0",
        batch_discount_bps: int = 5000,
        long_context_threshold: int = 0,
        long_context_multiplier_bps: int = 20_000,
        markup_bps: int = 0,
        cogs_ratio_bps: int = 10_000,
        byok_fee_bps: int = 500,
        byok_flat_fee_usd: str = "0",
    ) -> PricingVersion:
        """Publish a new effective-dated price version, closing any open predecessor at `effective_from`."""
        if billing_mode not in VALID_BILLING_MODES:
            raise InvalidRequestError(
                f"Unsupported billing_mode '{billing_mode}'; expected one of {VALID_BILLING_MODES}."
            )
        if not (0 <= batch_discount_bps <= 10_000):
            raise InvalidRequestError("batch_discount_bps must be between 0 and 10000.")
        if long_context_threshold < 0 or long_context_multiplier_bps < 0:
            raise InvalidRequestError("long_context parameters must be non-negative.")
        if markup_bps < 0:
            raise InvalidRequestError("markup_bps must be non-negative.")
        if cogs_ratio_bps < 0:
            raise InvalidRequestError("cogs_ratio_bps must be non-negative.")
        if not (0 <= byok_fee_bps <= 10_000):
            raise InvalidRequestError("byok_fee_bps must be between 0 and 10000.")

        in_nanos = usd_per_mtok_to_nanos_per_token(input_usd_per_mtok)
        out_nanos = usd_per_mtok_to_nanos_per_token(output_usd_per_mtok)
        cw_nanos = usd_per_mtok_to_nanos_per_token(cache_write_usd_per_mtok)
        cr_nanos = usd_per_mtok_to_nanos_per_token(cache_read_usd_per_mtok)
        reas_nanos = usd_per_mtok_to_nanos_per_token(reasoning_usd_per_mtok)
        comp_nanos = usd_per_hour_to_nanos_per_ms(compute_usd_per_hour)
        base_nanos = usd_to_nanos(request_base_usd)
        tool_nanos = usd_to_nanos(tool_call_usd)
        img_unit_nanos = usd_to_nanos(image_usd_per_unit)
        img_kpx_nanos = usd_per_megapixel_to_nanos_per_kilopixel(image_usd_per_megapixel)
        aud_in_nanos = usd_per_minute_to_nanos_per_ms(audio_input_usd_per_minute)
        aud_out_nanos = usd_per_minute_to_nanos_per_ms(audio_output_usd_per_minute)
        vid_nanos = usd_per_sec_to_nanos_per_ms(video_usd_per_second)
        emb_nanos = usd_per_mtok_to_nanos_per_token(embedding_usd_per_mtok)
        byok_flat_nanos = usd_to_nanos(byok_flat_fee_usd)

        for label, rate_val in (
            ("input_usd_per_mtok", in_nanos),
            ("output_usd_per_mtok", out_nanos),
            ("cache_write_usd_per_mtok", cw_nanos),
            ("cache_read_usd_per_mtok", cr_nanos),
            ("reasoning_usd_per_mtok", reas_nanos),
            ("compute_usd_per_hour", comp_nanos),
            ("request_base_usd", base_nanos),
            ("tool_call_usd", tool_nanos),
            ("image_usd_per_unit", img_unit_nanos),
            ("image_usd_per_megapixel", img_kpx_nanos),
            ("audio_input_usd_per_minute", aud_in_nanos),
            ("audio_output_usd_per_minute", aud_out_nanos),
            ("video_usd_per_second", vid_nanos),
            ("embedding_usd_per_mtok", emb_nanos),
            ("byok_flat_fee_usd", byok_flat_nanos),
        ):
            if rate_val < 0:
                raise InvalidRequestError(f"{label} cannot be negative.")

        eff = _norm(effective_from)
        assert eff is not None
        async with self.db.transaction(lock_keys=[f"pricing:{model}"]) as session:
            existing = (
                (
                    await session.execute(
                        select(PricingVersion)
                        .where(PricingVersion.model == model)
                        .order_by(PricingVersion.effective_from.asc())
                    )
                )
                .scalars()
                .all()
            )
            if existing:
                latest = existing[-1]
                latest_start = _norm(latest.effective_from)
                latest_end = _norm(latest.effective_to)
                if latest_start is not None and eff <= latest_start:
                    raise PricingConflictError(
                        f"New pricing effective_from ({eff.isoformat()}) must be strictly after "
                        f"latest version's effective_from ({latest_start.isoformat()}) for model '{model}'."
                    )
                if latest_end is not None and eff < latest_end:
                    raise PricingConflictError(
                        f"New pricing effective_from ({eff.isoformat()}) overlaps closed pricing interval "
                        f"ending at {latest_end.isoformat()} for model '{model}'."
                    )

            resolved_provider = provider or (existing[-1].provider if existing else "custom")
            for pv in existing:
                if pv.effective_to is None and _norm(pv.effective_from) < eff:  # type: ignore[operator]
                    pv.effective_to = eff

            new_pv = PricingVersion(
                id=f"pv_{uuid.uuid4().hex[:14]}",
                model=model,
                provider=resolved_provider,
                billing_mode=billing_mode,
                input_nanos_per_token=in_nanos,
                output_nanos_per_token=out_nanos,
                cache_write_nanos_per_token=cw_nanos,
                cache_read_nanos_per_token=cr_nanos,
                reasoning_nanos_per_token=reas_nanos,
                compute_nanos_per_ms=comp_nanos,
                request_base_nanos=base_nanos,
                tool_call_nanos=tool_nanos,
                image_nanos_per_unit=img_unit_nanos,
                image_nanos_per_kilopixel=img_kpx_nanos,
                audio_input_nanos_per_ms=aud_in_nanos,
                audio_output_nanos_per_ms=aud_out_nanos,
                video_nanos_per_ms=vid_nanos,
                embedding_nanos_per_token=emb_nanos,
                batch_discount_bps=batch_discount_bps,
                long_context_threshold=long_context_threshold,
                long_context_multiplier_bps=long_context_multiplier_bps,
                markup_bps=markup_bps,
                cogs_ratio_bps=cogs_ratio_bps,
                byok_fee_bps=byok_fee_bps,
                byok_flat_fee_nanos=byok_flat_nanos,
                effective_from=eff,
                effective_to=None,
            )
            session.add(new_pv)
            await session.flush()
            self.clear_cache(model)
            return new_pv

    async def _resolve_active_override(
        self,
        *,
        org_id: str,
        model: str,
        ts: datetime,
    ) -> PricingOverride | None:
        for candidate_model in (model, "*"):
            cache_key = (org_id, candidate_model)
            overrides = self._override_cache.get(cache_key)
            if overrides is None:
                async with self.db.session_factory() as session:
                    overrides = list(
                        (
                            await session.execute(
                                select(PricingOverride)
                                .where(
                                    PricingOverride.org_id == org_id,
                                    PricingOverride.model == candidate_model,
                                )
                                .order_by(PricingOverride.effective_from.desc())
                            )
                        )
                        .scalars()
                        .all()
                    )
                self._override_cache[cache_key] = overrides

            for po in overrides:
                start = _norm(po.effective_from)
                end = _norm(po.effective_to)
                if start is not None and start <= ts and (end is None or ts < end):
                    return po
        return None

    async def resolve_rate_with_override(
        self,
        model: str,
        event_timestamp: datetime,
        *,
        org_id: str | None = None,
    ) -> tuple[PricingVersion, PricingOverride | None, TokenPricingRate]:
        ts = _norm(event_timestamp)
        assert ts is not None

        versions = self._cache.get(model)
        if versions is None:
            async with self.db.session_factory() as session:
                versions = list(
                    (
                        await session.execute(
                            select(PricingVersion)
                            .where(PricingVersion.model == model)
                            .order_by(PricingVersion.effective_from.desc())
                        )
                    )
                    .scalars()
                    .all()
                )
            if versions:
                self._cache[model] = versions

        matched_pv: PricingVersion | None = None
        for pv in versions:
            start = _norm(pv.effective_from)
            end = _norm(pv.effective_to)
            if start is not None and start <= ts and (end is None or ts < end):
                matched_pv = pv
                break

        if matched_pv is None:
            raise PricingNotFoundError(
                f"No active pricing version for model '{model}' at {ts.isoformat()}"
            )

        override: PricingOverride | None = None
        if org_id is not None:
            override = await self._resolve_active_override(org_id=org_id, model=model, ts=ts)
        return matched_pv, override, _to_token_rate(matched_pv, override)

    async def resolve_rates_with_base(
        self,
        model: str,
        event_timestamp: datetime,
        *,
        org_id: str | None = None,
    ) -> tuple[PricingVersion, PricingOverride | None, TokenPricingRate, TokenPricingRate]:
        pv, override, customer_rate = await self.resolve_rate_with_override(
            model, event_timestamp, org_id=org_id
        )
        base_rate = customer_rate if override is None else _to_token_rate(pv, None)
        return pv, override, customer_rate, base_rate

    async def resolve_rate(
        self,
        model: str,
        event_timestamp: datetime,
        *,
        org_id: str | None = None,
    ) -> tuple[PricingVersion, TokenPricingRate]:
        pv, _, rate = await self.resolve_rate_with_override(model, event_timestamp, org_id=org_id)
        return pv, rate

    async def publish_pricing_override(
        self,
        *,
        org_id: str,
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
        effective_from: datetime,
    ) -> PricingOverride:
        clean_model = model.strip() or "*"
        if not (0 <= contract_discount_bps <= 10_000):
            raise InvalidRequestError("contract_discount_bps must be between 0 and 10000.")
        if batch_discount_bps is not None and not (0 <= batch_discount_bps <= 10_000):
            raise InvalidRequestError("batch_discount_bps must be between 0 and 10000.")
        if markup_bps is not None and markup_bps < 0:
            raise InvalidRequestError("markup_bps must be non-negative.")
        if byok_fee_bps is not None and not (0 <= byok_fee_bps <= 10_000):
            raise InvalidRequestError("byok_fee_bps must be between 0 and 10000.")

        def _opt_mtok(v: str | None, label: str) -> int | None:
            if v is None:
                return None
            n = usd_per_mtok_to_nanos_per_token(v)
            if n < 0:
                raise InvalidRequestError(f"{label} cannot be negative.")
            return n

        def _opt_usd(v: str | None, label: str) -> int | None:
            if v is None:
                return None
            n = usd_to_nanos(v)
            if n < 0:
                raise InvalidRequestError(f"{label} cannot be negative.")
            return n

        in_n = _opt_mtok(input_usd_per_mtok, "input_usd_per_mtok")
        out_n = _opt_mtok(output_usd_per_mtok, "output_usd_per_mtok")
        cw_n = _opt_mtok(cache_write_usd_per_mtok, "cache_write_usd_per_mtok")
        cr_n = _opt_mtok(cache_read_usd_per_mtok, "cache_read_usd_per_mtok")
        reas_n = _opt_mtok(reasoning_usd_per_mtok, "reasoning_usd_per_mtok")
        emb_n = _opt_mtok(embedding_usd_per_mtok, "embedding_usd_per_mtok")
        base_n = _opt_usd(request_base_usd, "request_base_usd")
        tool_n = _opt_usd(tool_call_usd, "tool_call_usd")
        img_unit_n = _opt_usd(image_usd_per_unit, "image_usd_per_unit")
        byok_flat_n = _opt_usd(byok_flat_fee_usd, "byok_flat_fee_usd")

        comp_n = (
            usd_per_hour_to_nanos_per_ms(compute_usd_per_hour)
            if compute_usd_per_hour is not None
            else None
        )
        img_kpx_n = (
            usd_per_megapixel_to_nanos_per_kilopixel(image_usd_per_megapixel)
            if image_usd_per_megapixel is not None
            else None
        )
        aud_in_n = (
            usd_per_minute_to_nanos_per_ms(audio_input_usd_per_minute)
            if audio_input_usd_per_minute is not None
            else None
        )
        aud_out_n = (
            usd_per_minute_to_nanos_per_ms(audio_output_usd_per_minute)
            if audio_output_usd_per_minute is not None
            else None
        )
        vid_n = (
            usd_per_sec_to_nanos_per_ms(video_usd_per_second)
            if video_usd_per_second is not None
            else None
        )
        for label, opt_val in (
            ("compute_usd_per_hour", comp_n),
            ("image_usd_per_megapixel", img_kpx_n),
            ("audio_input_usd_per_minute", aud_in_n),
            ("audio_output_usd_per_minute", aud_out_n),
            ("video_usd_per_second", vid_n),
        ):
            if opt_val is not None and opt_val < 0:
                raise InvalidRequestError(f"{label} cannot be negative.")

        has_any_rate = any(
            x is not None
            for x in (
                in_n,
                out_n,
                cw_n,
                cr_n,
                reas_n,
                comp_n,
                base_n,
                tool_n,
                img_unit_n,
                img_kpx_n,
                aud_in_n,
                aud_out_n,
                vid_n,
                emb_n,
                batch_discount_bps,
                markup_bps,
                byok_fee_bps,
                byok_flat_n,
            )
        )
        if contract_discount_bps == 0 and not has_any_rate:
            raise InvalidRequestError(
                "PricingOverride must specify contract_discount_bps > 0 or at least one custom rate."
            )

        eff = _norm(effective_from)
        assert eff is not None

        async with self.db.transaction(
            lock_keys=[org_id, f"pricing_override:{org_id}:{clean_model}"]
        ) as session:
            if await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")

            existing = list(
                (
                    await session.execute(
                        select(PricingOverride)
                        .where(
                            PricingOverride.org_id == org_id,
                            PricingOverride.model == clean_model,
                        )
                        .order_by(PricingOverride.effective_from.asc())
                    )
                )
                .scalars()
                .all()
            )
            if existing:
                latest = existing[-1]
                latest_start = _norm(latest.effective_from)
                latest_end = _norm(latest.effective_to)
                if latest_start is not None and eff <= latest_start:
                    raise PricingConflictError(
                        f"New pricing override effective_from ({eff.isoformat()}) must be strictly "
                        f"after latest override's effective_from ({latest_start.isoformat()}) "
                        f"for org '{org_id}' model '{clean_model}'."
                    )
                if latest_end is not None and eff < latest_end:
                    raise PricingConflictError(
                        f"New pricing override effective_from ({eff.isoformat()}) overlaps closed "
                        f"interval ending at {latest_end.isoformat()}."
                    )

            for po in existing:
                if po.effective_to is None and _norm(po.effective_from) < eff:  # type: ignore[operator]
                    po.effective_to = eff

            new_po = PricingOverride(
                id=f"po_{uuid.uuid4().hex[:16]}",
                org_id=org_id,
                model=clean_model,
                description=description.strip()[:256],
                contract_discount_bps=contract_discount_bps,
                input_nanos_per_token=in_n,
                output_nanos_per_token=out_n,
                cache_write_nanos_per_token=cw_n,
                cache_read_nanos_per_token=cr_n,
                reasoning_nanos_per_token=reas_n,
                compute_nanos_per_ms=comp_n,
                request_base_nanos=base_n,
                tool_call_nanos=tool_n,
                image_nanos_per_unit=img_unit_n,
                image_nanos_per_kilopixel=img_kpx_n,
                audio_input_nanos_per_ms=aud_in_n,
                audio_output_nanos_per_ms=aud_out_n,
                video_nanos_per_ms=vid_n,
                embedding_nanos_per_token=emb_n,
                batch_discount_bps=batch_discount_bps,
                markup_bps=markup_bps,
                byok_fee_bps=byok_fee_bps,
                byok_flat_fee_nanos=byok_flat_n,
                effective_from=eff,
                effective_to=None,
            )
            session.add(new_po)
            await session.flush()
            self.clear_cache(clean_model, org_id=org_id)
            return new_po

    async def list_pricing_overrides(self, *, org_id: str) -> list[PricingOverride]:
        async with self.db.session_factory() as session:
            if await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            rows = (
                (
                    await session.execute(
                        select(PricingOverride)
                        .where(PricingOverride.org_id == org_id)
                        .order_by(
                            PricingOverride.model.asc(),
                            PricingOverride.effective_from.desc(),
                        )
                    )
                )
                .scalars()
                .all()
            )
            return list(rows)

    async def publish_volume_discount_tiers(
        self,
        *,
        org_id: str | None = None,
        period_type: str = "MONTHLY",
        tiers: list[tuple[int, int]],
        effective_from: datetime,
    ) -> list[VolumeDiscountTier]:
        clean_period = period_type.strip().upper()
        if clean_period not in VALID_VOLUME_TIER_PERIODS:
            raise InvalidRequestError(
                f"Unsupported volume tier period_type '{period_type}'; expected {VALID_VOLUME_TIER_PERIODS}."
            )
        if not tiers:
            raise InvalidRequestError("At least one volume discount tier must be provided.")

        ordered = sorted(tiers, key=lambda pair: pair[0])
        seen_mins: set[int] = set()
        for min_nanos, disc_bps in ordered:
            if min_nanos < 0:
                raise InvalidRequestError("Volume tier min_spend_usd must be >= 0.")
            if not (0 <= disc_bps <= 10_000):
                raise InvalidRequestError("Volume tier discount_bps must be between 0 and 10000.")
            if min_nanos in seen_mins:
                raise InvalidRequestError(
                    f"Duplicate volume tier threshold min_spend_nanos={min_nanos}."
                )
            seen_mins.add(min_nanos)

        eff = _norm(effective_from)
        assert eff is not None
        lock_key = f"vol_tiers:{org_id or 'global'}:{clean_period}"
        lock_keys = [org_id, lock_key] if org_id is not None else [lock_key]

        async with self.db.transaction(lock_keys=lock_keys) as session:
            if org_id is not None and await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")

            stmt = select(VolumeDiscountTier).where(
                VolumeDiscountTier.period_type == clean_period,
                VolumeDiscountTier.org_id == org_id
                if org_id is not None
                else VolumeDiscountTier.org_id.is_(None),
            )
            existing = list(
                (await session.execute(stmt.order_by(VolumeDiscountTier.effective_from.asc())))
                .scalars()
                .all()
            )
            if existing:
                latest_start = _norm(existing[-1].effective_from)
                if latest_start is not None and eff <= latest_start:
                    raise PricingConflictError(
                        f"New volume tier schedule effective_from ({eff.isoformat()}) must be "
                        f"strictly after latest schedule ({latest_start.isoformat()})."
                    )
                for row in existing:
                    if row.effective_to is None and _norm(row.effective_from) < eff:  # type: ignore[operator]
                        row.effective_to = eff

            created: list[VolumeDiscountTier] = []
            for min_nanos, disc_bps in ordered:
                vdt = VolumeDiscountTier(
                    id=f"vdt_{uuid.uuid4().hex[:16]}",
                    org_id=org_id,
                    period_type=clean_period,
                    min_spend_nanos=min_nanos,
                    discount_bps=disc_bps,
                    effective_from=eff,
                    effective_to=None,
                )
                session.add(vdt)
                created.append(vdt)
            await session.flush()
            return created

    async def list_volume_discount_tiers(
        self,
        *,
        org_id: str | None = None,
    ) -> list[VolumeDiscountTier]:
        async with self.db.session_factory() as session:
            if org_id is not None and await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            stmt = select(VolumeDiscountTier).where(
                VolumeDiscountTier.org_id == org_id
                if org_id is not None
                else VolumeDiscountTier.org_id.is_(None)
            )
            rows = (
                (
                    await session.execute(
                        stmt.order_by(
                            VolumeDiscountTier.period_type.asc(),
                            VolumeDiscountTier.effective_from.desc(),
                            VolumeDiscountTier.min_spend_nanos.asc(),
                        )
                    )
                )
                .scalars()
                .all()
            )
            return list(rows)

    async def get_active_volume_brackets_in_tx(
        self,
        session: AsyncSession,
        *,
        org_id: str,
        as_of: datetime,
    ) -> tuple[str | None, list[GraduatedBracket]]:
        ts = _norm(as_of)
        assert ts is not None

        for scope_org in (org_id, None):
            stmt = (
                select(VolumeDiscountTier)
                .where(
                    VolumeDiscountTier.org_id == scope_org
                    if scope_org is not None
                    else VolumeDiscountTier.org_id.is_(None),
                    VolumeDiscountTier.effective_from <= ts,
                )
                .order_by(VolumeDiscountTier.min_spend_nanos.asc())
            )
            rows = [
                r
                for r in (await session.execute(stmt)).scalars().all()
                if r.effective_to is None or (_norm(r.effective_to) or ts) > ts
            ]
            if not rows:
                continue
            # Prefer DAILY schedule if configured for this scope, otherwise MONTHLY
            daily = [r for r in rows if r.period_type == "DAILY"]
            chosen = daily if daily else [r for r in rows if r.period_type == "MONTHLY"]
            if chosen:
                return chosen[0].period_type, [
                    GraduatedBracket(
                        min_spend_nanos=r.min_spend_nanos,
                        discount_bps=r.discount_bps,
                    )
                    for r in chosen
                ]
        return None, []

    async def estimate_cost(
        self,
        model: str,
        *,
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
        as_of: datetime | None = None,
        org_id: str | None = None,
    ) -> tuple[PricingVersion, UsageCostBreakdown]:
        """Compute an exact pre-flight cost, COGS & gross-margin estimate."""
        ts = _norm(as_of) or datetime.now(UTC)
        resolved_kpx = image_kilopixels + (
            megapixels_to_kilopixels(image_megapixels) if image_megapixels is not None else 0
        )
        pv, _, rate, base_rate = await self.resolve_rates_with_base(model, ts, org_id=org_id)
        try:
            breakdown = compute_usage_cost(
                rate,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                reasoning_tokens=reasoning_tokens,
                cache_creation_input_tokens=cache_creation_input_tokens,
                cache_read_input_tokens=cache_read_input_tokens,
                compute_ms=compute_ms,
                tool_calls=tool_calls,
                image_count=image_count,
                image_kilopixels=resolved_kpx,
                audio_input_ms=audio_input_ms,
                audio_output_ms=audio_output_ms,
                video_ms=video_ms,
                embedding_tokens=embedding_tokens,
                is_batch=is_batch,
                is_byok=is_byok,
                base_cogs_rate=base_rate,
            )
        except ValueError as exc:
            raise InvalidRequestError(str(exc)) from exc
        return pv, breakdown

    async def list_versions(self) -> list[PricingVersion]:
        async with self.db.session_factory() as session:
            rows = (
                (
                    await session.execute(
                        select(PricingVersion).order_by(
                            PricingVersion.provider.asc(),
                            PricingVersion.model.asc(),
                            PricingVersion.effective_from.desc(),
                        )
                    )
                )
                .scalars()
                .all()
            )
            return list(rows)
