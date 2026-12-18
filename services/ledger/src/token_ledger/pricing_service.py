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

from token_ledger.db import Database
from token_ledger.errors import InvalidRequestError, PricingConflictError, PricingNotFoundError
from token_ledger.models import PricingVersion
from token_ledger.money import (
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


def _to_token_rate(pv: PricingVersion) -> TokenPricingRate:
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
    )


class PricingService:
    def __init__(self, db: Database) -> None:
        self.db = db
        self._cache: dict[str, list[PricingVersion]] = {}

    def clear_cache(self, model: str | None = None) -> None:
        if model is None:
            self._cache.clear()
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
                effective_from=eff,
                effective_to=None,
            )
            session.add(new_pv)
            await session.flush()
            self.clear_cache(model)
            return new_pv

    async def resolve_rate(
        self, model: str, event_timestamp: datetime
    ) -> tuple[PricingVersion, TokenPricingRate]:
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

        for pv in versions:
            start = _norm(pv.effective_from)
            end = _norm(pv.effective_to)
            if start is not None and start <= ts and (end is None or ts < end):
                return pv, _to_token_rate(pv)
        raise PricingNotFoundError(
            f"No active pricing version for model '{model}' at {ts.isoformat()}"
        )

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
        as_of: datetime | None = None,
    ) -> tuple[PricingVersion, UsageCostBreakdown]:
        """Compute an exact pre-flight cost estimate for any LLM, multimodal, or OSS GPU model."""
        ts = _norm(as_of) or datetime.now(UTC)
        resolved_kpx = image_kilopixels + (
            megapixels_to_kilopixels(image_megapixels) if image_megapixels is not None else 0
        )
        pv, rate = await self.resolve_rate(model, ts)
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
