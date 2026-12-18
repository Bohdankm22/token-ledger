"""Provider-agnostic usage extraction and token normalization without double-charging.

Critical cross-provider accounting invariant:
- OpenAI (Chat Completions & Responses API), vLLM, SGLang, LiteLLM, DeepSeek, and Google Gemini
  include cached prompt tokens inside `prompt_tokens` / `input_tokens` / `prompt_token_count`, and
  OpenAI/vLLM/DeepSeek include `reasoning_tokens` inside `completion_tokens` / `output_tokens`.
- Anthropic reports `input_tokens`, `cache_creation_input_tokens`, and `cache_read_input_tokens`
  as disjoint (additive) buckets.

`extract_usage()` normalizes every provider's response into disjoint buckets:
- `input_tokens`: strictly uncached input tokens
- `cache_creation_input_tokens`: cache write tokens
- `cache_read_input_tokens`: cache hit / prefix-cache read tokens
- `output_tokens`: visible non-reasoning completion tokens
- `reasoning_tokens`: thinking / chain-of-thought tokens
- `compute_ms`: wall-clock or runtime-reported inference duration in milliseconds
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


def _get(obj: Any, key: str, default: Any = None) -> Any:
    if obj is None:
        return default
    if isinstance(obj, dict):
        val = obj.get(key, default)
        return default if val is None else val
    val = getattr(obj, key, default)
    return default if val is None else val


def _has(obj: Any, key: str) -> bool:
    if obj is None:
        return False
    if isinstance(obj, dict):
        return key in obj and obj[key] is not None
    return getattr(obj, key, None) is not None


@dataclass(frozen=True)
class NormalizedUsage:
    input_tokens: int = 0
    output_tokens: int = 0
    reasoning_tokens: int = 0
    cache_creation_input_tokens: int = 0
    cache_read_input_tokens: int = 0
    compute_ms: int = 0
    image_count: int = 0
    image_kilopixels: int = 0
    audio_input_ms: int = 0
    audio_output_ms: int = 0
    video_ms: int = 0
    embedding_tokens: int = 0
    request_id: str | None = None
    provider: str = "custom"


def extract_usage(
    response: Any,
    *,
    provider: str = "auto",
    elapsed_ms: int = 0,
    default_request_id: str | None = None,
) -> NormalizedUsage:
    """Extract disjoint token & compute-time buckets from any commercial or OSS AI response."""
    safe_elapsed = max(0, int(elapsed_ms))
    if response is None:
        return NormalizedUsage(
            compute_ms=safe_elapsed,
            request_id=default_request_id,
            provider="custom" if provider == "auto" else provider,
        )

    req_id_raw = (
        _get(response, "id")
        or _get(response, "response_id")
        or _get(response, "request_id")
        or default_request_id
    )
    req_id = str(req_id_raw) if req_id_raw is not None else None

    # 1. Google Gemini (`usage_metadata` with `prompt_token_count` / `candidates_token_count`)
    usage_meta = _get(response, "usage_metadata")
    if provider in ("google", "gemini") or (provider == "auto" and usage_meta is not None):
        meta = usage_meta if usage_meta is not None else response
        prompt_total = int(_get(meta, "prompt_token_count", 0) or 0)
        cached = int(_get(meta, "cached_content_token_count", 0) or 0)
        candidates = int(_get(meta, "candidates_token_count", 0) or 0)
        thoughts = int(_get(meta, "thoughts_token_count", 0) or 0)
        return NormalizedUsage(
            input_tokens=max(0, prompt_total - cached),
            output_tokens=max(0, candidates),
            reasoning_tokens=max(0, thoughts),
            cache_creation_input_tokens=0,
            cache_read_input_tokens=max(0, cached),
            compute_ms=safe_elapsed,
            request_id=req_id,
            provider="google" if provider == "auto" else provider,
        )

    # 2. Native Ollama (`/api/chat` or `/api/generate` with `prompt_eval_count` / `eval_count` / `total_duration`)
    is_native_ollama = (
        _has(response, "prompt_eval_count")
        or _has(response, "eval_count")
        or _has(response, "total_duration")
    )
    if provider == "ollama" or (provider == "auto" and is_native_ollama):
        in_tok = int(_get(response, "prompt_eval_count", 0) or 0)
        out_tok = int(_get(response, "eval_count", 0) or 0)
        dur_ns = int(_get(response, "total_duration", 0) or 0)
        comp_ms = (dur_ns // 1_000_000) if dur_ns > 0 else safe_elapsed
        return NormalizedUsage(
            input_tokens=max(0, in_tok),
            output_tokens=max(0, out_tok),
            compute_ms=max(0, comp_ms),
            request_id=req_id,
            provider="ollama-local" if provider == "auto" else provider,
        )

    usage = _get(response, "usage")
    # OpenAI Images API (`data: [{b64_json/url}]` without `choices` or `embedding`)
    data_list = _get(response, "data")
    is_embedding_list = (
        isinstance(data_list, list)
        and len(data_list) > 0
        and _get(data_list[0], "object") == "embedding"
    )
    if is_embedding_list and usage is not None:
        emb_tok = int(_get(usage, "prompt_tokens", 0) or _get(usage, "total_tokens", 0) or 0)
        return NormalizedUsage(
            embedding_tokens=max(0, emb_tok),
            compute_ms=safe_elapsed,
            request_id=req_id,
            provider="openai" if provider == "auto" else provider,
        )

    is_image_gen_response = (
        isinstance(data_list, list)
        and len(data_list) > 0
        and (_has(data_list[0], "b64_json") or _has(data_list[0], "url"))
        and not _has(response, "choices")
    )
    if is_image_gen_response:
        in_tok = int(_get(usage, "input_tokens", 0) or 0) if usage is not None else 0
        return NormalizedUsage(
            input_tokens=max(0, in_tok),
            image_count=len(data_list),
            compute_ms=safe_elapsed,
            request_id=req_id,
            provider="openai" if provider == "auto" else provider,
        )

    if usage is None:
        return NormalizedUsage(
            compute_ms=safe_elapsed,
            request_id=req_id,
            provider="custom" if provider == "auto" else provider,
        )

    # 3. Anthropic Messages API (disjoint `input_tokens`, `cache_creation_input_tokens`, `cache_read_input_tokens`)
    is_openai_responses = (
        _get(response, "object") == "response"
        or _has(usage, "input_tokens_details")
        or _has(usage, "output_tokens_details")
    )
    is_anthropic = provider == "anthropic" or (
        provider == "auto"
        and not is_openai_responses
        and (
            _get(response, "type") == "message"
            or _has(usage, "cache_creation_input_tokens")
            or _has(usage, "cache_read_input_tokens")
            or (_has(usage, "input_tokens") and not _has(usage, "prompt_tokens"))
        )
    )
    if is_anthropic:
        return NormalizedUsage(
            input_tokens=max(0, int(_get(usage, "input_tokens", 0) or 0)),
            output_tokens=max(0, int(_get(usage, "output_tokens", 0) or 0)),
            reasoning_tokens=max(0, int(_get(usage, "reasoning_tokens", 0) or 0)),
            cache_creation_input_tokens=max(
                0, int(_get(usage, "cache_creation_input_tokens", 0) or 0)
            ),
            cache_read_input_tokens=max(0, int(_get(usage, "cache_read_input_tokens", 0) or 0)),
            compute_ms=safe_elapsed,
            request_id=req_id,
            provider="anthropic",
        )

    # 4. OpenAI Responses API (`input_tokens` includes `input_tokens_details.cached_tokens`,
    #    `output_tokens` includes `output_tokens_details.reasoning_tokens`)
    if is_openai_responses or (_has(usage, "input_tokens") and not _has(usage, "prompt_tokens")):
        raw_in = int(_get(usage, "input_tokens", 0) or 0)
        raw_out = int(_get(usage, "output_tokens", 0) or 0)
        in_details = _get(usage, "input_tokens_details")
        out_details = _get(usage, "output_tokens_details")
        cached = int(_get(in_details, "cached_tokens", 0) or 0)
        reasoning = int(_get(out_details, "reasoning_tokens", 0) or 0)
        return NormalizedUsage(
            input_tokens=max(0, raw_in - cached),
            output_tokens=max(0, raw_out - reasoning),
            reasoning_tokens=max(0, reasoning),
            cache_creation_input_tokens=0,
            cache_read_input_tokens=max(0, cached),
            compute_ms=safe_elapsed,
            request_id=req_id,
            provider="openai" if provider == "auto" else provider,
        )

    # 5. OpenAI Chat Completions & OpenAI-Compatible OSS Servers (vLLM, SGLang, Ollama /v1,
    #    TGI, LiteLLM, Together, Fireworks, Groq, OpenRouter, DeepSeek, Mistral, Azure)
    prompt_total = int(_get(usage, "prompt_tokens", 0) or 0)
    completion_total = int(_get(usage, "completion_tokens", 0) or 0)
    prompt_details = _get(usage, "prompt_tokens_details")
    completion_details = _get(usage, "completion_tokens_details")

    cached_read = int(
        _get(prompt_details, "cached_tokens", 0) or _get(usage, "prompt_cache_hit_tokens", 0) or 0
    )
    reasoning_tok = int(
        _get(completion_details, "reasoning_tokens", 0) or _get(usage, "reasoning_tokens", 0) or 0
    )

    return NormalizedUsage(
        input_tokens=max(0, prompt_total - cached_read),
        output_tokens=max(0, completion_total - reasoning_tok),
        reasoning_tokens=max(0, reasoning_tok),
        cache_creation_input_tokens=0,
        cache_read_input_tokens=max(0, cached_read),
        compute_ms=safe_elapsed,
        request_id=req_id,
        provider="openai" if provider == "auto" else provider,
    )
