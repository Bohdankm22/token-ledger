"""Exact integer nanodollar arithmetic for universal AI & OSS model billing — zero float drift.

1 USD = 1,000,000,000 nanodollars (1e9).
1 USD cent = 10,000,000 nanodollars (1e7).
$1.00 per 1,000,000 tokens = 1,000 nanodollars per token.
$0.08 per 1,000,000 tokens = 80 nanodollars per token (40 nanos after 50% batch discount).
$3.60 per GPU-hour (H100) = $0.001 per GPU-second = 1,000 nanodollars per millisecond.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

NANO_PER_USD = 1_000_000_000
NANO_PER_CENT = 10_000_000
MS_PER_HOUR = 3_600_000
MS_PER_MINUTE = 60_000
KILOPIXELS_PER_MEGAPIXEL = 1_000
BPS_DENOMINATOR = 10_000


def usd_to_nanos(amount_usd: str | Decimal | int) -> int:
    """Convert a string/Decimal/int USD amount to exact integer nanodollars.

    Floats are deliberately rejected to prevent binary representation bugs.
    """
    if isinstance(amount_usd, float):
        raise TypeError("Floats are prohibited in financial math; pass str, int, or Decimal.")
    dec = Decimal(str(amount_usd))
    scaled = (dec * Decimal(NANO_PER_USD)).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(scaled)


def cents_to_nanos(cents: int) -> int:
    if not isinstance(cents, int) or isinstance(cents, bool):
        raise TypeError("cents must be an int")
    return cents * NANO_PER_CENT


def nanos_to_usd_str(nanos: int, precision: int = 6) -> str:
    """Format integer nanodollars cleanly as a fixed-precision USD string."""
    dec = Decimal(nanos) / Decimal(NANO_PER_USD)
    quant = Decimal("10") ** (-precision)
    return f"{dec.quantize(quant, rounding=ROUND_HALF_UP)}"


def usd_per_mtok_to_nanos_per_token(usd_per_million_tokens: str | Decimal | int) -> int:
    """Convert '$X per 1M tokens' to exact integer nanodollars per single token."""
    if isinstance(usd_per_million_tokens, float):
        raise TypeError("Pass str, int, or Decimal for token pricing.")
    dec = Decimal(str(usd_per_million_tokens))
    # $1 / 1,000,000 tokens = 1,000 nanodollars / token
    scaled = (dec * Decimal(1_000)).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(scaled)


def usd_per_hour_to_nanos_per_ms(usd_per_hour: str | Decimal | int) -> int:
    """Convert '$X per GPU/compute hour' to exact integer nanodollars per millisecond.

    Example: $3.60 / GPU-hr = 3,600,000,000 nanos / 3,600,000 ms = 1,000 nanos/ms.
    """
    if isinstance(usd_per_hour, float):
        raise TypeError("Pass str, int, or Decimal for hourly compute pricing.")
    dec = Decimal(str(usd_per_hour))
    scaled = ((dec * Decimal(NANO_PER_USD)) / Decimal(MS_PER_HOUR)).quantize(
        Decimal("1"), rounding=ROUND_HALF_UP
    )
    return int(scaled)


def usd_per_sec_to_nanos_per_ms(usd_per_second: str | Decimal | int) -> int:
    """Convert '$X per GPU/compute/video second' to exact integer nanodollars per millisecond."""
    if isinstance(usd_per_second, float):
        raise TypeError("Pass str, int, or Decimal for per-second compute pricing.")
    dec = Decimal(str(usd_per_second))
    scaled = (dec * Decimal(1_000_000)).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(scaled)


def usd_per_minute_to_nanos_per_ms(usd_per_minute: str | Decimal | int) -> int:
    """Convert '$X per audio/voice minute' to exact integer nanodollars per millisecond.

    Example: $0.006 / min (Whisper) = 6,000,000 nanos / 60,000 ms = 100 nanos/ms.
    """
    if isinstance(usd_per_minute, float):
        raise TypeError("Pass str, int, or Decimal for per-minute audio/video pricing.")
    dec = Decimal(str(usd_per_minute))
    scaled = ((dec * Decimal(NANO_PER_USD)) / Decimal(MS_PER_MINUTE)).quantize(
        Decimal("1"), rounding=ROUND_HALF_UP
    )
    return int(scaled)


def usd_per_megapixel_to_nanos_per_kilopixel(usd_per_megapixel: str | Decimal | int) -> int:
    """Convert '$X per megapixel' to exact integer nanodollars per kilopixel (1 MP = 1,000 kpx).

    Example: $0.05 / MP (Flux 1.1 Pro) = 50,000,000 nanos / 1,000 kpx = 50,000 nanos/kpx.
    """
    if isinstance(usd_per_megapixel, float):
        raise TypeError("Pass str, int, or Decimal for per-megapixel image pricing.")
    dec = Decimal(str(usd_per_megapixel))
    scaled = ((dec * Decimal(NANO_PER_USD)) / Decimal(KILOPIXELS_PER_MEGAPIXEL)).quantize(
        Decimal("1"), rounding=ROUND_HALF_UP
    )
    return int(scaled)


def megapixels_to_kilopixels(megapixels: str | Decimal | int) -> int:
    """Convert a decimal megapixel string/Decimal/int (e.g. '2.0736' HD) to integer kilopixels."""
    if isinstance(megapixels, float):
        raise TypeError("Floats are prohibited; pass str, int, or Decimal for image_megapixels.")
    dec = Decimal(str(megapixels))
    scaled = (dec * Decimal(KILOPIXELS_PER_MEGAPIXEL)).quantize(
        Decimal("1"), rounding=ROUND_HALF_UP
    )
    return int(scaled)


def apply_bps(amount_nanos: int, bps: int) -> int:
    """Apply basis-points multiplier (e.g., 5000 bps = 50%, 20000 bps = 2.0x) with half-up integer rounding."""
    if amount_nanos < 0 or bps < 0:
        raise ValueError("amount_nanos and bps must be non-negative")
    return (amount_nanos * bps + (BPS_DENOMINATOR // 2)) // BPS_DENOMINATOR


@dataclass(frozen=True)
class TokenPricingRate:
    model: str
    input_nanos_per_token: int
    output_nanos_per_token: int
    cache_write_nanos_per_token: int = 0
    cache_read_nanos_per_token: int = 0
    reasoning_nanos_per_token: int = 0
    compute_nanos_per_ms: int = 0
    request_base_nanos: int = 0
    tool_call_nanos: int = 0
    image_nanos_per_unit: int = 0
    image_nanos_per_kilopixel: int = 0
    audio_input_nanos_per_ms: int = 0
    audio_output_nanos_per_ms: int = 0
    video_nanos_per_ms: int = 0
    embedding_nanos_per_token: int = 0
    batch_discount_bps: int = 5000
    long_context_threshold: int = 200_000
    long_context_multiplier_bps: int = 20_000
    provider: str = "custom"
    billing_mode: str = "PER_TOKEN"


@dataclass(frozen=True)
class UsageCostBreakdown:
    input_nanos: int
    output_nanos: int
    cache_write_nanos: int
    cache_read_nanos: int
    tool_call_nanos: int
    long_context_applied: bool
    batch_discount_applied: bool
    total_nanos: int
    reasoning_nanos: int = 0
    compute_nanos: int = 0
    request_base_nanos: int = 0
    image_nanos: int = 0
    audio_input_nanos: int = 0
    audio_output_nanos: int = 0
    video_nanos: int = 0
    embedding_nanos: int = 0


def compute_usage_cost(
    rate: TokenPricingRate,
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
    audio_input_ms: int = 0,
    audio_output_ms: int = 0,
    video_ms: int = 0,
    embedding_tokens: int = 0,
    is_batch: bool = False,
) -> UsageCostBreakdown:
    """Compute exact nanodollar cost across any frontier LLM, multimodal, or OSS GPU model."""
    for name, val in [
        ("input_tokens", input_tokens),
        ("output_tokens", output_tokens),
        ("reasoning_tokens", reasoning_tokens),
        ("cache_creation_input_tokens", cache_creation_input_tokens),
        ("cache_read_input_tokens", cache_read_input_tokens),
        ("compute_ms", compute_ms),
        ("tool_calls", tool_calls),
        ("image_count", image_count),
        ("image_kilopixels", image_kilopixels),
        ("audio_input_ms", audio_input_ms),
        ("audio_output_ms", audio_output_ms),
        ("video_ms", video_ms),
        ("embedding_tokens", embedding_tokens),
    ]:
        if val < 0:
            raise ValueError(f"{name} cannot be negative: {val}")

    total_prompt_tokens = input_tokens + cache_creation_input_tokens + cache_read_input_tokens
    long_context = (
        rate.long_context_threshold > 0 and total_prompt_tokens > rate.long_context_threshold
    )

    effective_reasoning_rate = (
        rate.reasoning_nanos_per_token
        if rate.reasoning_nanos_per_token > 0
        else rate.output_nanos_per_token
    )
    effective_embedding_rate = (
        rate.embedding_nanos_per_token
        if rate.embedding_nanos_per_token > 0
        else rate.input_nanos_per_token
    )

    in_cost = input_tokens * rate.input_nanos_per_token
    out_cost = output_tokens * rate.output_nanos_per_token
    reas_cost = reasoning_tokens * effective_reasoning_rate
    cw_cost = cache_creation_input_tokens * rate.cache_write_nanos_per_token
    cr_cost = cache_read_input_tokens * rate.cache_read_nanos_per_token
    comp_cost = compute_ms * rate.compute_nanos_per_ms
    base_cost = rate.request_base_nanos
    tool_cost = tool_calls * rate.tool_call_nanos
    img_cost = (
        image_count * rate.image_nanos_per_unit + image_kilopixels * rate.image_nanos_per_kilopixel
    )
    aud_in_cost = audio_input_ms * rate.audio_input_nanos_per_ms
    aud_out_cost = audio_output_ms * rate.audio_output_nanos_per_ms
    vid_cost = video_ms * rate.video_nanos_per_ms
    emb_cost = embedding_tokens * effective_embedding_rate

    if long_context:
        in_cost = apply_bps(in_cost, rate.long_context_multiplier_bps)
        out_cost = apply_bps(out_cost, rate.long_context_multiplier_bps)
        reas_cost = apply_bps(reas_cost, rate.long_context_multiplier_bps)
        cw_cost = apply_bps(cw_cost, rate.long_context_multiplier_bps)
        cr_cost = apply_bps(cr_cost, rate.long_context_multiplier_bps)

    if is_batch:
        keep_bps = BPS_DENOMINATOR - rate.batch_discount_bps
        in_cost = apply_bps(in_cost, keep_bps)
        out_cost = apply_bps(out_cost, keep_bps)
        reas_cost = apply_bps(reas_cost, keep_bps)
        cw_cost = apply_bps(cw_cost, keep_bps)
        cr_cost = apply_bps(cr_cost, keep_bps)
        comp_cost = apply_bps(comp_cost, keep_bps)
        img_cost = apply_bps(img_cost, keep_bps)
        aud_in_cost = apply_bps(aud_in_cost, keep_bps)
        aud_out_cost = apply_bps(aud_out_cost, keep_bps)
        vid_cost = apply_bps(vid_cost, keep_bps)
        emb_cost = apply_bps(emb_cost, keep_bps)

    total = (
        in_cost
        + out_cost
        + reas_cost
        + cw_cost
        + cr_cost
        + comp_cost
        + base_cost
        + tool_cost
        + img_cost
        + aud_in_cost
        + aud_out_cost
        + vid_cost
        + emb_cost
    )
    return UsageCostBreakdown(
        input_nanos=in_cost,
        output_nanos=out_cost,
        reasoning_nanos=reas_cost,
        cache_write_nanos=cw_cost,
        cache_read_nanos=cr_cost,
        compute_nanos=comp_cost,
        request_base_nanos=base_cost,
        tool_call_nanos=tool_cost,
        image_nanos=img_cost,
        audio_input_nanos=aud_in_cost,
        audio_output_nanos=aud_out_cost,
        video_nanos=vid_cost,
        embedding_nanos=emb_cost,
        long_context_applied=long_context,
        batch_discount_applied=is_batch,
        total_nanos=total,
    )


# Backward-compatible alias for earlier callers and tests
compute_claude_usage_cost = compute_usage_cost
