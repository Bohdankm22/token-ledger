"""Exact integer nanodollar arithmetic — zero floating-point drift in billing math.

1 USD = 1,000,000,000 nanodollars (1e9).
1 USD cent = 10,000,000 nanodollars (1e7).
$1.00 per 1,000,000 tokens = 1,000 nanodollars per token.
$0.08 per 1,000,000 tokens = 80 nanodollars per token (exact integer even after 50% batch discount = 40).
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

NANO_PER_USD = 1_000_000_000
NANO_PER_CENT = 10_000_000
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
    cache_write_nanos_per_token: int
    cache_read_nanos_per_token: int
    tool_call_nanos: int = 0
    batch_discount_bps: int = 5000
    long_context_threshold: int = 200_000
    long_context_multiplier_bps: int = 20_000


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


def compute_claude_usage_cost(
    rate: TokenPricingRate,
    *,
    input_tokens: int,
    output_tokens: int,
    cache_creation_input_tokens: int = 0,
    cache_read_input_tokens: int = 0,
    tool_calls: int = 0,
    is_batch: bool = False,
) -> UsageCostBreakdown:
    """Compute exact nanodollar cost for an Anthropic Messages API usage payload.

    Follows Claude API pricing mechanics:
    - Prompt cache writes (typically 1.25x input) and cache reads (typically 0.1x input) priced separately.
    - Long-context tier multiplier applies to token costs when total prompt tokens exceed threshold.
    - Batch API applies batch_discount_bps (50% off token rates).
    - Tool calls (e.g., web search) billed per unit.
    """
    for name, val in [
        ("input_tokens", input_tokens),
        ("output_tokens", output_tokens),
        ("cache_creation_input_tokens", cache_creation_input_tokens),
        ("cache_read_input_tokens", cache_read_input_tokens),
        ("tool_calls", tool_calls),
    ]:
        if val < 0:
            raise ValueError(f"{name} cannot be negative: {val}")

    total_prompt_tokens = input_tokens + cache_creation_input_tokens + cache_read_input_tokens
    long_context = (
        rate.long_context_threshold > 0 and total_prompt_tokens > rate.long_context_threshold
    )

    in_cost = input_tokens * rate.input_nanos_per_token
    out_cost = output_tokens * rate.output_nanos_per_token
    cw_cost = cache_creation_input_tokens * rate.cache_write_nanos_per_token
    cr_cost = cache_read_input_tokens * rate.cache_read_nanos_per_token
    tool_cost = tool_calls * rate.tool_call_nanos

    if long_context:
        in_cost = apply_bps(in_cost, rate.long_context_multiplier_bps)
        out_cost = apply_bps(out_cost, rate.long_context_multiplier_bps)
        cw_cost = apply_bps(cw_cost, rate.long_context_multiplier_bps)
        cr_cost = apply_bps(cr_cost, rate.long_context_multiplier_bps)

    if is_batch:
        keep_bps = BPS_DENOMINATOR - rate.batch_discount_bps
        in_cost = apply_bps(in_cost, keep_bps)
        out_cost = apply_bps(out_cost, keep_bps)
        cw_cost = apply_bps(cw_cost, keep_bps)
        cr_cost = apply_bps(cr_cost, keep_bps)

    total = in_cost + out_cost + cw_cost + cr_cost + tool_cost
    return UsageCostBreakdown(
        input_nanos=in_cost,
        output_nanos=out_cost,
        cache_write_nanos=cw_cost,
        cache_read_nanos=cr_cost,
        tool_call_nanos=tool_cost,
        long_context_applied=long_context,
        batch_discount_applied=is_batch,
        total_nanos=total,
    )
