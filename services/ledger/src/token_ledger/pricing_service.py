"""Effective-dated Claude API pricing catalog with write-invalidated in-memory caching.

Pricing versions have half-open validity intervals `[effective_from, effective_to)`,
so late-arriving / out-of-order usage events are always priced under the exact rate table
active when the API request actually occurred without hitting Postgres on every request.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from sqlalchemy import select

from token_ledger.db import Database
from token_ledger.errors import PricingNotFoundError
from token_ledger.models import PricingVersion
from token_ledger.money import TokenPricingRate, usd_per_mtok_to_nanos_per_token, usd_to_nanos


def _norm(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


DEFAULT_CLAUDE_RATES: list[dict[str, object]] = [
    {
        "id": "pv_claude_sonnet_4_v1",
        "model": "claude-sonnet-4-5",
        "input_usd_mtok": "3.00",
        "output_usd_mtok": "15.00",
        "cache_write_usd_mtok": "3.75",
        "cache_read_usd_mtok": "0.30",
        "tool_call_usd": "0.01",  # e.g. $10 / 1,000 web searches
        "batch_discount_bps": 5000,
        "long_context_threshold": 200_000,
        "long_context_multiplier_bps": 20_000,
    },
    {
        "id": "pv_claude_opus_4_v1",
        "model": "claude-opus-4-5",
        "input_usd_mtok": "15.00",
        "output_usd_mtok": "75.00",
        "cache_write_usd_mtok": "18.75",
        "cache_read_usd_mtok": "1.50",
        "tool_call_usd": "0.01",
        "batch_discount_bps": 5000,
        "long_context_threshold": 200_000,
        "long_context_multiplier_bps": 20_000,
    },
    {
        "id": "pv_claude_haiku_4_v1",
        "model": "claude-haiku-4-5",
        "input_usd_mtok": "0.80",
        "output_usd_mtok": "4.00",
        "cache_write_usd_mtok": "1.00",
        "cache_read_usd_mtok": "0.08",
        "tool_call_usd": "0.01",
        "batch_discount_bps": 5000,
        "long_context_threshold": 200_000,
        "long_context_multiplier_bps": 20_000,
    },
]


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
            for item in DEFAULT_CLAUDE_RATES:
                if await session.get(PricingVersion, str(item["id"])) is None:
                    session.add(
                        PricingVersion(
                            id=str(item["id"]),
                            model=str(item["model"]),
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
                            tool_call_nanos=usd_to_nanos(str(item["tool_call_usd"])),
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
        input_usd_per_mtok: str,
        output_usd_per_mtok: str,
        cache_write_usd_per_mtok: str,
        cache_read_usd_per_mtok: str,
        effective_from: datetime,
        tool_call_usd: str = "0.01",
        batch_discount_bps: int = 5000,
        long_context_threshold: int = 200_000,
        long_context_multiplier_bps: int = 20_000,
    ) -> PricingVersion:
        """Publish a new effective-dated price version, closing any open predecessor at `effective_from`."""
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
            for pv in existing:
                if pv.effective_to is None and _norm(pv.effective_from) < eff:  # type: ignore[operator]
                    pv.effective_to = eff

            new_pv = PricingVersion(
                id=f"pv_{uuid.uuid4().hex[:14]}",
                model=model,
                input_nanos_per_token=usd_per_mtok_to_nanos_per_token(input_usd_per_mtok),
                output_nanos_per_token=usd_per_mtok_to_nanos_per_token(output_usd_per_mtok),
                cache_write_nanos_per_token=usd_per_mtok_to_nanos_per_token(
                    cache_write_usd_per_mtok
                ),
                cache_read_nanos_per_token=usd_per_mtok_to_nanos_per_token(cache_read_usd_per_mtok),
                tool_call_nanos=usd_to_nanos(tool_call_usd),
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
                return pv, TokenPricingRate(
                    model=pv.model,
                    input_nanos_per_token=pv.input_nanos_per_token,
                    output_nanos_per_token=pv.output_nanos_per_token,
                    cache_write_nanos_per_token=pv.cache_write_nanos_per_token,
                    cache_read_nanos_per_token=pv.cache_read_nanos_per_token,
                    tool_call_nanos=pv.tool_call_nanos,
                    batch_discount_bps=pv.batch_discount_bps,
                    long_context_threshold=pv.long_context_threshold,
                    long_context_multiplier_bps=pv.long_context_multiplier_bps,
                )
        raise PricingNotFoundError(
            f"No active pricing version for model '{model}' at {ts.isoformat()}"
        )

    async def list_versions(self) -> list[PricingVersion]:
        async with self.db.session_factory() as session:
            rows = (
                (
                    await session.execute(
                        select(PricingVersion).order_by(
                            PricingVersion.model.asc(), PricingVersion.effective_from.desc()
                        )
                    )
                )
                .scalars()
                .all()
            )
            return list(rows)
