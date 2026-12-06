"""Retry queue and dead-letter queue (DLQ) for guaranteed at-least-once metering delivery."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass
class DeadLetterEntry:
    idempotency_key: str
    payload: dict[str, Any]
    attempts: int
    last_error: str
    failed_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class RetryDeadLetterQueue:
    """Executes idempotent metering calls with exponential backoff and captures failures in a DLQ."""

    def __init__(self, max_attempts: int = 3, base_backoff_seconds: float = 0.05) -> None:
        self.max_attempts = max_attempts
        self.base_backoff_seconds = base_backoff_seconds
        self.dead_letters: list[DeadLetterEntry] = []

    async def send_with_retry(
        self,
        *,
        idempotency_key: str,
        payload: dict[str, Any],
        sender: Callable[[dict[str, Any]], Awaitable[Any]],
    ) -> Any | None:
        last_err = ""
        for attempt in range(1, self.max_attempts + 1):
            try:
                return await sender(payload)
            except Exception as exc:  # noqa: BLE001
                last_err = f"{type(exc).__name__}: {exc}"
                if attempt < self.max_attempts:
                    await asyncio.sleep(self.base_backoff_seconds * (2 ** (attempt - 1)))
        self.dead_letters.append(
            DeadLetterEntry(
                idempotency_key=idempotency_key,
                payload=payload,
                attempts=self.max_attempts,
                last_error=last_err,
            )
        )
        return None

    async def replay_all(self, sender: Callable[[dict[str, Any]], Awaitable[Any]]) -> int:
        """Replay all DLQ entries idempotently; returns count successfully drained."""
        remaining: list[DeadLetterEntry] = []
        drained = 0
        for entry in self.dead_letters:
            try:
                await sender(entry.payload)
                drained += 1
            except Exception as exc:  # noqa: BLE001
                entry.attempts += 1
                entry.last_error = f"{type(exc).__name__}: {exc}"
                remaining.append(entry)
        self.dead_letters = remaining
        return drained
