"""Retry queue and durable dead-letter queue (DLQ) for guaranteed at-least-once metering delivery."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


@dataclass
class DeadLetterEntry:
    idempotency_key: str
    payload: dict[str, Any]
    attempts: int
    last_error: str
    operation: str = "ingest_usage"
    failed_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "payload": self.payload,
            "attempts": self.attempts,
            "last_error": self.last_error,
            "operation": self.operation,
            "failed_at": self.failed_at.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DeadLetterEntry:
        raw_ts = data.get("failed_at")
        ts = datetime.fromisoformat(raw_ts) if isinstance(raw_ts, str) else datetime.now(UTC)
        return cls(
            idempotency_key=str(data["idempotency_key"]),
            payload=dict(data["payload"]),
            attempts=int(data.get("attempts", 1)),
            last_error=str(data.get("last_error", "")),
            operation=str(data.get("operation", "ingest_usage")),
            failed_at=ts,
        )


class RetryDeadLetterQueue:
    """Executes idempotent ledger calls with exponential backoff and durable JSONL DLQ fallback.

    Pass `storage_path` in production so unsettled metering events and pending hold releases
    survive process crashes and restarts.
    """

    def __init__(
        self,
        max_attempts: int = 3,
        base_backoff_seconds: float = 0.05,
        storage_path: str | Path | None = None,
    ) -> None:
        self.max_attempts = max_attempts
        self.base_backoff_seconds = base_backoff_seconds
        self.storage_path = Path(storage_path) if storage_path is not None else None
        self.dead_letters: list[DeadLetterEntry] = []
        if self.storage_path is not None:
            self._load_from_disk()

    def _load_from_disk(self) -> None:
        if self.storage_path is None or not self.storage_path.exists():
            return
        loaded: list[DeadLetterEntry] = []
        for line in self.storage_path.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            loaded.append(DeadLetterEntry.from_dict(json.loads(stripped)))
        self.dead_letters = loaded

    def _persist_to_disk(self) -> None:
        if self.storage_path is None:
            return
        self.storage_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.storage_path.with_suffix(f"{self.storage_path.suffix}.tmp")
        content = "".join(
            json.dumps(entry.to_dict(), sort_keys=True) + "\n" for entry in self.dead_letters
        )
        tmp_path.write_text(content, encoding="utf-8")
        os.replace(tmp_path, self.storage_path)

    async def send_with_retry(
        self,
        *,
        idempotency_key: str,
        payload: dict[str, Any],
        sender: Callable[[dict[str, Any]], Awaitable[Any]],
        operation: str = "ingest_usage",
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
                operation=operation,
            )
        )
        self._persist_to_disk()
        return None

    async def replay_all(
        self,
        sender: Callable[[dict[str, Any]], Awaitable[Any]],
        *,
        release_sender: Callable[[dict[str, Any]], Awaitable[Any]] | None = None,
    ) -> int:
        """Replay all DLQ entries idempotently; returns count successfully drained."""
        remaining: list[DeadLetterEntry] = []
        drained = 0
        for entry in self.dead_letters:
            target = (
                release_sender
                if entry.operation == "release_hold" and release_sender is not None
                else sender
            )
            try:
                await target(entry.payload)
                drained += 1
            except Exception as exc:  # noqa: BLE001
                entry.attempts += 1
                entry.last_error = f"{type(exc).__name__}: {exc}"
                remaining.append(entry)
        self.dead_letters = remaining
        self._persist_to_disk()
        return drained
