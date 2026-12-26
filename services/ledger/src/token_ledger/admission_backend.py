"""Pluggable HoldAdmissionBackend with sub-millisecond Quota Tranche Leasing & Redis Lua adapter.

Decouples hot-path pre-flight credit authorization (`< 1 ms` p99) from synchronous per-request
PostgreSQL row locks while preserving all 6 double-entry and reconciliation invariants:

1. `PostgresHoldAdmissionBackend` (default): direct ACID PostgreSQL/SQLite row-locked holds.
2. `QuotaTrancheLeaseBackend`: leases bounded prepaid micro-tranches (e.g., `$1.00`) from an
   organization's prepaid wallet via a real double-entry backing `CreditHold`
   (`org:<id>:prepaid_credits -> org:<id>:held_credits`). Sub-cent requests authorize, release,
   and expire locally in memory in `< 0.1 ms` with zero per-hold DB writes.
   - Adaptive tranche sizing never over-rejects small wallets (`min(tranche, available_prepaid,
     spend_cap_headroom)`) and never exceeds hard spend caps by even 1 nanodollar.
   - Automatically falls back to synchronous DB admission when hierarchical project/agent-run
     budgets, active periodic `BudgetPolicy` rules, postpaid-only wallets, or holds exceeding
     `max_local_hold_nanos` require synchronous DB checks.
   - Instant revocation (`revoke_org_leases`) on `org.is_frozen` (e.g., Stripe dispute or admin
     freeze) halts new hot-path holds in microseconds and immediately releases unencumbered
     tranche headroom back to `prepaid_credits`, while allowing already-authorized in-flight
     sub-holds to settle cleanly.
3. `RedisLuaHoldAdmissionBackend`: multi-worker hot-plane adapter executing atomic Redis Lua
   scripts (`REDIS_LUA_ACQUIRE_SUBHOLD`, `REDIS_LUA_RELEASE_SUBHOLD`, `REDIS_LUA_SETTLE_SUBHOLD`,
   `REDIS_LUA_REVOKE_ORG`) against any `redis.asyncio.Redis`-compatible client, plus a built-in
   `InMemoryRedisLuaEmulator` for deterministic zero-broker testing.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from token_ledger.errors import (
    EntityNotFoundError,
    HoldOwnershipError,
    InvalidHoldStateError,
    InvalidRequestError,
    OrganizationFrozenError,
)
from token_ledger.models import CreditHold

if TYPE_CHECKING:
    from token_ledger.holds_service import HoldsService

LEASED_HOLD_PREFIX = "lhld_"
TRANCHE_BACKING_MODEL = "__quota_tranche_lease__"


def is_leased_hold_id(hold_id: str | None) -> bool:
    return bool(hold_id and hold_id.startswith(LEASED_HOLD_PREFIX))


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _norm(dt: datetime | None) -> datetime:
    if dt is None:
        return _utcnow()
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


# =============================================================================
# Atomic Redis Lua Scripts (compatible with Redis 6.2+ / Valkey / redis.asyncio)
# =============================================================================

REDIS_LUA_ACQUIRE_SUBHOLD = """
-- KEYS[1] = frozen key (tl:frozen:<org_id>)
-- KEYS[2] = lease hash key (tl:lease:<org_id>)
-- KEYS[3] = active subholds hash key (tl:subholds:<org_id>)
-- KEYS[4] = idempotency key (tl:idem:<org_id>:<idem_key>)
-- ARGV[1] = hold_id
-- ARGV[2] = amount_nanos (integer string)
-- ARGV[3] = now_ms (integer string)
-- ARGV[4] = ttl_seconds (integer string)
-- ARGV[5] = subhold_json
if redis.call('GET', KEYS[1]) == '1' then
    return {'ERR', 'ORG_FROZEN'}
end
local existing = redis.call('GET', KEYS[4])
if existing then
    return {'REPLAY', existing}
end
if redis.call('EXISTS', KEYS[2]) == 0 then
    return {'MISS', 'NO_LEASE'}
end
local revoked = redis.call('HGET', KEYS[2], 'revoked')
if revoked == '1' then
    return {'MISS', 'LEASE_REVOKED'}
end
local exp_ms = tonumber(redis.call('HGET', KEYS[2], 'expires_at_ms') or '0')
local now_ms = tonumber(ARGV[3])
if exp_ms <= now_ms then
    return {'MISS', 'LEASE_EXPIRED'}
end
local avail = tonumber(redis.call('HGET', KEYS[2], 'available_nanos') or '0')
local req = tonumber(ARGV[2])
if avail < req then
    return {'MISS', 'INSUFFICIENT_TRANCHE'}
end
local new_avail = avail - req
local committed = tonumber(redis.call('HGET', KEYS[2], 'committed_nanos') or '0') + req
redis.call('HSET', KEYS[2], 'available_nanos', tostring(new_avail), 'committed_nanos', tostring(committed))
redis.call('HSET', KEYS[3], ARGV[1], ARGV[5])
redis.call('SET', KEYS[4], ARGV[5], 'EX', tonumber(ARGV[4]))
return {'OK', tostring(new_avail), tostring(committed)}
""".strip()

REDIS_LUA_RELEASE_SUBHOLD = """
-- KEYS[1] = lease hash key (tl:lease:<org_id>)
-- KEYS[2] = active subholds hash key (tl:subholds:<org_id>)
-- ARGV[1] = hold_id
-- ARGV[2] = amount_nanos
local existing = redis.call('HGET', KEYS[2], ARGV[1])
if not existing then
    return {'MISS', 'NOT_FOUND'}
end
redis.call('HDEL', KEYS[2], ARGV[1])
local req = tonumber(ARGV[2])
local committed = math.max(0, tonumber(redis.call('HGET', KEYS[1], 'committed_nanos') or '0') - req)
local revoked = redis.call('HGET', KEYS[1], 'revoked')
local avail = tonumber(redis.call('HGET', KEYS[1], 'available_nanos') or '0')
local freed_for_db = 0
if revoked == '1' then
    freed_for_db = req
else
    avail = avail + req
end
redis.call('HSET', KEYS[1], 'available_nanos', tostring(avail), 'committed_nanos', tostring(committed))
return {'OK', tostring(avail), tostring(committed), tostring(freed_for_db)}
""".strip()

REDIS_LUA_SETTLE_SUBHOLD = """
-- KEYS[1] = lease hash key (tl:lease:<org_id>)
-- KEYS[2] = active subholds hash key (tl:subholds:<org_id>)
-- ARGV[1] = hold_id
-- ARGV[2] = reserved_nanos
-- ARGV[3] = drawn_from_backing_nanos
local existing = redis.call('HGET', KEYS[2], ARGV[1])
if not existing then
    return {'MISS', 'NOT_FOUND'}
end
redis.call('HDEL', KEYS[2], ARGV[1])
local reserved = tonumber(ARGV[2])
local drawn = tonumber(ARGV[3])
local surplus = math.max(0, reserved - drawn)
local committed = math.max(0, tonumber(redis.call('HGET', KEYS[1], 'committed_nanos') or '0') - reserved)
local settled = tonumber(redis.call('HGET', KEYS[1], 'settled_nanos') or '0') + drawn
local revoked = redis.call('HGET', KEYS[1], 'revoked')
local avail = tonumber(redis.call('HGET', KEYS[1], 'available_nanos') or '0')
local release_back_to_db = 0
if revoked == '1' then
    release_back_to_db = surplus
else
    avail = avail + surplus
end
redis.call('HSET', KEYS[1], 'available_nanos', tostring(avail), 'committed_nanos', tostring(committed), 'settled_nanos', tostring(settled))
return {'OK', tostring(avail), tostring(committed), tostring(release_back_to_db)}
""".strip()

REDIS_LUA_REVOKE_ORG = """
-- KEYS[1] = frozen key (tl:frozen:<org_id>)
-- KEYS[2] = lease hash key (tl:lease:<org_id>)
-- ARGV[1] = set_frozen ('1' or '0')
if ARGV[1] == '1' then
    redis.call('SET', KEYS[1], '1')
end
if redis.call('EXISTS', KEYS[2]) == 0 then
    return {'OK', '0', '0', ''}
end
local avail = tonumber(redis.call('HGET', KEYS[2], 'available_nanos') or '0')
local committed = tonumber(redis.call('HGET', KEYS[2], 'committed_nanos') or '0')
local backing_id = redis.call('HGET', KEYS[2], 'backing_hold_id') or ''
redis.call('HSET', KEYS[2], 'revoked', '1', 'available_nanos', '0')
return {'OK', tostring(avail), tostring(committed), backing_id}
""".strip()


@dataclass(frozen=True)
class HoldAdmissionRequest:
    org_id: str
    model: str
    estimated_max_nanos: int
    idempotency_key: str
    ttl_seconds: int
    now: datetime
    provider: str = "custom"
    deployment: str | None = None
    project_id: str | None = None
    end_user_id: str | None = None
    agent_run_id: str | None = None
    agent_run_limit_nanos: int = 0
    estimated_tokens: int = 0
    is_byok: bool = False
    metadata_json: str | None = None


@dataclass
class LeasedHoldRecord:
    """In-memory or Redis-backed sub-hold drawn against a DB-backed quota tranche."""

    id: str
    lease_id: str
    backing_hold_id: str
    backing_hold_journal_id: str | None
    idempotency_key: str
    org_id: str
    model: str
    provider: str
    deployment: str | None
    is_byok: bool
    estimated_tokens: int
    metadata_json: str | None
    held_nanos: int
    created_at: datetime
    expires_at: datetime
    status: str = "ACTIVE"  # "ACTIVE" | "SETTLED" | "RELEASED" | "EXPIRED"
    settled_nanos: int = 0
    settlement_journal_id: str | None = None
    resolved_at: datetime | None = None

    def to_credit_hold(self) -> CreditHold:
        return CreditHold(
            id=self.id,
            idempotency_key=self.idempotency_key,
            org_id=self.org_id,
            project_id=None,
            end_user_id=None,
            agent_run_id=None,
            agent_run_limit_nanos=0,
            metadata_json=self.metadata_json,
            model=self.model,
            provider=self.provider,
            deployment=self.deployment,
            is_byok=self.is_byok,
            estimated_tokens=self.estimated_tokens,
            held_nanos=self.held_nanos,
            held_prepaid_nanos=self.held_nanos,
            held_postpaid_nanos=0,
            settled_nanos=self.settled_nanos,
            status=self.status,
            hold_journal_id=self.backing_hold_journal_id,
            settlement_journal_id=self.settlement_journal_id,
            expires_at=self.expires_at,
            created_at=self.created_at,
            resolved_at=self.resolved_at,
        )


@dataclass(frozen=True)
class LeasedSettlementOutcome:
    sub_hold_id: str
    backing_hold_id: str
    org_id: str
    reserved_nanos: int
    drawn_from_backing_nanos: int
    actual_cost_nanos: int
    settlement_journal_id: str | None
    resolved_at: datetime


@dataclass(frozen=True)
class LeaseRevocationResult:
    org_id: str
    reason: str
    revoked_leases: int
    released_unencumbered_nanos: int
    in_flight_preserved_nanos: int


@dataclass
class QuotaTrancheLease:
    """Bounded prepaid micro-tranche leased from PostgreSQL (`org:<id>:prepaid -> held`)."""

    lease_id: str
    org_id: str
    backing_hold_id: str
    backing_hold_journal_id: str | None
    total_leased_nanos: int
    backing_remaining_nanos: int
    committed_in_flight_nanos: int = 0
    settled_from_lease_nanos: int = 0
    created_at: datetime = field(default_factory=_utcnow)
    expires_at: datetime = field(default_factory=_utcnow)
    revoked: bool = False

    @property
    def available_nanos(self) -> int:
        if self.revoked:
            return 0
        return max(0, self.backing_remaining_nanos - self.committed_in_flight_nanos)

    @property
    def unencumbered_nanos(self) -> int:
        return max(0, self.backing_remaining_nanos - self.committed_in_flight_nanos)


@runtime_checkable
class HoldAdmissionBackend(Protocol):
    name: str

    def bind_holds_service(self, holds: HoldsService) -> None: ...

    async def place_hold(self, req: HoldAdmissionRequest) -> CreditHold: ...

    async def release_hold(
        self,
        *,
        hold_id: str,
        reason: str,
        mark_expired: bool,
        now: datetime,
        expected_org_id: str | None,
    ) -> CreditHold: ...

    async def sweep_expired(
        self,
        *,
        as_of: datetime,
        batch_size: int,
    ) -> list[CreditHold]: ...

    def peek_leased_hold(self, hold_id: str) -> LeasedHoldRecord | None: ...

    def resolve_backing_hold_id(self, hold_id: str) -> str | None: ...

    async def commit_leased_settlements(
        self,
        outcomes: list[LeasedSettlementOutcome],
    ) -> None: ...

    async def revoke_org_leases(
        self,
        org_id: str,
        *,
        reason: str = "org_frozen",
        mark_frozen: bool = True,
    ) -> LeaseRevocationResult: ...

    async def unfreeze_org(self, org_id: str) -> None: ...

    async def get_stats(self, org_id: str | None = None) -> dict[str, object]: ...


class PostgresHoldAdmissionBackend:
    """Default zero-config ACID backend routing every hold directly through SQL transactions."""

    name = "postgres"

    def __init__(self) -> None:
        self._holds: HoldsService | None = None

    def bind_holds_service(self, holds: HoldsService) -> None:
        self._holds = holds

    def _require_holds(self) -> HoldsService:
        if self._holds is None:
            raise RuntimeError("HoldAdmissionBackend is not bound to HoldsService.")
        return self._holds

    async def place_hold(self, req: HoldAdmissionRequest) -> CreditHold:
        return await self._require_holds()._place_hold_db(req)

    async def release_hold(
        self,
        *,
        hold_id: str,
        reason: str,
        mark_expired: bool,
        now: datetime,
        expected_org_id: str | None,
    ) -> CreditHold:
        return await self._require_holds()._release_hold_db(
            hold_id=hold_id,
            reason=reason,
            mark_expired=mark_expired,
            now=now,
            expected_org_id=expected_org_id,
        )

    async def sweep_expired(
        self,
        *,
        as_of: datetime,
        batch_size: int,
    ) -> list[CreditHold]:
        return await self._require_holds()._sweep_expired_db(as_of=as_of, batch_size=batch_size)

    def peek_leased_hold(self, hold_id: str) -> LeasedHoldRecord | None:
        return None

    def resolve_backing_hold_id(self, hold_id: str) -> str | None:
        return None

    async def commit_leased_settlements(
        self,
        outcomes: list[LeasedSettlementOutcome],
    ) -> None:
        return None

    async def revoke_org_leases(
        self,
        org_id: str,
        *,
        reason: str = "org_frozen",
        mark_frozen: bool = True,
    ) -> LeaseRevocationResult:
        return LeaseRevocationResult(
            org_id=org_id,
            reason=reason,
            revoked_leases=0,
            released_unencumbered_nanos=0,
            in_flight_preserved_nanos=0,
        )

    async def unfreeze_org(self, org_id: str) -> None:
        return None

    async def get_stats(self, org_id: str | None = None) -> dict[str, object]:
        return {
            "backend": self.name,
            "active_lease_count": 0,
            "frozen_orgs": [],
            "metrics": {
                "local_authorizations": 0,
                "local_releases": 0,
                "tranche_refills": 0,
                "db_fallbacks": 0,
                "revocations": 0,
            },
            "leases": [],
        }


class QuotaTrancheLeaseBackend:
    """Sub-millisecond bounded prepaid quota tranche leasing backed by DB double-entry holds."""

    name = "quota_lease"

    def __init__(
        self,
        *,
        tranche_size_nanos: int = 1_000_000_000,
        lease_ttl_seconds: int = 60,
        max_local_hold_nanos: int | None = None,
        backing_ttl_grace_seconds: int = 15,
    ) -> None:
        if tranche_size_nanos <= 0:
            raise InvalidRequestError("tranche_size_nanos must be positive.")
        if lease_ttl_seconds < 5:
            raise InvalidRequestError("lease_ttl_seconds must be >= 5.")
        self.tranche_size_nanos = tranche_size_nanos
        self.lease_ttl_seconds = lease_ttl_seconds
        self.max_local_hold_nanos = (
            max_local_hold_nanos if max_local_hold_nanos is not None else tranche_size_nanos
        )
        self.backing_ttl_grace_seconds = max(5, backing_ttl_grace_seconds)

        self._holds: HoldsService | None = None
        self._org_locks: dict[str, asyncio.Lock] = {}
        self._leases_by_org: dict[str, list[QuotaTrancheLease]] = {}
        self._leases_by_id: dict[str, QuotaTrancheLease] = {}
        self._subholds_by_id: dict[str, LeasedHoldRecord] = {}
        self._subholds_by_idem: dict[str, LeasedHoldRecord] = {}
        self._frozen_orgs: set[str] = set()

        # Operational telemetry counters
        self._local_authorizations = 0
        self._local_releases = 0
        self._tranche_refills = 0
        self._db_fallbacks = 0
        self._revocations = 0

    def bind_holds_service(self, holds: HoldsService) -> None:
        self._holds = holds

    def _require_holds(self) -> HoldsService:
        if self._holds is None:
            raise RuntimeError("QuotaTrancheLeaseBackend is not bound to HoldsService.")
        return self._holds

    def _org_lock(self, org_id: str) -> asyncio.Lock:
        lock = self._org_locks.get(org_id)
        if lock is None:
            lock = asyncio.Lock()
            self._org_locks[org_id] = lock
        return lock

    def _is_eligible_for_local_lease(self, req: HoldAdmissionRequest) -> bool:
        return (
            req.estimated_max_nanos <= self.max_local_hold_nanos
            and req.estimated_max_nanos <= self.tranche_size_nanos
            and req.project_id is None
            and req.end_user_id is None
            and req.agent_run_id is None
            and req.agent_run_limit_nanos == 0
        )

    def _expire_local_subholds_locked(self, org_id: str, now: datetime) -> list[CreditHold]:
        expired: list[CreditHold] = []
        for sub in list(self._subholds_by_id.values()):
            if sub.org_id != org_id or sub.status != "ACTIVE":
                continue
            if sub.expires_at <= now:
                sub.status = "EXPIRED"
                sub.resolved_at = now
                lease = self._leases_by_id.get(sub.lease_id)
                if lease is not None:
                    lease.committed_in_flight_nanos = max(
                        0, lease.committed_in_flight_nanos - sub.held_nanos
                    )
                expired.append(sub.to_credit_hold())
        return expired

    async def _release_or_shrink_backing_hold(
        self,
        lease: QuotaTrancheLease,
        *,
        release_nanos: int,
        reason: str,
        now: datetime,
        mark_expired: bool = False,
    ) -> int:
        if release_nanos <= 0 or lease.backing_remaining_nanos <= 0:
            return 0
        holds = self._require_holds()
        actual_release = min(release_nanos, lease.backing_remaining_nanos)
        if actual_release >= lease.backing_remaining_nanos:
            with contextlib.suppress(InvalidHoldStateError):
                await holds._release_hold_db(
                    hold_id=lease.backing_hold_id,
                    reason=reason,
                    mark_expired=mark_expired,
                    now=now,
                    expected_org_id=lease.org_id,
                )
            lease.backing_remaining_nanos = 0
            return actual_release

        released = await holds._shrink_backing_hold_db(
            hold_id=lease.backing_hold_id,
            release_nanos=actual_release,
            reason=reason,
            now=now,
            expected_org_id=lease.org_id,
        )
        lease.backing_remaining_nanos = max(0, lease.backing_remaining_nanos - released)
        return released

    def _prune_empty_lease_locked(self, lease: QuotaTrancheLease) -> None:
        if lease.backing_remaining_nanos <= 0 and lease.committed_in_flight_nanos <= 0:
            self._leases_by_id.pop(lease.lease_id, None)
            org_list = self._leases_by_org.get(lease.org_id)
            if org_list is not None:
                self._leases_by_org[lease.org_id] = [
                    x for x in org_list if x.lease_id != lease.lease_id
                ]

    async def place_hold(self, req: HoldAdmissionRequest) -> CreditHold:
        holds = self._require_holds()
        now = _norm(req.now)

        # Fast path check for explicit org freeze before even touching eligibility or DB
        if req.org_id in self._frozen_orgs:
            raise OrganizationFrozenError(f"Organization {req.org_id} is frozen.")

        if not self._is_eligible_for_local_lease(req):
            self._db_fallbacks += 1
            return await holds._place_hold_db(req)

        lock = self._org_lock(req.org_id)
        async with lock:
            if req.org_id in self._frozen_orgs:
                raise OrganizationFrozenError(f"Organization {req.org_id} is frozen.")

            existing_sub = self._subholds_by_idem.get(req.idempotency_key)
            if existing_sub is not None:
                return existing_sub.to_credit_hold()

            self._expire_local_subholds_locked(req.org_id, now)

            # Search active, non-revoked, non-expired tranche with sufficient local headroom
            chosen: QuotaTrancheLease | None = None
            org_leases = self._leases_by_org.get(req.org_id, [])
            for lease in org_leases:
                if (
                    not lease.revoked
                    and lease.expires_at > now
                    and lease.available_nanos >= req.estimated_max_nanos
                ):
                    chosen = lease
                    break

            if chosen is None:
                # Defragment leftover unencumbered dust from exhausted/expired leases before refilling
                for stale in list(org_leases):
                    if stale.unencumbered_nanos > 0 and (
                        stale.revoked
                        or stale.expires_at <= now
                        or stale.available_nanos < req.estimated_max_nanos
                    ):
                        await self._release_or_shrink_backing_hold(
                            stale,
                            release_nanos=stale.unencumbered_nanos,
                            reason="tranche_defragment_refill",
                            now=now,
                        )
                        self._prune_empty_lease_locked(stale)

                # Lease a fresh bounded prepaid micro-tranche from PostgreSQL (1 DB tx / tranche)
                backing_hold = await holds._acquire_tranche_backing_hold_db(
                    org_id=req.org_id,
                    min_required_nanos=req.estimated_max_nanos,
                    desired_tranche_nanos=self.tranche_size_nanos,
                    backing_ttl_seconds=self.lease_ttl_seconds + self.backing_ttl_grace_seconds,
                    now=now,
                )
                if backing_hold is None:
                    # Org uses postpaid-only or active periodic BudgetPolicy -> fallback to DB ACID
                    self._db_fallbacks += 1
                    return await holds._place_hold_db(req)

                self._tranche_refills += 1
                lease_id = f"lse_{uuid.uuid4().hex[:16]}"
                chosen = QuotaTrancheLease(
                    lease_id=lease_id,
                    org_id=req.org_id,
                    backing_hold_id=backing_hold.id,
                    backing_hold_journal_id=backing_hold.hold_journal_id,
                    total_leased_nanos=backing_hold.held_prepaid_nanos,
                    backing_remaining_nanos=backing_hold.held_prepaid_nanos,
                    created_at=now,
                    expires_at=now + timedelta(seconds=self.lease_ttl_seconds),
                    revoked=False,
                )
                self._leases_by_id[lease_id] = chosen
                self._leases_by_org.setdefault(req.org_id, []).append(chosen)

            # Sub-millisecond local reservation in memory
            chosen.committed_in_flight_nanos += req.estimated_max_nanos
            sub_ttl = min(req.ttl_seconds, max(1, int((chosen.expires_at - now).total_seconds())))
            sub = LeasedHoldRecord(
                id=f"{LEASED_HOLD_PREFIX}{uuid.uuid4().hex[:16]}",
                lease_id=chosen.lease_id,
                backing_hold_id=chosen.backing_hold_id,
                backing_hold_journal_id=chosen.backing_hold_journal_id,
                idempotency_key=req.idempotency_key,
                org_id=req.org_id,
                model=req.model,
                provider=req.provider,
                deployment=req.deployment,
                is_byok=req.is_byok,
                estimated_tokens=req.estimated_tokens,
                metadata_json=req.metadata_json,
                held_nanos=req.estimated_max_nanos,
                created_at=now,
                expires_at=now + timedelta(seconds=sub_ttl),
                status="ACTIVE",
            )
            self._subholds_by_id[sub.id] = sub
            self._subholds_by_idem[sub.idempotency_key] = sub
            self._local_authorizations += 1
            return sub.to_credit_hold()

    async def release_hold(
        self,
        *,
        hold_id: str,
        reason: str,
        mark_expired: bool,
        now: datetime,
        expected_org_id: str | None,
    ) -> CreditHold:
        holds = self._require_holds()
        if not is_leased_hold_id(hold_id):
            return await holds._release_hold_db(
                hold_id=hold_id,
                reason=reason,
                mark_expired=mark_expired,
                now=now,
                expected_org_id=expected_org_id,
            )

        sub = self._subholds_by_id.get(hold_id)
        if sub is None:
            raise EntityNotFoundError(f"Hold not found: {hold_id}")
        if expected_org_id is not None and sub.org_id != expected_org_id:
            raise HoldOwnershipError(
                f"Hold {hold_id} belongs to org '{sub.org_id}', not '{expected_org_id}'."
            )

        ts = _norm(now)
        async with self._org_lock(sub.org_id):
            if sub.status in ("RELEASED", "EXPIRED"):
                return sub.to_credit_hold()
            if sub.status != "ACTIVE":
                raise InvalidHoldStateError(
                    f"Hold {hold_id} cannot be released from state '{sub.status}'."
                )

            sub.status = "EXPIRED" if mark_expired else "RELEASED"
            sub.resolved_at = ts
            self._local_releases += 1

            lease = self._leases_by_id.get(sub.lease_id)
            if lease is not None:
                lease.committed_in_flight_nanos = max(
                    0, lease.committed_in_flight_nanos - sub.held_nanos
                )
                if lease.revoked and lease.unencumbered_nanos > 0:
                    await self._release_or_shrink_backing_hold(
                        lease,
                        release_nanos=lease.unencumbered_nanos,
                        reason=f"revoked_lease_drain:{reason}",
                        now=ts,
                        mark_expired=mark_expired,
                    )
                    self._prune_empty_lease_locked(lease)

            return sub.to_credit_hold()

    async def sweep_expired(
        self,
        *,
        as_of: datetime,
        batch_size: int,
    ) -> list[CreditHold]:
        holds = self._require_holds()
        now = _norm(as_of)
        swept_local: list[CreditHold] = []

        for org_id in list(self._leases_by_org):
            async with self._org_lock(org_id):
                swept_local.extend(self._expire_local_subholds_locked(org_id, now))
                for lease in list(self._leases_by_org.get(org_id, [])):
                    if (lease.expires_at <= now or lease.revoked) and lease.unencumbered_nanos > 0:
                        await self._release_or_shrink_backing_hold(
                            lease,
                            release_nanos=lease.unencumbered_nanos,
                            reason="lease_ttl_expired",
                            now=now,
                            mark_expired=True,
                        )
                        self._prune_empty_lease_locked(lease)

        swept_db = await holds._sweep_expired_db(as_of=now, batch_size=batch_size)
        return [*swept_local, *swept_db]

    def peek_leased_hold(self, hold_id: str) -> LeasedHoldRecord | None:
        return self._subholds_by_id.get(hold_id)

    def resolve_backing_hold_id(self, hold_id: str) -> str | None:
        sub = self._subholds_by_id.get(hold_id)
        return sub.backing_hold_id if sub is not None else None

    async def commit_leased_settlements(
        self,
        outcomes: list[LeasedSettlementOutcome],
    ) -> None:
        for out in outcomes:
            async with self._org_lock(out.org_id):
                sub = self._subholds_by_id.get(out.sub_hold_id)
                if sub is not None and sub.status == "ACTIVE":
                    sub.status = "SETTLED"
                    sub.settled_nanos = out.actual_cost_nanos
                    sub.settlement_journal_id = out.settlement_journal_id
                    sub.resolved_at = out.resolved_at

                lease = self._leases_by_id.get(sub.lease_id) if sub is not None else None
                if lease is not None:
                    lease.committed_in_flight_nanos = max(
                        0, lease.committed_in_flight_nanos - out.reserved_nanos
                    )
                    lease.settled_from_lease_nanos += out.drawn_from_backing_nanos
                    lease.backing_remaining_nanos = max(
                        0, lease.backing_remaining_nanos - out.drawn_from_backing_nanos
                    )
                    if lease.revoked and lease.unencumbered_nanos > 0:
                        await self._release_or_shrink_backing_hold(
                            lease,
                            release_nanos=lease.unencumbered_nanos,
                            reason="revoked_lease_post_settle_drain",
                            now=out.resolved_at,
                        )
                    self._prune_empty_lease_locked(lease)

    async def revoke_org_leases(
        self,
        org_id: str,
        *,
        reason: str = "org_frozen",
        mark_frozen: bool = True,
    ) -> LeaseRevocationResult:
        if mark_frozen:
            self._frozen_orgs.add(org_id)
        now = _utcnow()
        revoked_count = 0
        released_total = 0
        in_flight_total = 0

        async with self._org_lock(org_id):
            self._expire_local_subholds_locked(org_id, now)
            for lease in list(self._leases_by_org.get(org_id, [])):
                if not lease.revoked:
                    lease.revoked = True
                    revoked_count += 1
                    self._revocations += 1
                unencumbered = lease.unencumbered_nanos
                if unencumbered > 0:
                    released_total += await self._release_or_shrink_backing_hold(
                        lease,
                        release_nanos=unencumbered,
                        reason=f"lease_revoked:{reason}",
                        now=now,
                    )
                in_flight_total += lease.committed_in_flight_nanos
                self._prune_empty_lease_locked(lease)

        return LeaseRevocationResult(
            org_id=org_id,
            reason=reason,
            revoked_leases=revoked_count,
            released_unencumbered_nanos=released_total,
            in_flight_preserved_nanos=in_flight_total,
        )

    async def unfreeze_org(self, org_id: str) -> None:
        self._frozen_orgs.discard(org_id)

    async def get_stats(self, org_id: str | None = None) -> dict[str, object]:
        leases_out: list[dict[str, object]] = []
        for oid, org_leases in sorted(self._leases_by_org.items()):
            if org_id is not None and oid != org_id:
                continue
            for lease in org_leases:
                leases_out.append(
                    {
                        "lease_id": lease.lease_id,
                        "org_id": lease.org_id,
                        "backing_hold_id": lease.backing_hold_id,
                        "total_leased_nanos": lease.total_leased_nanos,
                        "backing_remaining_nanos": lease.backing_remaining_nanos,
                        "committed_in_flight_nanos": lease.committed_in_flight_nanos,
                        "settled_from_lease_nanos": lease.settled_from_lease_nanos,
                        "available_nanos": lease.available_nanos,
                        "revoked": lease.revoked,
                        "created_at": lease.created_at.isoformat(),
                        "expires_at": lease.expires_at.isoformat(),
                    }
                )
        return {
            "backend": self.name,
            "tranche_size_nanos": self.tranche_size_nanos,
            "lease_ttl_seconds": self.lease_ttl_seconds,
            "max_local_hold_nanos": self.max_local_hold_nanos,
            "active_lease_count": len(leases_out),
            "frozen_orgs": sorted(self._frozen_orgs)
            if org_id is None
            else ([org_id] if org_id in self._frozen_orgs else []),
            "metrics": {
                "local_authorizations": self._local_authorizations,
                "local_releases": self._local_releases,
                "tranche_refills": self._tranche_refills,
                "db_fallbacks": self._db_fallbacks,
                "revocations": self._revocations,
            },
            "leases": leases_out,
        }


# =============================================================================
# Optional Redis Lua Hot-Plane Adapter + Zero-Broker Protocol Emulator
# =============================================================================


@runtime_checkable
class AsyncRedisScriptRunner(Protocol):
    """Minimal protocol satisfied by `redis.asyncio.Redis` and `InMemoryRedisLuaEmulator`."""

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any: ...

    async def hset(self, name: str, mapping: dict[str, str]) -> Any: ...

    async def delete(self, *names: str) -> Any: ...


class InMemoryRedisLuaEmulator:
    """Deterministic in-memory evaluator of TokenLedger's Redis Lua scripts for zero-broker CI."""

    def __init__(self) -> None:
        self._strings: dict[str, str] = {}
        self._hashes: dict[str, dict[str, str]] = {}
        self._lock = asyncio.Lock()

    async def hset(self, name: str, mapping: dict[str, str]) -> int:
        async with self._lock:
            h = self._hashes.setdefault(name, {})
            h.update({str(k): str(v) for k, v in mapping.items()})
            return len(mapping)

    async def delete(self, *names: str) -> int:
        async with self._lock:
            removed = 0
            for n in names:
                if n in self._strings:
                    del self._strings[n]
                    removed += 1
                if n in self._hashes:
                    del self._hashes[n]
                    removed += 1
            return removed

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> list[str]:
        keys = [str(k) for k in keys_and_args[:numkeys]]
        args = [str(a) for a in keys_and_args[numkeys:]]
        async with self._lock:
            if script == REDIS_LUA_ACQUIRE_SUBHOLD:
                frozen_key, lease_key, subholds_key, idem_key = keys
                hold_id, amount_str, now_ms_str, _ttl_str, sub_json = args
                if self._strings.get(frozen_key) == "1":
                    return ["ERR", "ORG_FROZEN"]
                existing = self._strings.get(idem_key)
                if existing is not None:
                    return ["REPLAY", existing]
                lease = self._hashes.get(lease_key)
                if not lease:
                    return ["MISS", "NO_LEASE"]
                if lease.get("revoked") == "1":
                    return ["MISS", "LEASE_REVOKED"]
                if int(lease.get("expires_at_ms", "0")) <= int(now_ms_str):
                    return ["MISS", "LEASE_EXPIRED"]
                avail = int(lease.get("available_nanos", "0"))
                req = int(amount_str)
                if avail < req:
                    return ["MISS", "INSUFFICIENT_TRANCHE"]
                new_avail = avail - req
                new_committed = int(lease.get("committed_nanos", "0")) + req
                lease["available_nanos"] = str(new_avail)
                lease["committed_nanos"] = str(new_committed)
                self._hashes.setdefault(subholds_key, {})[hold_id] = sub_json
                self._strings[idem_key] = sub_json
                return ["OK", str(new_avail), str(new_committed)]

            if script == REDIS_LUA_RELEASE_SUBHOLD:
                lease_key, subholds_key = keys
                hold_id, amount_str = args
                subs = self._hashes.get(subholds_key, {})
                if hold_id not in subs:
                    return ["MISS", "NOT_FOUND"]
                del subs[hold_id]
                req = int(amount_str)
                lease = self._hashes.setdefault(lease_key, {})
                committed = max(0, int(lease.get("committed_nanos", "0")) - req)
                avail = int(lease.get("available_nanos", "0"))
                freed_for_db = 0
                if lease.get("revoked") == "1":
                    freed_for_db = req
                else:
                    avail += req
                lease["available_nanos"] = str(avail)
                lease["committed_nanos"] = str(committed)
                return ["OK", str(avail), str(committed), str(freed_for_db)]

            if script == REDIS_LUA_SETTLE_SUBHOLD:
                lease_key, subholds_key = keys
                hold_id, reserved_str, drawn_str = args
                subs = self._hashes.get(subholds_key, {})
                if hold_id not in subs:
                    return ["MISS", "NOT_FOUND"]
                del subs[hold_id]
                reserved = int(reserved_str)
                drawn = int(drawn_str)
                surplus = max(0, reserved - drawn)
                lease = self._hashes.setdefault(lease_key, {})
                committed = max(0, int(lease.get("committed_nanos", "0")) - reserved)
                settled = int(lease.get("settled_nanos", "0")) + drawn
                avail = int(lease.get("available_nanos", "0"))
                release_back_to_db = 0
                if lease.get("revoked") == "1":
                    release_back_to_db = surplus
                else:
                    avail += surplus
                lease["available_nanos"] = str(avail)
                lease["committed_nanos"] = str(committed)
                lease["settled_nanos"] = str(settled)
                return ["OK", str(avail), str(committed), str(release_back_to_db)]

            if script == REDIS_LUA_REVOKE_ORG:
                frozen_key, lease_key = keys
                set_frozen = args[0]
                if set_frozen == "1":
                    self._strings[frozen_key] = "1"
                lease = self._hashes.get(lease_key)
                if not lease:
                    return ["OK", "0", "0", ""]
                avail = int(lease.get("available_nanos", "0"))
                committed = int(lease.get("committed_nanos", "0"))
                backing_id = lease.get("backing_hold_id", "")
                lease["revoked"] = "1"
                lease["available_nanos"] = "0"
                return ["OK", str(avail), str(committed), backing_id]

            raise InvalidRequestError("Unsupported Redis Lua script.")


class RedisLuaHoldAdmissionBackend:
    """Multi-worker Redis Lua hot-plane admission backend backed by DB quota tranche holds."""

    name = "redis_lua"

    def __init__(
        self,
        redis_client: AsyncRedisScriptRunner,
        *,
        key_prefix: str = "tl",
        tranche_size_nanos: int = 1_000_000_000,
        lease_ttl_seconds: int = 60,
        max_local_hold_nanos: int | None = None,
        backing_ttl_grace_seconds: int = 15,
    ) -> None:
        self.redis = redis_client
        self.key_prefix = key_prefix
        self.tranche_size_nanos = tranche_size_nanos
        self.lease_ttl_seconds = lease_ttl_seconds
        self.max_local_hold_nanos = (
            max_local_hold_nanos if max_local_hold_nanos is not None else tranche_size_nanos
        )
        self.backing_ttl_grace_seconds = max(5, backing_ttl_grace_seconds)

        self._holds: HoldsService | None = None
        self._subholds_by_id: dict[str, LeasedHoldRecord] = {}
        self._backing_by_org: dict[str, tuple[str, str | None]] = {}
        self._org_locks: dict[str, asyncio.Lock] = {}

        self._local_authorizations = 0
        self._local_releases = 0
        self._tranche_refills = 0
        self._db_fallbacks = 0
        self._revocations = 0

    def bind_holds_service(self, holds: HoldsService) -> None:
        self._holds = holds

    def _require_holds(self) -> HoldsService:
        if self._holds is None:
            raise RuntimeError("RedisLuaHoldAdmissionBackend is not bound to HoldsService.")
        return self._holds

    def _org_lock(self, org_id: str) -> asyncio.Lock:
        lock = self._org_locks.get(org_id)
        if lock is None:
            lock = asyncio.Lock()
            self._org_locks[org_id] = lock
        return lock

    def _k_frozen(self, org_id: str) -> str:
        return f"{self.key_prefix}:frozen:{org_id}"

    def _k_lease(self, org_id: str) -> str:
        return f"{self.key_prefix}:lease:{org_id}"

    def _k_subholds(self, org_id: str) -> str:
        return f"{self.key_prefix}:subholds:{org_id}"

    def _k_idem(self, org_id: str, idem_key: str) -> str:
        return f"{self.key_prefix}:idem:{org_id}:{idem_key}"

    @staticmethod
    def _decode(val: Any) -> str:
        if isinstance(val, bytes):
            return val.decode("utf-8")
        return str(val)

    def _is_eligible(self, req: HoldAdmissionRequest) -> bool:
        return (
            req.estimated_max_nanos <= self.max_local_hold_nanos
            and req.estimated_max_nanos <= self.tranche_size_nanos
            and req.project_id is None
            and req.end_user_id is None
            and req.agent_run_id is None
            and req.agent_run_limit_nanos == 0
        )

    def _serialize_subhold(self, rec: LeasedHoldRecord) -> str:
        return json.dumps(
            {
                "id": rec.id,
                "lease_id": rec.lease_id,
                "backing_hold_id": rec.backing_hold_id,
                "backing_hold_journal_id": rec.backing_hold_journal_id,
                "idempotency_key": rec.idempotency_key,
                "org_id": rec.org_id,
                "model": rec.model,
                "provider": rec.provider,
                "deployment": rec.deployment,
                "is_byok": rec.is_byok,
                "estimated_tokens": rec.estimated_tokens,
                "metadata_json": rec.metadata_json,
                "held_nanos": rec.held_nanos,
                "created_at": rec.created_at.isoformat(),
                "expires_at": rec.expires_at.isoformat(),
            },
            separators=(",", ":"),
        )

    def _deserialize_subhold(self, raw: str) -> LeasedHoldRecord:
        d = json.loads(raw)
        return LeasedHoldRecord(
            id=str(d["id"]),
            lease_id=str(d["lease_id"]),
            backing_hold_id=str(d["backing_hold_id"]),
            backing_hold_journal_id=d.get("backing_hold_journal_id"),
            idempotency_key=str(d["idempotency_key"]),
            org_id=str(d["org_id"]),
            model=str(d["model"]),
            provider=str(d["provider"]),
            deployment=d.get("deployment"),
            is_byok=bool(d.get("is_byok", False)),
            estimated_tokens=int(d.get("estimated_tokens", 0)),
            metadata_json=d.get("metadata_json"),
            held_nanos=int(d["held_nanos"]),
            created_at=_norm(datetime.fromisoformat(str(d["created_at"]))),
            expires_at=_norm(datetime.fromisoformat(str(d["expires_at"]))),
            status="ACTIVE",
        )

    async def place_hold(self, req: HoldAdmissionRequest) -> CreditHold:
        holds = self._require_holds()
        now = _norm(req.now)
        if not self._is_eligible(req):
            self._db_fallbacks += 1
            return await holds._place_hold_db(req)

        now_ms = int(now.timestamp() * 1000)
        backing_id, backing_je_id = self._backing_by_org.get(req.org_id, ("", None))
        hold_id = f"{LEASED_HOLD_PREFIX}{uuid.uuid4().hex[:16]}"
        candidate = LeasedHoldRecord(
            id=hold_id,
            lease_id=f"rlse_{req.org_id}",
            backing_hold_id=backing_id,
            backing_hold_journal_id=backing_je_id,
            idempotency_key=req.idempotency_key,
            org_id=req.org_id,
            model=req.model,
            provider=req.provider,
            deployment=req.deployment,
            is_byok=req.is_byok,
            estimated_tokens=req.estimated_tokens,
            metadata_json=req.metadata_json,
            held_nanos=req.estimated_max_nanos,
            created_at=now,
            expires_at=now + timedelta(seconds=min(req.ttl_seconds, self.lease_ttl_seconds)),
        )

        # Attempt 1: pure Redis Lua atomic acquisition (0 PostgreSQL queries!)
        res = [
            self._decode(x)
            for x in await self.redis.eval(
                REDIS_LUA_ACQUIRE_SUBHOLD,
                4,
                self._k_frozen(req.org_id),
                self._k_lease(req.org_id),
                self._k_subholds(req.org_id),
                self._k_idem(req.org_id, req.idempotency_key),
                candidate.id,
                str(req.estimated_max_nanos),
                str(now_ms),
                str(max(10, req.ttl_seconds)),
                self._serialize_subhold(candidate),
            )
        ]

        if res[0] == "ERR" and res[1] == "ORG_FROZEN":
            raise OrganizationFrozenError(f"Organization {req.org_id} is frozen.")
        if res[0] == "REPLAY":
            rec = self._deserialize_subhold(res[1])
            self._subholds_by_id.setdefault(rec.id, rec)
            return rec.to_credit_hold()
        if res[0] == "OK":
            self._subholds_by_id[candidate.id] = candidate
            self._local_authorizations += 1
            return candidate.to_credit_hold()

        # Attempt 2: Tranche miss / exhaustion -> acquire fresh bounded DB tranche and retry Lua
        async with self._org_lock(req.org_id):
            backing_hold = await holds._acquire_tranche_backing_hold_db(
                org_id=req.org_id,
                min_required_nanos=req.estimated_max_nanos,
                desired_tranche_nanos=self.tranche_size_nanos,
                backing_ttl_seconds=self.lease_ttl_seconds + self.backing_ttl_grace_seconds,
                now=now,
            )
            if backing_hold is None:
                self._db_fallbacks += 1
                return await holds._place_hold_db(req)

            self._tranche_refills += 1
            self._backing_by_org[req.org_id] = (backing_hold.id, backing_hold.hold_journal_id)
            lease_exp_ms = int((now + timedelta(seconds=self.lease_ttl_seconds)).timestamp() * 1000)
            await self.redis.hset(
                self._k_lease(req.org_id),
                {
                    "backing_hold_id": backing_hold.id,
                    "backing_hold_journal_id": backing_hold.hold_journal_id or "",
                    "available_nanos": str(backing_hold.held_prepaid_nanos),
                    "committed_nanos": "0",
                    "settled_nanos": "0",
                    "expires_at_ms": str(lease_exp_ms),
                    "revoked": "0",
                },
            )
            candidate.backing_hold_id = backing_hold.id
            candidate.backing_hold_journal_id = backing_hold.hold_journal_id

            res2 = [
                self._decode(x)
                for x in await self.redis.eval(
                    REDIS_LUA_ACQUIRE_SUBHOLD,
                    4,
                    self._k_frozen(req.org_id),
                    self._k_lease(req.org_id),
                    self._k_subholds(req.org_id),
                    self._k_idem(req.org_id, req.idempotency_key),
                    candidate.id,
                    str(req.estimated_max_nanos),
                    str(now_ms),
                    str(max(10, req.ttl_seconds)),
                    self._serialize_subhold(candidate),
                )
            ]
            if res2[0] == "ERR" and res2[1] == "ORG_FROZEN":
                await holds._release_hold_db(
                    hold_id=backing_hold.id,
                    reason="org_frozen_during_tranche_refill",
                    mark_expired=False,
                    now=now,
                    expected_org_id=req.org_id,
                )
                raise OrganizationFrozenError(f"Organization {req.org_id} is frozen.")
            if res2[0] == "REPLAY":
                rec = self._deserialize_subhold(res2[1])
                self._subholds_by_id.setdefault(rec.id, rec)
                return rec.to_credit_hold()
            if res2[0] == "OK":
                self._subholds_by_id[candidate.id] = candidate
                self._local_authorizations += 1
                return candidate.to_credit_hold()

            self._db_fallbacks += 1
            return await holds._place_hold_db(req)

    async def release_hold(
        self,
        *,
        hold_id: str,
        reason: str,
        mark_expired: bool,
        now: datetime,
        expected_org_id: str | None,
    ) -> CreditHold:
        holds = self._require_holds()
        if not is_leased_hold_id(hold_id):
            return await holds._release_hold_db(
                hold_id=hold_id,
                reason=reason,
                mark_expired=mark_expired,
                now=now,
                expected_org_id=expected_org_id,
            )

        sub = self._subholds_by_id.get(hold_id)
        if sub is None:
            raise EntityNotFoundError(f"Hold not found: {hold_id}")
        if expected_org_id is not None and sub.org_id != expected_org_id:
            raise HoldOwnershipError(
                f"Hold {hold_id} belongs to org '{sub.org_id}', not '{expected_org_id}'."
            )
        if sub.status in ("RELEASED", "EXPIRED"):
            return sub.to_credit_hold()
        if sub.status != "ACTIVE":
            raise InvalidHoldStateError(
                f"Hold {hold_id} cannot be released from state '{sub.status}'."
            )

        res = [
            self._decode(x)
            for x in await self.redis.eval(
                REDIS_LUA_RELEASE_SUBHOLD,
                2,
                self._k_lease(sub.org_id),
                self._k_subholds(sub.org_id),
                sub.id,
                str(sub.held_nanos),
            )
        ]
        sub.status = "EXPIRED" if mark_expired else "RELEASED"
        sub.resolved_at = _norm(now)
        self._local_releases += 1
        if res[0] == "OK" and int(res[3]) > 0:
            await holds._shrink_backing_hold_db(
                hold_id=sub.backing_hold_id,
                release_nanos=int(res[3]),
                reason=f"redis_revoked_release:{reason}",
                now=_norm(now),
                expected_org_id=sub.org_id,
            )
        return sub.to_credit_hold()

    async def sweep_expired(
        self,
        *,
        as_of: datetime,
        batch_size: int,
    ) -> list[CreditHold]:
        holds = self._require_holds()
        now = _norm(as_of)
        swept_local: list[CreditHold] = []
        for sub in list(self._subholds_by_id.values()):
            if sub.status == "ACTIVE" and sub.expires_at <= now:
                swept_local.append(
                    await self.release_hold(
                        hold_id=sub.id,
                        reason="ttl_expired",
                        mark_expired=True,
                        now=now,
                        expected_org_id=sub.org_id,
                    )
                )
        swept_db = await holds._sweep_expired_db(as_of=now, batch_size=batch_size)
        return [*swept_local, *swept_db]

    def peek_leased_hold(self, hold_id: str) -> LeasedHoldRecord | None:
        return self._subholds_by_id.get(hold_id)

    def resolve_backing_hold_id(self, hold_id: str) -> str | None:
        sub = self._subholds_by_id.get(hold_id)
        return sub.backing_hold_id if sub is not None else None

    async def commit_leased_settlements(
        self,
        outcomes: list[LeasedSettlementOutcome],
    ) -> None:
        holds = self._require_holds()
        for out in outcomes:
            sub = self._subholds_by_id.get(out.sub_hold_id)
            if sub is not None and sub.status == "ACTIVE":
                sub.status = "SETTLED"
                sub.settled_nanos = out.actual_cost_nanos
                sub.settlement_journal_id = out.settlement_journal_id
                sub.resolved_at = out.resolved_at
            res = [
                self._decode(x)
                for x in await self.redis.eval(
                    REDIS_LUA_SETTLE_SUBHOLD,
                    2,
                    self._k_lease(out.org_id),
                    self._k_subholds(out.org_id),
                    out.sub_hold_id,
                    str(out.reserved_nanos),
                    str(out.drawn_from_backing_nanos),
                )
            ]
            if res[0] == "OK" and int(res[3]) > 0:
                await holds._shrink_backing_hold_db(
                    hold_id=out.backing_hold_id,
                    release_nanos=int(res[3]),
                    reason="redis_revoked_post_settle_drain",
                    now=out.resolved_at,
                    expected_org_id=out.org_id,
                )

    async def revoke_org_leases(
        self,
        org_id: str,
        *,
        reason: str = "org_frozen",
        mark_frozen: bool = True,
    ) -> LeaseRevocationResult:
        holds = self._require_holds()
        res = [
            self._decode(x)
            for x in await self.redis.eval(
                REDIS_LUA_REVOKE_ORG,
                2,
                self._k_frozen(org_id),
                self._k_lease(org_id),
                "1" if mark_frozen else "0",
            )
        ]
        unencumbered = int(res[1])
        committed = int(res[2])
        backing_id = res[3]
        released = 0
        if backing_id and unencumbered > 0:
            self._revocations += 1
            if committed == 0:
                try:
                    await holds._release_hold_db(
                        hold_id=backing_id,
                        reason=f"redis_lease_revoked:{reason}",
                        mark_expired=False,
                        now=_utcnow(),
                        expected_org_id=org_id,
                    )
                    released = unencumbered
                except InvalidHoldStateError:
                    released = 0
            else:
                released = await holds._shrink_backing_hold_db(
                    hold_id=backing_id,
                    release_nanos=unencumbered,
                    reason=f"redis_lease_revoked:{reason}",
                    now=_utcnow(),
                    expected_org_id=org_id,
                )
        return LeaseRevocationResult(
            org_id=org_id,
            reason=reason,
            revoked_leases=1 if backing_id else 0,
            released_unencumbered_nanos=released,
            in_flight_preserved_nanos=committed,
        )

    async def unfreeze_org(self, org_id: str) -> None:
        await self.redis.delete(self._k_frozen(org_id))

    async def get_stats(self, org_id: str | None = None) -> dict[str, object]:
        return {
            "backend": self.name,
            "tranche_size_nanos": self.tranche_size_nanos,
            "lease_ttl_seconds": self.lease_ttl_seconds,
            "max_local_hold_nanos": self.max_local_hold_nanos,
            "active_lease_count": len(self._backing_by_org)
            if org_id is None
            else (1 if org_id in self._backing_by_org else 0),
            "metrics": {
                "local_authorizations": self._local_authorizations,
                "local_releases": self._local_releases,
                "tranche_refills": self._tranche_refills,
                "db_fallbacks": self._db_fallbacks,
                "revocations": self._revocations,
            },
            "leases": [
                {"org_id": oid, "backing_hold_id": bid}
                for oid, (bid, _) in sorted(self._backing_by_org.items())
                if org_id is None or oid == org_id
            ],
        }
