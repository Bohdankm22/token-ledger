"""Scoped per-tenant API keys (`tl_live_<prefix>_<secret>`), RBAC & org boundary isolation.

Security properties:
- Plaintext API keys use 256 bits of CSPRNG entropy (`secrets.token_urlsafe(32)`) and are returned
  only once at creation or rotation time.
- Only the public prefix (`tl_live_<8hex>`) and SHA-256 hex digest (`key_hash`) are stored at rest.
- Organization-scoped keys (`org_id != None`) can never hold global `admin:*` privileges and are
  strictly confined to their bound `org_id` across every read and write route.
"""

from __future__ import annotations

import hashlib
import hmac
import secrets
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import select

from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    ForbiddenError,
    InvalidRequestError,
    TenantIsolationError,
    UnauthorizedError,
)
from token_ledger.models import ApiKey, Organization

SCOPE_ADMIN = "admin:*"
SCOPE_HOLDS_WRITE = "holds:write"
SCOPE_USAGE_WRITE = "usage:write"
SCOPE_ORG_READ = "org:read"

VALID_SCOPES: frozenset[str] = frozenset(
    {
        SCOPE_ADMIN,
        SCOPE_HOLDS_WRITE,
        SCOPE_USAGE_WRITE,
        SCOPE_ORG_READ,
    }
)
DEFAULT_TENANT_SCOPES: tuple[str, ...] = (
    SCOPE_HOLDS_WRITE,
    SCOPE_USAGE_WRITE,
    SCOPE_ORG_READ,
)


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _norm(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def hash_api_key(plaintext_key: str) -> str:
    """Compute deterministic SHA-256 hex digest of an API key."""
    return hashlib.sha256(plaintext_key.encode("utf-8")).hexdigest()


def generate_api_key_token() -> tuple[str, str, str]:
    """Generate `(plaintext_key, key_prefix, sha256_hash)` with 256-bit secret entropy."""
    prefix = f"tl_live_{secrets.token_hex(4)}"
    secret_part = secrets.token_urlsafe(32)
    plaintext = f"{prefix}_{secret_part}"
    return plaintext, prefix, hash_api_key(plaintext)


def normalize_scopes(scopes: Iterable[str] | None, *, org_id: str | None) -> list[str]:
    if scopes is None:
        resolved = list(DEFAULT_TENANT_SCOPES) if org_id is not None else [SCOPE_ADMIN]
    else:
        resolved = sorted({s.strip() for s in scopes if s and s.strip()})
    if not resolved:
        raise InvalidRequestError("At least one valid scope is required.")
    invalid = [s for s in resolved if s not in VALID_SCOPES]
    if invalid:
        raise InvalidRequestError(
            f"Unsupported scope(s) {invalid}; valid scopes are {sorted(VALID_SCOPES)}."
        )
    if org_id is not None and SCOPE_ADMIN in resolved:
        raise InvalidRequestError(
            "Organization-scoped API keys cannot hold global 'admin:*' scope."
        )
    return sorted(resolved)


@dataclass(frozen=True)
class AuthPrincipal:
    key_id: str
    org_id: str | None
    scopes: frozenset[str]
    auth_source: str  # "api_key" | "root_env" | "open_dev"

    @property
    def is_admin(self) -> bool:
        return SCOPE_ADMIN in self.scopes

    def require_scope(self, *any_of_scopes: str) -> None:
        if self.is_admin:
            return
        if any(scope in self.scopes for scope in any_of_scopes):
            return
        needed = " or ".join(any_of_scopes)
        raise ForbiddenError(
            f"API key '{self.key_id}' lacks required scope ({needed}); "
            f"granted scopes: {sorted(self.scopes)}."
        )

    def enforce_org(self, target_org_id: str) -> None:
        if self.org_id is not None and self.org_id != target_org_id:
            raise TenantIsolationError(
                f"API key '{self.key_id}' is scoped to org '{self.org_id}' "
                f"and cannot access org '{target_org_id}'."
            )

    def effective_org_filter(self, requested_org_id: str | None) -> str | None:
        if self.org_id is None:
            return requested_org_id
        if requested_org_id is not None and requested_org_id != self.org_id:
            raise TenantIsolationError(
                f"API key '{self.key_id}' is scoped to org '{self.org_id}' "
                f"and cannot query org '{requested_org_id}'."
            )
        return self.org_id


@dataclass(frozen=True)
class IssuedApiKey:
    record: ApiKey
    plaintext_key: str


def serialize_api_key(ak: ApiKey, *, now: datetime | None = None) -> dict[str, object]:
    ts = _norm(now) or _utcnow()
    exp = _norm(ak.expires_at)
    rev = _norm(ak.revoked_at)
    used = _norm(ak.last_used_at)
    created = _norm(ak.created_at) or ts

    if rev is not None:
        status = "REVOKED"
    elif exp is not None and exp <= ts:
        status = "EXPIRED"
    else:
        status = "ACTIVE"

    return {
        "key_id": ak.id,
        "org_id": ak.org_id,
        "name": ak.name,
        "key_prefix": ak.key_prefix,
        "scopes": ak.scopes.split() if ak.scopes else [],
        "status": status,
        "expires_at": exp.isoformat() if exp is not None else None,
        "revoked_at": rev.isoformat() if rev is not None else None,
        "rotated_from_id": ak.rotated_from_id,
        "last_used_at": used.isoformat() if used is not None else None,
        "created_at": created.isoformat(),
    }


class AuthService:
    def __init__(self, db: Database) -> None:
        self.db = db

    async def create_api_key(
        self,
        *,
        name: str,
        org_id: str | None = None,
        scopes: Iterable[str] | None = None,
        expires_at: datetime | None = None,
        now: datetime | None = None,
    ) -> IssuedApiKey:
        clean_name = name.strip()
        if not clean_name:
            raise InvalidRequestError("API key name cannot be empty.")
        canonical_scopes = normalize_scopes(scopes, org_id=org_id)
        ts = _norm(now) or _utcnow()
        exp = _norm(expires_at)
        if exp is not None and exp <= ts:
            raise InvalidRequestError("API key expires_at must be in the future.")

        plaintext, prefix, digest = generate_api_key_token()
        lock_keys = [f"apikey_org:{org_id}"] if org_id else ["apikey_global"]
        async with self.db.transaction(lock_keys=lock_keys) as session:
            if org_id is not None:
                org = await session.get(Organization, org_id)
                if org is None:
                    raise EntityNotFoundError(f"Organization not found: {org_id}")

            ak = ApiKey(
                id=f"ak_{uuid.uuid4().hex[:16]}",
                org_id=org_id,
                name=clean_name,
                key_prefix=prefix,
                key_hash=digest,
                scopes=" ".join(canonical_scopes),
                expires_at=exp,
                revoked_at=None,
                rotated_from_id=None,
                last_used_at=None,
                created_at=ts,
            )
            session.add(ak)
            await session.flush()
            return IssuedApiKey(record=ak, plaintext_key=plaintext)

    async def authenticate_token(
        self,
        plaintext_key: str,
        *,
        now: datetime | None = None,
    ) -> AuthPrincipal:
        if not plaintext_key:
            raise UnauthorizedError("Missing API key.")
        ts = _norm(now) or _utcnow()
        digest = hash_api_key(plaintext_key)

        async with self.db.session_factory() as session:
            ak = (
                await session.execute(select(ApiKey).where(ApiKey.key_hash == digest))
            ).scalar_one_or_none()

        if ak is None or not hmac.compare_digest(ak.key_hash, digest):
            raise UnauthorizedError("Invalid or unknown API key.")
        if ak.revoked_at is not None:
            raise UnauthorizedError("API key has been revoked.")
        exp = _norm(ak.expires_at)
        if exp is not None and exp <= ts:
            raise UnauthorizedError("API key has expired.")

        prev_used = _norm(ak.last_used_at)
        if prev_used is None or (ts - prev_used) >= timedelta(seconds=1):
            async with self.db.transaction(lock_keys=[f"apikey_touch:{ak.id}"]) as session:
                managed = await session.get(ApiKey, ak.id)
                if managed is not None and managed.revoked_at is None:
                    managed.last_used_at = ts

        return AuthPrincipal(
            key_id=ak.id,
            org_id=ak.org_id,
            scopes=frozenset(ak.scopes.split()),
            auth_source="api_key",
        )

    async def revoke_api_key(
        self,
        key_id: str,
        *,
        now: datetime | None = None,
    ) -> ApiKey:
        ts = _norm(now) or _utcnow()
        async with self.db.transaction(lock_keys=[f"apikey:{key_id}"]) as session:
            ak = await session.get(ApiKey, key_id)
            if ak is None:
                raise EntityNotFoundError(f"API key not found: {key_id}")
            if ak.revoked_at is None:
                ak.revoked_at = ts
                await session.flush()
            return ak

    async def rotate_api_key(
        self,
        key_id: str,
        *,
        name: str | None = None,
        scopes: Iterable[str] | None = None,
        expires_at: datetime | None = None,
        keep_existing_expiry: bool = True,
        now: datetime | None = None,
    ) -> IssuedApiKey:
        ts = _norm(now) or _utcnow()
        plaintext, prefix, digest = generate_api_key_token()

        async with self.db.transaction(lock_keys=[f"apikey:{key_id}"]) as session:
            old_ak = await session.get(ApiKey, key_id)
            if old_ak is None:
                raise EntityNotFoundError(f"API key not found: {key_id}")
            if old_ak.revoked_at is not None:
                raise InvalidRequestError(f"Cannot rotate already-revoked API key '{key_id}'.")

            target_name = name.strip() if name is not None else old_ak.name
            if not target_name:
                raise InvalidRequestError("API key name cannot be empty.")

            raw_scopes = scopes if scopes is not None else old_ak.scopes.split()
            canonical_scopes = normalize_scopes(raw_scopes, org_id=old_ak.org_id)

            if expires_at is not None:
                exp = _norm(expires_at)
            elif keep_existing_expiry:
                exp = _norm(old_ak.expires_at)
            else:
                exp = None
            if exp is not None and exp <= ts:
                raise InvalidRequestError("Rotated API key expires_at must be in the future.")

            old_ak.revoked_at = ts
            new_ak = ApiKey(
                id=f"ak_{uuid.uuid4().hex[:16]}",
                org_id=old_ak.org_id,
                name=target_name,
                key_prefix=prefix,
                key_hash=digest,
                scopes=" ".join(canonical_scopes),
                expires_at=exp,
                revoked_at=None,
                rotated_from_id=old_ak.id,
                last_used_at=None,
                created_at=ts,
            )
            session.add(new_ak)
            await session.flush()
            return IssuedApiKey(record=new_ak, plaintext_key=plaintext)

    async def list_api_keys(self, *, org_id: str | None = None) -> list[ApiKey]:
        async with self.db.session_factory() as session:
            stmt = select(ApiKey).order_by(ApiKey.created_at.desc())
            if org_id is not None:
                stmt = stmt.where(ApiKey.org_id == org_id)
            rows = (await session.execute(stmt)).scalars().all()
            return list(rows)
