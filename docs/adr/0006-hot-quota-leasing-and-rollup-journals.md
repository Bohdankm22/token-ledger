# ADR 0006: Split Hot-Plane Quota Tranche Leasing & Micro-Batched Double-Entry Rollup Journals

- **Status:** Accepted
- **Date:** 2026-12
- **Related Issues:** [#11](https://github.com/Bohdankm22/token-ledger/issues/11), [#55](https://github.com/Bohdankm22/token-ledger/issues/55), [#57](https://github.com/Bohdankm22/token-ledger/issues/57)

## Context

Even after partitioning hot global system accounts into 64-way `sys:usage_revenue:00..63`, `sys:inference_cogs:00..63`, `sys:provider_payable:00..63`, and 16-way `sys:stripe_clearing:00..15` shards (Day 11), a single "whale" enterprise organization launching `1,000–5,000+` concurrent agentic or streaming LLM requests per second still serializes on three per-tenant PostgreSQL rows:

1. `org:<id>:prepaid_credits` (`SELECT ... FOR UPDATE`)
2. `org:<id>:held_credits` (`SELECT ... FOR UPDATE`)
3. `credit_grants` FIFO rows (`WHERE org_id = :org FOR UPDATE`)

Under single-org burst traffic, synchronous per-request double-entry holds and per-request settlement journals add multi-millisecond pre-flight TTFT latency and generate `2 × N` database transactions (`2N` journal entries, `6N–8N` ledger lines) for `N` sub-cent inference calls.

Reaching `5,000–100,000+` single-org RPS without sacrificing double-entry accounting or zero-broker local ergonomics requires separating **hot-path credit admission** from **warm double-entry settlement** while preserving all six financial reconciliation invariants to the exact nanodollar.

## Decisions

### 1. Pluggable `HoldAdmissionBackend` with Bounded Quota Tranche Leasing
- Introduce a `HoldAdmissionBackend` protocol with three implementations in `admission_backend.py`:
  - **`PostgresHoldAdmissionBackend` (default):** Preserves zero-config synchronous ACID behavior for local development and single-node deployments.
  - **`QuotaTrancheLeaseBackend`:** Workers lease bounded prepaid micro-tranches (default `$1.00`, TTL `60s`) from PostgreSQL via a **real double-entry backing `CreditHold`** (`model = "__quota_tranche_lease__"`, moving `tranche_nanos` from `org:<id>:prepaid_credits` to `org:<id>:held_credits` in 1 transaction). Sub-cent holds (`lhld_*`) authorize, idempotently replay, release, and expire locally in `< 1 ms` p99 (`~0.02–0.10 ms`) with zero per-hold PostgreSQL queries.
    - **Adaptive Sizing & Dust Defragmentation:** Tranches automatically clamp to `min(desired_tranche, available_prepaid, spend_cap_headroom)` and consolidate fragmented leftover dust back to `prepaid_credits` before refilling, guaranteeing 100% wallet spendability and zero spend-cap overshoot.
    - **Automatic DB Fallback:** Holds exceeding `max_local_hold_nanos`, project/agent-run scoped holds, postpaid-only wallets, and organizations with active periodic `BudgetPolicy` caps route transparently to synchronous ACID DB admission so no governance rule is ever bypassed.
  - **`RedisLuaHoldAdmissionBackend`:** Multi-worker hot-plane adapter executing atomic Redis Lua scripts (`REDIS_LUA_ACQUIRE_SUBHOLD`, `REDIS_LUA_RELEASE_SUBHOLD`, `REDIS_LUA_SETTLE_SUBHOLD`, `REDIS_LUA_REVOKE_ORG`) compatible with `redis.asyncio.Redis` (zero hard broker dependency when unused).

### 2. Immediate Lease Revocation on Dispute / Organization Freeze
- Flipping `organizations.is_frozen = TRUE` (via Stripe `charge.dispute.created`, `POST /v1/orgs/{id}/freeze`, or `LedgerService.set_organization_frozen`) immediately invokes `admission.revoke_org_leases(org_id, mark_frozen=True)`:
  1. New hot-path holds are rejected in microseconds with `403 OrganizationFrozenError`.
  2. All **unencumbered** tranche headroom (`backing_remaining_nanos - committed_in_flight_nanos`) is immediately returned from `org:<id>:held_credits` to `org:<id>:prepaid_credits` via `CREDIT_HOLD_PARTIAL_RELEASE` / `CREDIT_HOLD_RELEASED`, making unspent funds available for chargeback clawback.
  3. Already-authorized in-flight sub-holds remain backed and settle cleanly; once `committed_in_flight_nanos` reaches `0`, any residual surplus drains automatically back to `prepaid_credits`.

### 3. Pluggable `UsageSink` & Micro-Batched Rollup Settlement (`USAGE_ROLLUP_SETTLE`)
- Introduce `UsageSink` (`InMemoryUsageSink` + crash-recoverable write-ahead `DurableJsonlUsageSink`; swappable with Kafka / Redpanda / Redis Streams) buffering immutable `UsageEnvelope`s off the hot LLM completion path (`POST /v1/usage/events/buffered`, HTTP `202 Accepted`) with immediate `(idempotency_key, payload_hash)` deduplication.
- `RollupSettlementService.flush()` drains buffered envelopes, prices each event deterministically at its `event_timestamp` (honoring custom `PricingOverride`, progressive `VolumeDiscountTier`s, `BYOK`, multimodal dimensions, and upstream COGS), and groups by `(org_id, model, pricing_version_id, window_start)`.
- Each rollup bucket commits in **1 ACID transaction**:
  - 1 batched DB idempotency check (`IN (...)`),
  - 1 `FOR UPDATE` per distinct backing tranche `CreditHold`,
  - 1 aggregated FIFO `CreditGrant` drawdown,
  - **1 balanced rollup `JournalEntry` (`entry_type = "USAGE_ROLLUP_SETTLE"`)** routed to a sharded `sys:usage_revenue:XX` / `sys:inference_cogs:XX` / `sys:provider_payable:XX` triplet,
  - Bulk insert of every raw `UsageEvent` with `UsageEvent.journal_entry_id = rollup_entry.id` and `UsageEvent.hold_id = backing_hold.id`.
- In-memory lease settlement state (`commit_leased_settlements`) updates **strictly after** the PostgreSQL transaction commits so a rollback can never desynchronize local leases from the ledger.

## Failure Modes & Bounded Exposure Guarantees

| Failure Scenario | System Behavior & Financial Bound |
|---|---|
| **Worker crash (OOM / SIGKILL) holding an active tranche** | Backing `CreditHold` expires automatically after `lease_ttl_seconds + grace` (`~75s`) via `POST /v1/holds/sweep-expired`; worst-case temporarily encumbered prepaid funds per worker are strictly bounded by `tranche_size_nanos` (`$1.00`), with **zero** unbacked over-spend. |
| **Worker crash before `UsageSink` flush** | `DurableJsonlUsageSink` persists each `UsageEnvelope` to append-only JSONL before acknowledging; on restart, pending envelopes reload and settle idempotently by `idempotency_key`. |
| **Duplicate delivery across sync + buffered endpoints** | Identical `compute_payload_hash()` and `usage_events.idempotency_key UNIQUE` guarantee exact-once charging; mismatched payloads raise `409 IdempotencyConflictError`. |
| **Mid-stream chargeback (`charge.dispute.created`)** | Instant freeze blocks new hot holds in `< 0.1 ms`, immediately returns unencumbered tranche funds to `prepaid_credits`, and honors already-authorized in-flight streams without drifting `held_credits`. |
| **Rollup DB transaction error on one tenant bucket** | Failed bucket rolls back atomically; untouched sibling buckets are requeued to `UsageSink` so zero events are dropped. |

## Verification & Reconciliation Invariants

Every state transition preserves all **6 financial reconciliation assertions** (`ReconciliationService.run_reconciliation() == "CLEAN"`):
1. `SUM(DEBIT) == SUM(CREDIT)` and materialized account balances match `O(delta)` checkpoint replay (`checkpoint_drift_nanos == 0`).
2. `SUM(usage_events.computed_cost_nanos) == SUM(CREDIT sys:usage_revenue:*)` (including `USAGE_ROLLUP_SETTLE`).
3. `SUM(usage_events.upstream_cogs_nanos) == SUM(DEBIT sys:inference_cogs:*) == SUM(sys:provider_payable:*)`.
4. `sys:stripe_clearing:*` equals net Stripe flows plus direct prepaid grants.
5. `SUM(ACTIVE credit_holds.held_prepaid_nanos) == SUM(org:*:held_credits)` across both direct holds and partially consumed/shrunk tranche backing holds.
6. `SUM(org:*:prepaid_credits + org:*:held_credits) == SUM(credit_grants.remaining_nanos)`.

In `benchmarks/bench_ingestion.py`, single-whale-org **Hot Quota Leasing + Micro-Batched Rollup** sustains **`> 5,000` hot lifecycles/sec** at **`< 1 ms` p99** pre-flight latency while compressing `2,000` raw usage events into **1 rollup `JournalEntry`** (`2,000×` lower journal write amplification).
