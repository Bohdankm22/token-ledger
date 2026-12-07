# TokenLedger

[![CI](https://github.com/Bohdankm22/token-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/Bohdankm22/token-ledger/actions/workflows/ci.yml)

**Production-grade double-entry billing ledger, pre-flight credit holds, idempotent LLM usage metering, and 3-way Stripe reconciliation engine for AI & agentic workloads.**

![TokenLedger Live Console Preview](docs/assets/console-preview.png)

---

## Why TokenLedger Exists

Traditional SaaS billing engines break down when applied to high-throughput LLM and agentic AI APIs:

1. **Sub-cent precision loss:** A single cached input token on Claude Haiku costs `$0.00000008` (`$0.08 / 1M tokens`). Floating-point arithmetic accumulates rounding drift; integer cents force premature rounding across millions of requests.
2. **Streaming & agentic TOCTOU double-spend:** An agentic Claude call can stream for 60+ seconds before final token usage is known. Checking `balance > 0` before inference and deducting *afterward* lets 500 parallel requests bypass a `$25` cap and burn `$250` of uncollectible GPU compute.
3. **Out-of-order & at-least-once telemetry:** Network retries, dead-letter replays, and Batch API jobs arrive duplicate or hours late — often *after* a model price change.
4. **Chargeback & stolen-card ("LLM jacking") exposure:** Stripe handles payment rails well, but does not enforce sub-second token spend caps or freeze new holds the instant a dispute arrives while still capturing already-authorized in-flight streams.

**TokenLedger** solves all four by combining payment-network clearing mechanics (**Authorization & Capture holds**) with an **append-only BIGINT nanodollar double-entry ledger** (`1 USD = 1,000,000,000 nanos`).

> **Provider-agnostic core:** The ledger, pricing engine, and REST API work with **any LLM provider** (OpenAI, Anthropic, Gemini, Llama, or custom models published via `POST /v1/pricing`). Default seed rates and the high-level `MeteredAnthropicClient` wrapper use Claude models as a built-in example because Claude pricing exercises cache writes (`1.25×`), cache reads (`0.10×`), `>200K` long-context multipliers, and `50%` Batch discounts.

---

## Architecture

```mermaid
flowchart LR
    SDK["MeteredAnthropicClient\n(Python SDK + Durable JSONL DLQ)"] -->|"1. POST /v1/holds (Pre-Auth)"| API["FastAPI Ledger API\n(Async Python 3.12+)"]
    SDK -->|"2. Stream / Invoke"| LLM["Claude / LLM API"]
    SDK -->|"3. POST /v1/usage/events\n(Idempotent Settle)"| API

    Stripe["Stripe Webhooks\n(HMAC-SHA256 Signed)"] -->|"invoice.paid / refund / dispute"| API
    UI["Live Billing, QA & Chaos Console\n(Next.js 15 + TypeScript + BigInt)"] -->|"REST API"| API

    API -->|"Batched sorted advisory locks\n+ FOR UPDATE + DB Triggers"| DB[("PostgreSQL 16\n(or SQLite WAL locally)")]
    DB -->|"REPEATABLE READ Snapshot"| Recon["3-Way (5-Assertion) Reconciliation\n(Usage ↔ Ledger ↔ Stripe ↔ Grants)"]
```

### Pre-Flight Hold Lifecycle

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: POST /v1/holds\n(DEBIT prepaid, CREDIT held; or postpaid credit line)
    ACTIVE --> SETTLED: POST /v1/usage/events (with hold_id)\n(Verify org ownership, capture even if frozen mid-stream, FIFO burn)
    ACTIVE --> RELEASED: POST /v1/holds/{id}/release\n(Upstream 429/529 or abort — restores funds & offsets AR)
    ACTIVE --> EXPIRED: POST /v1/holds/sweep-expired\n(SQL-indexed TTL sweep — prevents stranded credits)
```

---

## Double-Entry Accounting Model

Every state transition writes an immutable `journal_entries` header and balanced `ledger_lines` rows where `SUM(DEBIT) == SUM(CREDIT)` in exact 64-bit integer **nanodollars** (`float` inputs raise `TypeError`). Both **PostgreSQL triggers** (deferred per-journal balance check + append-only `BEFORE UPDATE OR DELETE` protection) and **non-negative `LIABILITY` check constraints** enforce invariants directly inside the database.

| Event | Debit Account | Credit Account | Notes |
|---|---|---|---|
| **Stripe Top-Up (`invoice.paid`)** | `sys:stripe_clearing` (Asset) | `org:<id>:prepaid_credits` (Liability) | Settles any `postpaid_ar` first; creates `PREPAID` credit grant |
| **Promotional Grant** | `sys:promo_marketing_expense` (Expense) | `org:<id>:prepaid_credits` (Liability) | Priority `1`, burns FIFO by earliest `expires_at` before `PREPAID` |
| **Grant Expiry Sweep** | `org:<id>:prepaid_credits` | `sys:promo_marketing_expense` (or `sys:expired_credit_breakage`) | Lazily swept before new holds and via `POST /v1/credits/sweep-expired` |
| **Pre-Flight Hold (`HOLD`)** | `org:<id>:prepaid_credits` | `org:<id>:held_credits` | Supports enterprise `postpaid_credit_limit_nanos` & `spend_limit_nanos` caps |
| **Hold Settlement (`SETTLE`)** | `org:<id>:held_credits` (+ `postpaid_ar` if overage) | `sys:usage_revenue` (+ surplus back to `prepaid_credits`) | Verifies `hold.org_id == org_id`; captures in-flight holds even if org froze mid-stream |
| **Hold Release / TTL Expiry** | `org:<id>:held_credits` | `org:<id>:prepaid_credits` | Restores reserved funds and auto-offsets any excess `postpaid_ar` deficit |
| **Stripe Refund** | `org:<id>:prepaid_credits` (+ `sys:refund_contra_revenue` / `postpaid_ar`) | `sys:stripe_clearing` | Never drives `sys:usage_revenue` negative; locks & cuts `PREPAID` grants cleanly |
| **Dispute Opened** | `org:<id>:disputed_ar` | `sys:stripe_clearing` | Atomically sets `organizations.is_frozen = true` to halt new token burn |
| **Dispute Lost (Chargeback)** | `org:<id>:prepaid_credits` (unspent clawback) + `sys:chargeback_loss` (net burn) | `org:<id>:disputed_ar` | Claws back unspent prepaid credits first so chargeback expense reflects true loss |

---

## Key Capabilities

- **Exact Nanodollar Math & Modern LLM Pricing:** Native integer pricing for standard input/output tokens, prompt cache writes (`1.25×`), cache reads (`0.10×`), long-context (`>200K` input tokens) tier multipliers, server-side tool calls, and `50%` Batch API discounts.
- **Database-Enforced Immutability & Double-Entry Invariants:** `BIGSERIAL` ledger lines, active SQLAlchemy `version_id_col` optimistic locking, `CHECK (account_type != 'LIABILITY' OR balance_nanos >= 0)`, append-only `BEFORE UPDATE OR DELETE` triggers (PostgreSQL & SQLite), and deferred PostgreSQL `CONSTRAINT TRIGGER` checking `SUM(DEBIT) == SUM(CREDIT)` at commit.
- **Effective-Dated Cached Pricing Catalog:** Late-arriving Batch API and DLQ events resolve pricing using `[effective_from, effective_to)` at `event_timestamp` from an in-memory write-invalidated cache.
- **Idempotency with Payload Fingerprinting:** Replaying `(idempotency_key, identical payload)` returns the original event cleanly; reusing a key with mutated tokens returns `409 Conflict`.
- **Deadlock-Free Concurrency:** Single-roundtrip batched `pg_advisory_xact_lock` via `unnest(...) WITH ORDINALITY ORDER BY ord` + `SELECT ... FOR UPDATE ORDER BY id` on PostgreSQL 16 (and sorted async locks + WAL on local SQLite).
- **Snapshot-Consistent 5-Assertion Financial Reconciliation:** Runs pure SQL `SUM()` / `COUNT()` aggregates inside a single `REPEATABLE READ READ ONLY` transaction verifying: (1) `SUM(debits) == SUM(credits)` & zero materialized drift, (2) `SUM(usage_events) == sys:usage_revenue`, (3) Stripe net settled vs `sys:stripe_clearing`, (4) `ACTIVE` prepaid holds vs `held_credits`, and (5) `prepaid + held == SUM(credit_grants.remaining_nanos)`.
- **Hardened Python SDK (`token-ledger-sdk`):** `MeteredAnthropicClient` supports both `messages_create()` and streaming `messages_stream()`, exception-safe `release_hold()` fallback, and durable JSONL `RetryDeadLetterQueue` persistence across worker restarts.
- **Next.js 15 + TypeScript Live Console (`BigInt`-safe):** Real-time ledger KPIs, organization & FIFO grant inspector, interactive **QA & Manual Testing Workbench**, usage event & reconciliation history tabs with clickable journal-entry lineage highlighting, one-click Chaos Simulator, and production security gates (`ENABLE_DEMO_ENDPOINTS`, `LEDGER_API_KEY`).

---

## Verified Test, Chaos & Benchmark Results

All **26 automated tests** — including a **500-concurrent hold+settle chaos storm** against a tight `$25.00` budget, **live concurrent snapshot reconciliation**, **DB append-only trigger proofs**, **expired promo/chargeback/refund-under-hold adversarial suites**, and **Hypothesis property-based proofs** — run in CI against both **PostgreSQL 16** and **embedded SQLite WAL**:

```text
26 passed in ~4.0s (0 warnings, 0 ruff lint/format errors, clean Next.js 15 production build)
  ✓ test_500_concurrent_hold_settle_storm_zero_double_spend
  ✓ test_live_concurrent_reconciliation_no_phantom_discrepancies
  ✓ test_db_append_only_triggers_and_optimistic_version_guard
  ✓ test_expired_promo_grant_swept_and_blocks_free_compute_loop
  ✓ test_frozen_org_captures_inflight_active_hold_but_blocks_new_holds
  ✓ test_cross_org_hold_hijacking_rejected
  ✓ test_postpaid_holds_and_prepaid_spend_limit_cap
  ✓ test_stripe_refund_during_active_hold_preserves_invariants_and_offsets_ar
  ✓ test_durable_dlq_persists_across_restart_and_streaming_client
  ✓ test_api_key_auth_and_demo_endpoints_gate
```

Measured with `services/ledger/benchmarks/bench_ingestion.py` (500 full `place_hold + ingest_usage` lifecycles = **1,000 serialized ACID double-entry transactions** against a single contended org at concurrency 25):

| Metric | Embedded SQLite WAL (Apple Silicon) | PostgreSQL 16 (`fsync=on`, 2-vCPU GH CI) |
|---|---|---|
| Workload | 500 hold + settle lifecycles (1,000 ACID tx) | 500 hold + settle lifecycles (1,000 ACID tx) |
| Throughput (single hot org) | **136.6 lifecycles/s** (**273.2 tx/s**) | **46.5 lifecycles/s** (**93.0 tx/s**) |
| End-to-End Latency (p50 / p95 / p99) | **180.9 ms / 191.4 ms / 199.5 ms** | **513.6 ms / 655.4 ms / 893.3 ms** |
| Post-Run 5-Assertion Reconciliation | **`CLEAN` (`invariant_ok=True`, `diffs=0`)** | **`CLEAN` (`invariant_ok=True`, `diffs=0`)** |

*(Both numbers measure worst-case single-org hot-row contention where all 25 workers serialize on the exact same `org_bench` and `sys:usage_revenue` rows.)*

---

## Scaling Beyond Single-Node PostgreSQL (Production Roadmap)

TokenLedger is intentionally kept lean (single PostgreSQL 16 / SQLite WAL database, zero external brokers) so anyone can audit, test, and run the full double-entry system locally in one command. Moving from seed/reference scale (`~50–500 RPS`) to hyper-scale AI API infrastructure (`10,000–100,000+ RPS`) requires three well-defined evolutions tracked as open roadmap issues:

1. **Sharded Hot System Accounts ([#8](https://github.com/Bohdankm22/token-ledger/issues/8)) — Unlocks ~3,000–5,000 multi-org RPS on PostgreSQL:**
   - Currently, every settlement across unrelated organizations serializes on the single `sys:usage_revenue` row (and payments on `sys:stripe_clearing`).
   - Partitioning system accounts into `N` deterministic sub-accounts (`sys:usage_revenue:00..63`, `sys:stripe_clearing:00..15`) routed by `hash(idempotency_key) % N` and summed at reporting time removes cross-tenant lock contention without changing the double-entry contract.
2. **Time-Range Table Partitioning & Balance Checkpoints (follow-up from [#9](https://github.com/Bohdankm22/token-ledger/issues/9)) — Keeps billion-row tables fast:**
   - Partition append-heavy `ledger_lines` and `usage_events` by month (`PARTITION BY RANGE (created_at)`) using `pg_partman` so active B-tree indexes stay resident in `shared_buffers` and historical partitions can be archived cleanly.
   - Store periodic daily/monthly account balance checkpoints so point-in-time queries and reconciliation scan only the delta since the last closed checkpoint rather than full history.
3. **Split Hot-Plane Credit Admission + Micro-Batched Rollup Ledger ([#11](https://github.com/Bohdankm22/token-ledger/issues/11)) — Unlocks 100,000+ RPS & whale-org bursts:**
   - A single enterprise "whale" org launching 2,000 parallel agentic requests/sec will eventually serialize on its own `org:<id>:prepaid_credits` and `credit_grants FOR UPDATE` rows in PostgreSQL.
   - At hyperscale (OpenAI / Anthropic / Stripe Metering architecture), **hot-path admission** moves to a per-org Redis Cluster Lua script or API-gateway **quota leasing** (`< 1 ms` p99), inference workers emit immutable `UsageEvent`s to **Kafka / Redpanda** partitioned by `org_id`, and warm ledger workers post **micro-batched rollup journal entries** (e.g., 1 balanced `JournalEntry` + FIFO grant drawdown per `(org_id, model, pricing_version, 1m window)` with full `rollup_journal_entry_id` lineage)—or swap the core ledger store for **TigerBeetle** for 500K+ TPS native two-phase transfers.

---

## Quickstart

### Option 1: Full Production Stack (PostgreSQL 16 + FastAPI + Next.js Console)

```bash
docker compose up --build
```

- **Live Console:** `http://localhost:3000`
- **FastAPI Docs (Swagger):** `http://localhost:8000/docs`

### Option 2: Zero-Docker Local Development (Embedded SQLite WAL)

```bash
# 1. Start the FastAPI ledger service (auto-bootstraps SQLite WAL + default Claude pricing)
python3 -m venv .venv && source .venv/bin/activate
pip install -e "./services/ledger[dev]" -e "./sdk/python"
PYTHONPATH=services/ledger/src:sdk/python/src uvicorn token_ledger.api:app --reload --port 8000

# 2. In a second terminal, launch the Next.js TypeScript console
cd apps/console && npm install && npm run dev
```

### Deploying a Live Public Showcase

To host the interactive Console + live Ledger API publicly in minutes:
1. **Backend (`services/ledger`):** Deploy the existing `services/ledger/Dockerfile` on **Render**, **Railway**, or **Fly.io** (with managed PostgreSQL 16 or an ephemeral SQLite demo DB) setting:
   - `DATABASE_URL=postgresql+asyncpg://...`
   - `ENABLE_DEMO_ENDPOINTS=true` *(set `false` + configure `LEDGER_API_KEY` for real production deployments)*
   - `CORS_ORIGINS=https://<your-console-domain>.vercel.app`
2. **Console UI (`apps/console`):** Import the repository into **Vercel** with Root Directory set to `apps/console` and configure:
   - `NEXT_PUBLIC_LEDGER_API_URL=https://<your-api-domain>`

### Run Tests & Benchmark

```bash
# Full test & chaos suite (26 tests incl. 500-concurrency storm, triggers & Hypothesis)
PYTHONPATH=services/ledger/src:sdk/python/src pytest services/ledger/tests -v

# Latency & throughput benchmark
PYTHONPATH=services/ledger/src:sdk/python/src python services/ledger/benchmarks/bench_ingestion.py
```

---

## Python SDK Usage

```python
from token_ledger_sdk import MeteredAnthropicClient, RetryDeadLetterQueue, TokenLedgerClient

dlq = RetryDeadLetterQueue(storage_path="/var/lib/worker/ledger_dlq.jsonl")

async with TokenLedgerClient("http://localhost:8000", api_key="...") as ledger_client:
    metered = MeteredAnthropicClient(
        anthropic_client=anthropic_async_client,
        ledger=ledger_client,
        org_id="org_acme_demo",
        dlq=dlq,
    )

    # 1. Non-streaming Messages API with pre-flight hold, auto-release & durable DLQ settlement
    response, settlement = await metered.messages_create(
        model="claude-sonnet-4-5",
        max_tokens=4096,
        estimated_max_usd="0.50",
        messages=[{"role": "user", "content": "Summarize Q4 settlement diffs."}],
    )
    print(settlement["computed_cost_usd"])

    # 2. Streaming Messages API (reserves hold before stream starts, settles final token usage on exit)
    async with metered.messages_stream(
        model="claude-sonnet-4-5",
        max_tokens=4096,
        estimated_max_usd="0.50",
        messages=[{"role": "user", "content": "Stream an executive audit summary."}],
    ) as stream:
        async for text in stream.text_stream:
            print(text, end="", flush=True)
    print(stream.settlement["computed_cost_usd"])
```

---

## Monorepo Structure

```text
token-ledger/
├── services/ledger/          # FastAPI + SQLAlchemy 2.0 async double-entry ledger
│   ├── migrations/           # PostgreSQL 16 DDL (triggers, CHECK constraints, fillfactor)
│   ├── src/token_ledger/     # money, ledger, credits, holds, pricing, metering, stripe, recon
│   ├── tests/                # 26 unit, HTTP API, trigger, 500-concurrency storm & Hypothesis tests
│   └── benchmarks/           # End-to-end hold+settle throughput & latency benchmark
├── sdk/python/               # MeteredAnthropicClient (create + stream) + durable JSONL DLQ
├── apps/console/             # Next.js 15 + TypeScript + BigInt Live Console & QA Workbench
├── docs/
│   ├── adr/                  # Architecture Decision Records (0001–0004)
│   └── assets/               # Live Console UI screenshot
├── .github/workflows/ci.yml  # PostgreSQL 16 + SQLite CI, ruff lint/format & Next.js build
└── docker-compose.yml        # PostgreSQL 16 + Ledger API + Live Console
```

## Architecture Decision Records

- [ADR 0001: Integer Nanodollar Arithmetic & Append-Only Double-Entry Ledger](docs/adr/0001-integer-nanodollar-double-entry-ledger.md)
- [ADR 0002: Pre-Flight Credit Holds (Auth & Capture) for Streaming LLMs](docs/adr/0002-preflight-credit-holds-for-streaming-llms.md)
- [ADR 0003: At-Least-Once Idempotent Usage Ingestion & Effective-Dated Pricing](docs/adr/0003-idempotency-and-effective-dated-pricing.md)
- [ADR 0004: Hybrid Stripe Integration, Chargeback Auto-Freeze & 3-Way Reconciliation](docs/adr/0004-hybrid-stripe-and-three-way-reconciliation.md)
