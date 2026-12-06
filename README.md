# TokenLedger

[![CI](https://github.com/Bohdankm22/token-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/Bohdankm22/token-ledger/actions/workflows/ci.yml)

**Production-grade double-entry billing ledger, pre-flight credit holds, idempotent LLM usage metering, and 3-way Stripe reconciliation engine for AI & agentic workloads.**

---

## Why TokenLedger Exists

Traditional SaaS billing engines break down when applied to high-throughput LLM and agentic AI APIs:

1. **Sub-cent precision loss:** A single cached input token on Claude Haiku costs `$0.00000008` (`$0.08 / 1M tokens`). Floating-point arithmetic accumulates rounding drift; integer cents force premature rounding across millions of requests.
2. **Streaming & agentic TOCTOU double-spend:** An agentic Claude call can stream for 60+ seconds before final token usage is known. Checking `balance > 0` before inference and deducting *afterward* lets 500 parallel requests bypass a `$25` cap and burn `$250` of uncollectible GPU compute.
3. **Out-of-order & at-least-once telemetry:** Network retries, dead-letter replays, and Batch API jobs arrive duplicate or hours late — often *after* a model price change.
4. **Chargeback & stolen-card ("LLM jacking") exposure:** Stripe handles payment rails well, but does not enforce sub-second token spend caps or freeze in-flight holds the instant a dispute arrives.

**TokenLedger** solves all four by combining payment-network clearing mechanics (**Authorization & Capture holds**) with an **append-only BIGINT nanodollar double-entry ledger** (`1 USD = 1,000,000,000 nanos`).

---

## Architecture

```mermaid
flowchart LR
    SDK["MeteredAnthropicClient\n(Python SDK + Retry DLQ)"] -->|"1. POST /v1/holds (Pre-Auth)"| API["FastAPI Ledger API\n(Async Python 3.12+)"]
    SDK -->|"2. Stream / Invoke"| LLM["Claude / LLM API"]
    SDK -->|"3. POST /v1/usage/events\n(Idempotent Settle)"| API

    Stripe["Stripe Webhooks\n(HMAC-SHA256 Signed)"] -->|"invoice.paid / refund / dispute"| API
    UI["Live Billing & Chaos Console\n(Next.js 15 + TypeScript)"] -->|"REST API"| API

    API -->|"Deadlock-free ACID tx\n(pg_advisory_xact_lock + FOR UPDATE)"| DB[("PostgreSQL 16\n(or SQLite WAL locally)")]
    DB -->|"Daily / On-Demand"| Recon["3-Way Reconciliation Engine\n(Usage ↔ Ledger ↔ Stripe)"]
```

### Pre-Flight Hold Lifecycle

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: POST /v1/holds\n(DEBIT prepaid, CREDIT held)
    ACTIVE --> SETTLED: POST /v1/usage/events (with hold_id)\n(Recognize revenue, FIFO grant burn, release surplus)
    ACTIVE --> RELEASED: POST /v1/holds/{id}/release\n(Upstream 429/529 or timeout)
    ACTIVE --> EXPIRED: POST /v1/holds/sweep-expired\n(TTL elapsed — prevents stranded credits)
```

---

## Double-Entry Accounting Model

Every state transition writes an immutable `journal_entries` header and balanced `ledger_lines` rows where `SUM(DEBIT) == SUM(CREDIT)` in exact 64-bit integer **nanodollars** (`float` inputs are rejected with `TypeError`).

| Event | Debit Account | Credit Account | Notes |
|---|---|---|---|
| **Stripe Top-Up (`invoice.paid`)** | `sys:stripe_clearing` (Asset) | `org:<id>:prepaid_credits` (Liability) | Settles any `postpaid_ar` first; creates `PREPAID` credit grant |
| **Promotional Grant** | `sys:promo_marketing_expense` (Expense) | `org:<id>:prepaid_credits` (Liability) | Priority `1`, burns FIFO by earliest `expires_at` before `PREPAID` |
| **Pre-Flight Hold (`HOLD`)** | `org:<id>:prepaid_credits` | `org:<id>:held_credits` | Atomically blocks if `is_frozen` or insufficient balance (`402`) |
| **Hold Settlement (`SETTLE`)** | `org:<id>:held_credits` (+ `postpaid_ar` if overage) | `sys:usage_revenue` (+ surplus back to `prepaid_credits`) | Burns FIFO credit grants; maintains `prepaid + held == SUM(grants)` |
| **Hold Release / TTL Expiry** | `org:<id>:held_credits` | `org:<id>:prepaid_credits` | 100% of reserved funds returned immediately |
| **Stripe Refund** | `org:<id>:prepaid_credits` (or `sys:usage_revenue`) | `sys:stripe_clearing` | Deducts backing `PREPAID` grants cleanly |
| **Dispute Opened** | `org:<id>:disputed_ar` | `sys:stripe_clearing` | Atomically sets `organizations.is_frozen = true` to halt token burn |
| **Dispute Lost (Chargeback)** | `sys:chargeback_loss` (Expense) | `org:<id>:disputed_ar` | Preserves full audit trail from top-up to write-off |

---

## Key Capabilities

- **Exact Nanodollar Math & Modern LLM Pricing:** Native integer pricing for standard input/output tokens, prompt cache writes (`1.25×`), cache reads (`0.10×`), long-context (>200K input tokens) tier multipliers, server-side tool calls, and `50%` Batch API discounts.
- **Effective-Dated Pricing Catalog:** Late-arriving Batch API and DLQ events resolve pricing using `[effective_from, effective_to)` at `event_timestamp`, never ingestion time.
- **Idempotency with Payload Fingerprinting:** Replaying `(idempotency_key, identical payload)` returns the original event cleanly; reusing a key with mutated tokens returns `409 Conflict`.
- **Deadlock-Free Concurrency:** Acquires locks in deterministic sorted key order (`pg_advisory_xact_lock(hashtextextended(k, 0))` + `SELECT ... FOR UPDATE ORDER BY id` on PostgreSQL 16; sorted async locks + WAL on local SQLite).
- **3-Way Financial Reconciliation:** Independently verifies (1) `SUM(debits) == SUM(credits)` & zero materialized balance drift, (2) `SUM(usage_events) == sys:usage_revenue`, (3) Stripe net settled vs clearing/disputed/chargeback accounts, (4) active holds vs `held_credits`, and (5) `prepaid + held == SUM(credit_grants.remaining_nanos)`.
- **Python SDK (`token-ledger-sdk`):** `MeteredAnthropicClient` wraps `place_hold -> invoke -> ingest_usage` with automatic release on upstream LLM errors and a `RetryDeadLetterQueue` for durable metering replay.
- **Next.js 15 + TypeScript Live Console:** Real-time ledger KPIs, organization & FIFO grant inspector, double-entry journal feed, and one-click Chaos Simulator (60× concurrent hold storm, 15× duplicate Stripe webhooks, chargeback auto-freeze lifecycle).

---

## Verified Test, Chaos & Benchmark Results

All 15 automated tests — including a **500-concurrent hold+settle chaos storm** against a tight `$25.00` budget and **Hypothesis property-based proofs** across randomized financial histories — run in CI against both **PostgreSQL 16** and **embedded SQLite WAL**:

```text
15 passed in 2.60s (0 warnings, 0 ruff lint/format errors)
  ✓ test_500_concurrent_hold_settle_storm_zero_double_spend
  ✓ test_property_pricing_monotonic_exact_integers (150 Hypothesis examples)
  ✓ test_property_ledger_conservation_across_random_histories
  ✓ test_stripe_signature_validation_and_duplicate_webhook_storm (15x concurrent duplicates)
  ✓ test_refund_dispute_freeze_and_three_way_reconciliation
  ✓ test_http_api_full_lifecycle_and_demo_chaos_scenarios
```

Measured with `services/ledger/benchmarks/bench_ingestion.py` (500 full `place_hold + ingest_usage` lifecycles = **1,000 serialized ACID double-entry transactions** against a single contended org at concurrency 25):

| Metric | Embedded SQLite WAL (Apple Silicon) | PostgreSQL 16 (`fsync=on`, 2-vCPU GH CI) |
|---|---|---|
| Workload | 500 hold + settle lifecycles (1,000 ACID tx) | 500 hold + settle lifecycles (1,000 ACID tx) |
| Throughput (single hot org) | **136.6 lifecycles/s** (**273.2 tx/s**) | **46.5 lifecycles/s** (**93.0 tx/s**) |
| End-to-End Latency (p50 / p95 / p99) | **180.9 ms / 191.4 ms / 199.5 ms** | **513.6 ms / 655.4 ms / 893.3 ms** |
| Post-Run 3-Way Reconciliation | **`CLEAN` (`invariant_ok=True`, `diffs=0`)** | **`CLEAN` (`invariant_ok=True`, `diffs=0`)** |

*(Both numbers measure worst-case single-org hot-row contention where all 25 workers serialize on the exact same `org_bench` and `sys:usage_revenue` rows; see [ADR 0001](docs/adr/0001-integer-nanodollar-double-entry-ledger.md) for horizontal sharding of hot system accounts across multi-org workloads.)*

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

### Run Tests & Benchmark

```bash
# Full test & chaos suite (15 tests incl. 500-concurrency storm & Hypothesis)
PYTHONPATH=services/ledger/src:sdk/python/src pytest services/ledger/tests -v

# Latency & throughput benchmark
PYTHONPATH=services/ledger/src:sdk/python/src python services/ledger/benchmarks/bench_ingestion.py
```

---

## Python SDK Usage

```python
from token_ledger_sdk import MeteredAnthropicClient, TokenLedgerClient

async with TokenLedgerClient("http://localhost:8000") as ledger_client:
    metered = MeteredAnthropicClient(
        anthropic_client=anthropic_async_client,
        ledger=ledger_client,
    )
    # 1. Places pre-flight credit hold (rejects with 402 if balance insufficient or org frozen)
    # 2. Invokes Claude API (releases hold automatically if upstream throws 429/529)
    # 3. Atomically settles exact token cost & captures failed metering calls into Retry DLQ
    result = await metered.create_message(
        org_id="org_acme_demo",
        model="claude-sonnet-4-5",
        max_tokens=4096,
        estimated_max_usd="0.50",
        messages=[{"role": "user", "content": "Summarize Q4 settlement diffs."}],
    )
    print(result.settlement["computed_cost_usd"])
```

---

## Monorepo Structure

```text
token-ledger/
├── services/ledger/          # FastAPI + SQLAlchemy 2.0 async double-entry ledger
│   ├── migrations/           # PostgreSQL 16 DDL (CHECK constraints, composite indexes)
│   ├── src/token_ledger/     # money, ledger, credits, holds, pricing, metering, stripe, recon
│   ├── tests/                # Unit, HTTP API, 500-concurrency storm & Hypothesis tests
│   └── benchmarks/           # End-to-end hold+settle throughput & latency benchmark
├── sdk/python/               # MeteredAnthropicClient + RetryDeadLetterQueue SDK
├── apps/console/             # Next.js 15 + TypeScript + Tailwind Live Console
├── docs/adr/                 # Architecture Decision Records (0001–0004)
├── .github/workflows/ci.yml  # PostgreSQL 16 + SQLite CI, ruff lint/format & Next.js build
└── docker-compose.yml        # PostgreSQL 16 + Ledger API + Live Console
```

## Architecture Decision Records

- [ADR 0001: Integer Nanodollar Arithmetic & Append-Only Double-Entry Ledger](docs/adr/0001-integer-nanodollar-double-entry-ledger.md)
- [ADR 0002: Pre-Flight Credit Holds (Auth & Capture) for Streaming LLMs](docs/adr/0002-preflight-credit-holds-for-streaming-llms.md)
- [ADR 0003: At-Least-Once Idempotent Usage Ingestion & Effective-Dated Pricing](docs/adr/0003-idempotency-and-effective-dated-pricing.md)
- [ADR 0004: Hybrid Stripe Integration, Chargeback Auto-Freeze & 3-Way Reconciliation](docs/adr/0004-hybrid-stripe-and-three-way-reconciliation.md)
