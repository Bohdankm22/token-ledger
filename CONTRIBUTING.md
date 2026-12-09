# Contributing to TokenLedger

TokenLedger is financial infrastructure for AI & open-source model workloads. Every contribution—whether touching pricing math, double-entry accounts, SDK normalizers, or the Next.js Console—must preserve strict accounting and concurrency invariants.

---

## 1. Six Non-Negotiable Financial & Concurrency Invariants

1. **Zero Floating-Point Money Math:**
   - All monetary values and rates are stored and computed as exact 64-bit integer **nanodollars** (`1 USD = 1,000,000,000 nanos`).
   - Passing a Python `float` into `usd_to_nanos()`, `usd_per_mtok_to_nanos_per_token()`, or `usd_per_hour_to_nanos_per_ms()` raises `TypeError` by design.
   - In TypeScript (`apps/console` and SDKs), format nanodollar strings (`*_nanos_str`) via `BigInt`—never coerce large balances through IEEE-754 `Number` (`Number.MAX_SAFE_INTEGER` overflows above `~$9.007M`).

2. **Immutable, Balanced Double-Entry Journals (`Σ DEBIT == Σ CREDIT`):**
   - Never `UPDATE` or `DELETE` rows in `journal_entries` or `ledger_lines` (database triggers abort mutations on both PostgreSQL 16 and SQLite WAL).
   - Corrective events (refunds, chargebacks, hold releases, expired grant sweeps, credit memos) must post a **new** balanced `JournalEntry` with strictly positive line amounts (`amount_nanos > 0`).
   - Zero-cost local OSS telemetry events (`computed_cost_nanos == 0` with `hold_id IS NULL`) record an auditable `UsageEvent(journal_entry_id=None)` without posting zero-amount ledger lines.

3. **Deadlock-Free Sorted Lock Ordering:**
   - Always acquire PostgreSQL transaction advisory locks and `SELECT ... FOR UPDATE` row locks in deterministic ascending lexical order (`AccountLockManager` / `LedgerService.lock_accounts()`).

4. **Disjoint Cross-Provider Token Normalization:**
   - Inclusive token counts (`OpenAI` `prompt_tokens`/`completion_tokens`, `vLLM` prefix cache, `DeepSeek` `prompt_cache_hit_tokens`, `Gemini` `prompt_token_count`) **must** have cached and reasoning tokens subtracted into disjoint buckets (`extract_usage()` in `sdk/python/src/token_ledger_sdk/usage.py`) so customers are never double-charged.

5. **Snapshot-Consistent 5-Assertion Reconciliation (`CLEAN`):**
   - Every new financial flow must keep `POST /v1/reconciliation/run` (`REPEATABLE READ READ ONLY` snapshot) 100% `CLEAN` across all assertions:
     1. `SUM(DEBIT) == SUM(CREDIT)` and `materialized == replayed` balances
     2. `SUM(usage_events.computed_cost_nanos) == sys:usage_revenue`
     3. Net Stripe cash flows + direct prepaid grants `== sys:stripe_clearing`
     4. `SUM(ACTIVE holds.held_prepaid_nanos) == SUM(org:*:held_credits)`
     5. `SUM(org:*:prepaid_credits + org:*:held_credits) == SUM(credit_grants.remaining_nanos)`

6. **Build-Once, Deploy-Anywhere Portability:**
   - Do not bake environment-specific URLs or secrets into container images at `docker build` time. Keep secrets (`LEDGER_API_KEY`, `STRIPE_WEBHOOK_SECRET`, `DATABASE_URL`) runtime-configured.

---

## 2. Issue → Branch → Green-CI PR Workflow

All changes—including daily milestones from [docs/ROADMAP.md](docs/ROADMAP.md)—follow a strict PR-per-issue flow:

1. **Open a GitHub Issue** describing the problem, target modules, and acceptance criteria.
2. **Create a focused branch** from `main` (e.g., `feat/issue-30-scoped-tenant-api-keys`).
3. **Implement & test** across unit, API, and concurrency/reconciliation edge cases. If completing a roadmap milestone, check off its entry (`- [x] **Day N — ...**`) in `docs/ROADMAP.md`.
4. **Verify locally** (lint, format, pytest, benchmark, and Next.js build).
5. **Open a Pull Request** (`Closes #<issue>`), wait for both GitHub Actions CI jobs (`Python Ledger + SDK (SQLite WAL & PostgreSQL 16)` and `Next.js TypeScript Console Build`) to turn green, and **squash-merge** into `main`.

---

## 3. Local Verification Commands

```bash
# 1. Set up Python 3.12+ virtual environment
python3 -m venv .venv && source .venv/bin/activate
pip install -e "./services/ledger[dev]" -e "./sdk/python"

# 2. Lint & format check (must pass with 0 warnings/diffs)
ruff check --config services/ledger/pyproject.toml services/ledger/src services/ledger/tests services/ledger/benchmarks sdk/python/src
ruff format --config services/ledger/pyproject.toml --check services/ledger/src services/ledger/tests services/ledger/benchmarks sdk/python/src

# 3. Run full test & chaos suite against embedded SQLite WAL
PYTHONPATH=services/ledger/src:sdk/python/src pytest services/ledger/tests -v

# 4. (Optional) Run full test suite against PostgreSQL 16
TEST_DATABASE_URL=postgresql+asyncpg://tokenledger:tokenledger_dev_password@localhost:5432/tokenledger \
  PYTHONPATH=services/ledger/src:sdk/python/src pytest services/ledger/tests -v

# 5. Run 500-lifecycle hold+settle concurrency benchmark
PYTHONPATH=services/ledger/src:sdk/python/src python services/ledger/benchmarks/bench_ingestion.py

# 6. Verify Next.js 15 standalone TypeScript build
cd apps/console && npm ci && npm run build
```
