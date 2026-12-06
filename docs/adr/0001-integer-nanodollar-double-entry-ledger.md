# ADR 0001: Integer Nanodollar Arithmetic & Append-Only Double-Entry Ledger

- **Status:** Accepted
- **Date:** 2026-12-05

## Context

LLM inference billing operates at sub-cent granularity: a single cached input token on Claude Haiku 4.5 costs `$0.00000008` ($0.08 per million tokens). Naive billing implementations commonly make two mistakes:

1. **Floating-point or cent-rounded math:** IEEE-754 `float` accumulates binary rounding drift (`0.1 + 0.2 != 0.3`), while storing integer cents forces premature rounding on every request, creating silent revenue leakage or customer overcharges across millions of API calls.
2. **Mutable balance counters:** Executing `UPDATE orgs SET balance = balance - $cost` destroys auditability. When a customer disputes an invoice, a webhook is replayed, or finance runs an ASC-606 month-end close, there is no cryptographic or accounting proof of *why* the balance changed or what it was at `2026-11-30T23:59:59Z`.

## Decision

1. **Exact 64-bit integer nanodollars (`BIGINT`, `1 USD = 1_000_000_000 nanos`):**
   - Every token rate (`$3.00 / MTok = 3,000 nanos/token`, `$0.08 / MTok = 80 nanos/token`) is represented as an exact integer with zero precision loss.
   - A signed 64-bit integer holds up to `~$9.22 billion` (`9.22 × 10¹⁸` nanos) per single line item, well within real-world single-entry limits while running at native CPU integer speed in PostgreSQL and Python.
   - `usd_to_nanos()` explicitly rejects Python `float` inputs with `TypeError` to make accidental floating-point contamination a hard runtime failure.

2. **Immutable double-entry journal (`journal_entries` + `ledger_lines`):**
   - Every monetary state transition writes a `JournalEntry` and `>= 2` `LedgerLine` rows where `SUM(DEBIT) == SUM(CREDIT)`.
   - Materialized balances (`ledger_accounts.balance_nanos`) are updated inside the exact same ACID transaction and protected by optimistic `version` counters.
   - Historical balances are reconstructible at any timestamp `as_of` via `get_point_in_time_balance()` without ever mutating past rows.

3. **Deadlock-free lock ordering:**
   - Before mutating balances, all touched `ledger_accounts` rows are locked in deterministic ascending `account_id` order (`SELECT ... FOR UPDATE ORDER BY id` on PostgreSQL; sorted key locks on SQLite WAL), eliminating circular-wait deadlocks under concurrent multi-org / system-account traffic.

## Chart of Accounts

| Account ID | Type | Normal Side | Role |
|---|---|---|---|
| `sys:stripe_clearing` | `ASSET` | `DEBIT` | Cash receivable/settled through Stripe |
| `sys:promo_marketing_expense` | `EXPENSE` | `DEBIT` | Promotional / free-tier credit subsidy |
| `sys:usage_revenue` | `REVENUE` | `CREDIT` | Recognized LLM inference revenue |
| `sys:chargeback_loss` | `EXPENSE` | `DEBIT` | Lost dispute write-offs |
| `org:<id>:prepaid_credits` | `LIABILITY` | `CREDIT` | Customer deferred revenue (available credits) |
| `org:<id>:held_credits` | `LIABILITY` | `CREDIT` | Credits earmarked for in-flight LLM requests |
| `org:<id>:postpaid_ar` | `ASSET` | `DEBIT` | Enterprise invoiced receivables |
| `org:<id>:disputed_ar` | `ASSET` | `DEBIT` | Funds quarantined during active chargebacks |

## Consequences

- **Pros:** Zero rounding drift; provable global invariant (`SUM(debits) == SUM(credits)` and `materialized == replayed`); instant audit trail for SOC2 / finance close.
- **Cons:** Hot system accounts (`sys:usage_revenue`) serialize writes under extreme single-row contention. In a multi-billion-event deployment, hot system accounts can be partitioned into `N` sharded sub-accounts (`sys:usage_revenue:00..63`) summed at reporting time without changing the double-entry contract.
