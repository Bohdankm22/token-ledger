# ADR 0002: Pre-Flight Credit Holds (Auth & Capture) for Streaming LLM & Agentic Workloads

- **Status:** Accepted
- **Date:** 2026-12-05

## Context

In LLM inference, you do not know the final cost of a request until the last token finishes streaming (or until an agentic tool loop terminates). A single Claude Opus request with `max_tokens=32,000` and tool calls may run for 60–120 seconds.

If a billing system only checks `balance > 0` before inference and deducts cost *after* completion:
- A customer (or runaway agent loop, or bad actor with a stolen API key) with `$25.00` remaining can launch **500 parallel requests** at `t = 0`.
- All 500 pre-checks observe `$25.00 > $0` and pass.
- 60 seconds later, all 500 settle for `$0.50` each (`$250.00` total) — resulting in `$225.00` of uncollectible bad debt (**classic TOCTOU double-spend**).

## Decision

Adopt the two-phase **Authorization & Capture (Hold → Settle / Release)** pattern proven in card payment networks (Visa/Mastercard pre-auth holds):

```text
           place_hold()                     ingest_usage(hold_id=...)
  [NONE] ───────────────► [ACTIVE] ────────────────────────────────────► [SETTLED]
                             │
                             ├── release_hold() (LLM 5xx / timeout) ───► [RELEASED]
                             └── sweep_expired_holds() (TTL elapsed) ──► [EXPIRED]
```

1. **Pre-Flight Hold (`POST /v1/holds`):**
   - Before invoking Claude, the gateway or SDK reserves `estimated_max_nanos` (computed from prompt length + `max_tokens`).
   - Atomically checks that the organization is not `is_frozen` and that `prepaid_credits + remaining_postpaid_limit >= estimated_max_nanos`.
   - Posts a balanced journal entry moving reserved funds from `org:<id>:prepaid_credits` (DEBIT) to `org:<id>:held_credits` (CREDIT).
   - If the org has insufficient budget, the hold is immediately rejected with `402 Payment Required` (`insufficient_credits`) before GPU compute is burned.

2. **Atomic Settlement (`POST /v1/usage/events` with `hold_id`):**
   - When inference completes, actual token cost is calculated from the effective-dated pricing catalog.
   - Inside a single ACID transaction, `settle_hold_in_tx()` clears `org:<id>:held_credits`, recognizes `sys:usage_revenue`, refunds any unused hold difference back to `org:<id>:prepaid_credits`, or draws additional prepaid/postpaid funding if actual cost exceeded the estimate.
   - **FIFO Credit Grant Drawdown:** Prepaid consumption burns grants strictly in `(priority ASC, expires_at ASC NULLS LAST, created_at ASC)` order — burning expiring `PROMOTIONAL` credits before non-expiring `PREPAID` credits, while maintaining the exact conservation identity:
     `prepaid_credits + held_credits == SUM(credit_grants.remaining_nanos)`.

3. **Failure Release & TTL Sweeper:**
   - If the upstream LLM call fails (`429`, `529`, network timeout), the SDK calls `POST /v1/holds/{id}/release` to return 100% of held credits immediately.
   - If the client crashes mid-stream and never reports back, a background sweeper (`POST /v1/holds/sweep-expired`) expires holds past `expires_at` and restores held credits cleanly.

## Consequences

- **Pros:** Eliminates concurrent double-spend completely (proven by the 500-concurrent chaos test); bounds maximum unpaid exposure to `0` on zero-postpaid accounts; mirrors established fintech clearing semantics.
- **Cons:** Adds one fast pre-flight DB round-trip before streaming starts and requires sensible `estimated_max_usd` sizing so concurrent legitimate requests aren't overly pessimistic.
