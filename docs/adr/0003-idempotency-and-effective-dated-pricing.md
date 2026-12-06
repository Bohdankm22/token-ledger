# ADR 0003: At-Least-Once Idempotent Usage Ingestion & Effective-Dated Pricing

- **Status:** Accepted
- **Date:** 2026-12-05

## Context

In production AI API infrastructure, usage telemetry travels from inference workers through queues, retries, and dead-letter replays. Two realities are unavoidable:

1. **Duplicate deliveries:** Network timeouts after commit cause clients or Kafka consumers to retry the same usage event multiple times.
2. **Late-arriving / out-of-order events:** A Batch API job or a DLQ replay may arrive hours after the request executed — potentially *after* a model price cut or rate update took effect.

Pricing late-arriving events at *ingestion time* rather than *event time* violates customer contracts and breaks invoice reproducibility.

## Decision

1. **Idempotency Keys with Canonical Payload Fingerprinting:**
   - Every usage event carries a caller-supplied `idempotency_key` (unique index in `usage_events`).
   - `compute_payload_hash()` computes a deterministic SHA-256 hash over the canonical JSON of the caller's request fields (excluding server-generated default timestamps so retries omitting `event_timestamp` remain idempotent).
   - **Same key + same hash:** Returns the original `UsageEvent` with `idempotent_replay=true` and writes zero additional ledger entries.
   - **Same key + different hash:** Rejects with HTTP `409 Conflict` (`idempotency_conflict`) to surface client bugs or tampering immediately rather than silently swallowing divergent data.

2. **Effective-Dated Pricing Catalog (`pricing_versions`):**
   - Model pricing rows are immutable and scoped to half-open intervals `[effective_from, effective_to)`.
   - Publishing a new rate closes the active row (`effective_to = new_effective_from`) and inserts a new version rather than overwriting historical rates.
   - Usage ingestion resolves the rate where `effective_from <= event_timestamp < COALESCE(effective_to, ∞)` and persists `pricing_version_id` directly on `usage_events` for full audit lineage.

3. **First-Class Modern LLM Pricing Dimensions:**
   - Pure integer nanodollar calculation supports:
     - Standard input & output tokens
     - Prompt cache writes (`1.25×` base input) and cache reads (`0.10×` base input)
     - Long-context tier multipliers (`> 200,000` input tokens → `2.0×` input, `1.5×` output)
     - Server-side tool calls (e.g., web search / code execution per-call fees)
     - Batch API discounts (`50%` via integer basis points `batch_discount_bps = 5000`)

4. **SDK Retry + Dead-Letter Queue (DLQ):**
   - `MeteredAnthropicClient` wraps `place_hold -> invoke -> ingest_usage` with exponential backoff retries; if the ledger API is temporarily unreachable after inference succeeded, the usage event is captured in `RetryDeadLetterQueue` and replayed idempotently later with its original `event_timestamp` and `idempotency_key`.

## Consequences

- **Pros:** Safe against arbitrary retry storms and out-of-order batch/DLQ backfills; every line item on an invoice traces back to an immutable `(usage_event_id, pricing_version_id, journal_entry_id)` triple.
- **Cons:** Clients must generate deterministic `idempotency_key` values per logical inference request (handled automatically by `MeteredAnthropicClient`).
