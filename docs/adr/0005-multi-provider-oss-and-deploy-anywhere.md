# ADR 0005: Universal Multi-Provider AI, Self-Hosted OSS GPU Billing & Deploy-Anywhere Portability

- **Status:** Accepted
- **Date:** 2026-12

## Context

Modern AI platforms rarely bind to a single vendor or a single deployment topology:

1. **Diverse AI & Open-Source Billing Dimensions:**
   - **Frontier commercial APIs** (OpenAI `gpt-4.1` / `o4-mini`, Anthropic Claude, Google Gemini 2.5) bill per token across uncached input, cached prompt hits, visible completion tokens, and dedicated chain-of-thought `reasoning_tokens`.
   - **Serverless OSS inference clouds** (Together, Fireworks, Groq, OpenRouter, DeepSeek) expose OpenAI-compatible APIs with model-specific prompt cache and reasoning token fields.
   - **Self-hosted OSS GPU clusters** (vLLM, SGLang, HuggingFace TGI, Triton, RunPod, Modal, Kubernetes H100/A100 pools) incur cost primarily by **GPU wall-clock execution time** (`$/GPU-hour` or `$/GPU-second`) or hybrid GPU-time + token + cold-start fees.
   - **Local developer & edge OSS tiers** (Ollama, `llama.cpp`) require `$0.00` usage telemetry for FinOps observability without violating the ledger's strict `CHECK (amount_nanos > 0)` invariant.
2. **Cross-Provider Token Double-Charging Trap:**
   - OpenAI (`prompt_tokens` / `completion_tokens` and Responses API `input_tokens` / `output_tokens`), vLLM Automatic Prefix Caching, DeepSeek (`prompt_cache_hit_tokens`), and Google Gemini (`prompt_token_count`) report **inclusive** totals where `prompt_tokens` *includes* cached tokens and `completion_tokens` *includes* reasoning tokens.
   - Anthropic Messages API reports `input_tokens`, `cache_creation_input_tokens`, and `cache_read_input_tokens` as **disjoint** (additive) buckets.
   - Naively feeding raw provider fields into a single formula double-charges customers for cached prompt tokens and reasoning tokens.
3. **Build-Once, Deploy-Anywhere Portability:**
   - Managed PostgreSQL providers (Render, Railway, Neon, Supabase, Fly.io, Heroku, AWS RDS, Cloud SQL) inject `postgres://` or `postgresql://` URLs with libpq parameters (`?sslmode=require&channel_binding=require`) that crash raw `sqlalchemy.ext.asyncio` + `asyncpg` unless normalized.
   - Baking `NEXT_PUBLIC_LEDGER_API_URL` and `NEXT_PUBLIC_LEDGER_API_KEY` into client-side Next.js bundles at `docker build` time breaks immutable container promotion across staging/production/Kubernetes and exposes API keys to end-user browsers.

## Decisions

1. **Unified Nanodollar Billing Modes (`PER_TOKEN`, `PER_SECOND`, `HYBRID`):**
   - `1 USD = 1,000,000,000` nanodollars represents both sub-cent token rates (`$0.08/MTok = 80 nanos/token`) and GPU execution rates (`$3.60/GPU-hour = $0.001/GPU-sec = 1,000 nanos/ms`) as exact 64-bit integers with zero float drift.
   - `PricingVersion` and `compute_usage_cost()` price `input_tokens`, `output_tokens`, `reasoning_tokens`, `cache_creation_input_tokens`, `cache_read_input_tokens`, `compute_ms`, `request_base_nanos`, `tool_calls`, long-context multipliers, and Batch discounts in one deterministic integer pipeline.
   - Zero-cost OSS telemetry events (`computed_cost_nanos == 0` with `hold_id IS NULL`) verify organization status (`not is_frozen`) and persist `UsageEvent(journal_entry_id=None)` without posting zero-amount journal lines, keeping all 5 reconciliation assertions `CLEAN`.
2. **Disjoint SDK Usage Normalization (`token_ledger_sdk.extract_usage`):**
   - `extract_usage()` subtracts cached prompt tokens and reasoning tokens for inclusive providers (`OpenAI`, `vLLM`, `DeepSeek`, `Gemini`) while preserving disjoint buckets for `Anthropic` and converting native `Ollama` `total_duration` (nanoseconds) into `compute_ms`.
   - `MeteredOpenAIClient`, `MeteredGeminiClient`, `MeteredAnthropicClient`, and `TokenLedgerClient.meter_inference(...)` support auto-estimated holds (`POST /v1/holds` without manual USD strings) and durable JSONL DLQ retries.
3. **Cloud DSN Normalization & Server-Side Console Proxy:**
   - `normalize_database_url()` transparently rewrites `postgres://`, `postgresql://`, `postgresql+psycopg*://`, and `sqlite:///` to async drivers and translates `sslmode` into `asyncpg` `connect_args={"ssl": ...}` while stripping libpq-only parameters (`channel_binding`).
   - `apps/console` compiles with `output: "standalone"` and routes browser calls through `/api/ledger/[...path]`, resolving `LEDGER_API_URL` and `LEDGER_API_KEY` strictly on the server at container runtime.
