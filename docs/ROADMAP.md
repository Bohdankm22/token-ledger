# TokenLedger — 30-Day Engineering Roadmap (`v0.2` → `v1.0`)

This document is the living, milestone-by-milestone engineering plan taking **TokenLedger** from a universal multi-provider & OSS double-entry billing engine (`v0.2`) to a category-defining, hyper-scale AI FinOps, billing gateway, and ASC-606 accounting platform (`v1.0`).

## Daily Delivery Protocol

Every milestone below is scoped as **one atomic, production-grade daily Pull Request**:

1. **File GitHub Issue:** Open a dedicated issue referencing the day and phase (e.g., `[Roadmap][Day N] ...`).
2. **Feature Branch:** Implement on a clean branch off `main` with full unit/integration/chaos coverage across **SQLite WAL** and **PostgreSQL 16** (plus **Next.js 15 TypeScript** builds where applicable).
3. **Update Checklist:** Flip `- [ ] **Day N — ...**` to `- [x] **Day N — ...**` (recording the issue/PR reference) inside the same branch.
4. **Green CI & Squash Merge:** Open a PR (`Closes #<issue>`), verify all GitHub Actions checks pass, and squash-merge into `main`.

---

## Architectural Evolution Overview

```mermaid
flowchart LR
    P1["Phase 1 (Days 1–5)\nMulti-Tenant RBAC,\nHierarchies & Alerts"] --> P2["Phase 2 (Days 6–10)\nTS SDK, AI Proxy Gateway,\nMultimodal & Margins"]
    P2 --> P3["Phase 3 (Days 11–15)\nScale: Sharding (#8),\nCheckpoints & Rollups (#11)"]
    P3 --> P4["Phase 4 (Days 16–20)\nInvoicing, Auto-Topup,\nHash Chain & ASC-606"]
    P4 --> P5["Phase 5 (Days 21–25)\nOTel/Metrics, CLI, Worker,\nLangChain & MCP Server"]
    P5 --> P6["Phase 6 (Days 26–30)\nConsole v2 Analytics,\nPlaywright, Helm & v1.0"]
```

| Layer | `v0.2` Baseline | `v1.0` Target State |
|---|---|---|
| **Auth & Multi-Tenancy** | Global `LEDGER_API_KEY`; flat `Organization` lifetime cap | Scoped per-org `tl_live_...` keys, `Org → Project → End-User / Agent-Run` attribution & rolling `DAILY`/`MONTHLY` budgets |
| **AI Ingestion & Gateways** | Python SDK (`OpenAI/vLLM`, `Gemini`, `Claude`, `Ollama`, custom GPU) | TypeScript/Vercel AI SDK, drop-in `/gateway/v1/*` HTTP SSE billing proxy, multimodal units & COGS/margin tracking |
| **Throughput & Scale** | Single `sys:usage_revenue` & `sys:stripe_clearing` rows | Sharded system accounts ([#8](https://github.com/Bohdankm22/token-ledger/issues/8)), balance checkpoints, partitioning, sub-ms quota leasing & rollup journals ([#11](https://github.com/Bohdankm22/token-ledger/issues/11)) |
| **Finance & Audit** | Signed Stripe webhooks + 5-assertion snapshot reconciliation | Monthly postpaid invoicing, prepaid auto-topup, tax/VAT & credit memos, SHA-256 hash-chained journals & ASC-606 exports |
| **SRE & Agent Ecosystem** | `/health` & `/ready` probes; external TTL cron | Prometheus `/metrics` + OpenTelemetry, `token-ledger` CLI, advisory-locked background daemon, LangChain/LiteLLM hooks & MCP server |
| **Console & Packaging** | Real-time single-page inspector, FinOps table & QA workbench | Time-series burn/margin charts, "what-if" pricing simulator, tenant governance UI, Playwright E2E CI & Kubernetes Helm chart |

---

## Phase 1: Multi-Tenant Auth, Hierarchical Budgets & Real-Time Alerts (Days 1–5)

- [x] **Day 1 — Living `docs/ROADMAP.md`, `CONTRIBUTING.md` & GitHub Issue/PR Templates** ([#29](https://github.com/Bohdankm22/token-ledger/issues/29))
  - **Scope:** `docs/ROADMAP.md`, `CONTRIBUTING.md`, `.github/ISSUE_TEMPLATE/`, `.github/PULL_REQUEST_TEMPLATE.md`, `services/ledger/tests/test_roadmap_integrity.py`.
  - **Deliverables:** Publish the 30-day execution spec, non-negotiable financial invariants guide, GitHub templates, and an automated CI integrity test ensuring the roadmap checklist remains well-formed.

- [x] **Day 2 — Scoped Per-Tenant API Keys & RBAC (`api_keys`)** ([#31](https://github.com/Bohdankm22/token-ledger/issues/31))
  - **Scope:** `models.py`, `migrations/001_initial_schema.sql`, `auth_service.py`, `api.py`, `sdk/python`.
  - **Deliverables:** Issue `tl_live_<prefix>_<secret>` API keys storing only SHA-256 digests + key prefixes; enforce fine-grained scopes (`admin:*`, `holds:write`, `usage:write`, `org:read`), key rotation/revocation, `last_used_at` tracking, and strict tenant isolation so an org-scoped key cannot access or charge another `org_id` (while preserving root `LEDGER_API_KEY` admin compatibility).

- [x] **Day 3 — Hierarchical Cost Attribution (`Project` / `End-User` / `Agent-Run` Circuit Breakers)** ([#33](https://github.com/Bohdankm22/token-ledger/issues/33))
  - **Scope:** `models.py`, `holds_service.py`, `metering_service.py`, `schemas.py`, `api.py`.
  - **Deliverables:** Add `projects` belonging to organizations plus optional `project_id`, `end_user_id`, `agent_run_id`, and structured JSON `metadata` tags on `CreditHold` and `UsageEvent`. Enforce optional per-project and per-agent-run spend caps so a single runaway agent loop cannot drain an organization's entire wallet, and expose grouped FinOps summaries by project/end-user/agent-run.

- [x] **Day 4 — Rolling & Periodic Budget Policies (`DAILY` / `WEEKLY` / `MONTHLY`)** ([#35](https://github.com/Bohdankm22/token-ledger/issues/35))
  - **Scope:** `models.py`, `budget_service.py`, `holds_service.py`, `credits_service.py`, `api.py`.
  - **Deliverables:** Generalize budget enforcement beyond lifetime `cumulative_spend_nanos` with configurable calendar/rolling UTC period budgets (`DAILY`, `WEEKLY`, `MONTHLY`) and token/request velocity caps per organization or project that auto-reset cleanly across period boundaries under concurrency.

- [x] **Day 5 — Signed Outbound Alert & FinOps Webhooks** ([#37](https://github.com/Bohdankm22/token-ledger/issues/37))
  - **Scope:** `models.py`, `webhook_dispatcher.py`, `holds_service.py`, `metering_service.py`, `reconciliation_service.py`, `api.py`.
  - **Deliverables:** Register per-org/system webhook endpoints and emit HMAC-SHA256 signed events (`budget.soft_alert_reached`, `budget.cap_exceeded`, `credits.low_balance`, `org.frozen`, `reconciliation.discrepancy_found`) with idempotent event IDs, exponential backoff retry tracking, and delivery history inspection.

---

## Phase 2: Universal AI Gateway Proxy, TypeScript SDK, Multimodal & Margin FinOps (Days 6–10)

- [x] **Day 6 — Official TypeScript / Node.js SDK (`sdk/typescript` — `@token-ledger/sdk`)** ([#39](https://github.com/Bohdankm22/token-ledger/issues/39))
  - **Scope:** `sdk/typescript/`, `.github/workflows/ci.yml`.
  - **Deliverables:** Zero-dependency `BigInt`-safe TypeScript SDK supporting pre-flight holds, cross-provider token normalization (OpenAI/vLLM, Anthropic, Gemini, Ollama), **Vercel AI SDK middleware** wrapper, exponential retry + dead-letter queue, and a dedicated Vitest CI job.

- [x] **Day 7 — Drop-In OpenAI-Compatible Billing Proxy (`/gateway/v1/chat/completions`, `/responses`, `/embeddings`)** ([#41](https://github.com/Bohdankm22/token-ledger/issues/41))
  - **Scope:** `gateway_service.py`, `api.py`, `config.py`, `tests/test_gateway_proxy.py`.
  - **Deliverables:** Language-agnostic HTTP/SSE reverse proxy allowing any app (Go, Rust, curl, Cursor, LangChain) to point `OPENAI_BASE_URL` at TokenLedger. Automatically authenticates the tenant key, places an auto-estimated pre-flight hold, streams SSE tokens without full-response buffering, releases holds on upstream `429`/`5xx`, and settles exact token + wall-clock `compute_ms` cost on stream completion.

- [x] **Day 8 — Multimodal AI Metering (Images, Audio/Voice Milliseconds, Video & Embeddings)** ([#43](https://github.com/Bohdankm22/token-ledger/issues/43))
  - **Scope:** `money.py`, `models.py`, `pricing_service.py`, `metering_service.py`, `sdk/python`.
  - **Deliverables:** Extend nanodollar pricing and usage ingestion to first-class multimodal units (`image_count` / `image_megapixels`, `audio_input_ms`, `audio_output_ms`, `video_ms`, `embedding_tokens`) with built-in catalog entries for Whisper/Realtime voice, Flux / GPT-Image generation, and `text-embedding-3-large` / `bge-m3`.

- [x] **Day 9 — Enterprise Custom Rate Cards & Volume Discount Tiers** ([#45](https://github.com/Bohdankm22/token-ledger/issues/45))
  - **Scope:** `models.py`, `pricing_service.py`, `metering_service.py`, `api.py`.
  - **Deliverables:** Support effective-dated per-organization `PricingOverride` contracts (negotiated enterprise token/GPU rates or custom discounts) and graduated volume tiers while maintaining deterministic historical pricing for late-arriving events.

- [x] **Day 10 — Upstream Provider COGS vs. Billed Revenue & Gross-Margin Double-Entry** ([#47](https://github.com/Bohdankm22/token-ledger/issues/47))
  - **Scope:** `models.py`, `ledger_service.py`, `pricing_service.py`, `metering_service.py`, `reconciliation_service.py`.
  - **Deliverables:** Track base upstream inference/GPU cost (`sys:inference_cogs` / `sys:provider_payable`) separately from customer price (`sys:usage_revenue`, supporting configurable markup basis points or BYOK platform fees), booking balanced COGS journal lines and exposing gross-margin analytics per tenant, provider, and deployment.

---

## Phase 3: High-Throughput PostgreSQL Scaling & Hot/Warm Split (Days 11–15)

- [x] **Day 11 — Sharded Hot System Accounts (Closes [#8](https://github.com/Bohdankm22/token-ledger/issues/8))** ([#49](https://github.com/Bohdankm22/token-ledger/issues/49))
  - **Scope:** `ledger_service.py`, `holds_service.py`, `metering_service.py`, `credits_service.py`, `stripe_service.py`, `reconciliation_service.py`, `benchmarks/bench_ingestion.py`.
  - **Deliverables:** Partition `sys:usage_revenue:00..63` and `sys:stripe_clearing:00..15` routed deterministically by `hash(idempotency_key) % N`; aggregate sharded system accounts transparently in `GET /v1/ledger/overview` and 5-assertion reconciliation; add a 50-org concurrent benchmark mode proving multi-tenant throughput scaling on PostgreSQL 16.

- [x] **Day 12 — Account Balance Checkpoints & `O(delta)` Point-in-Time Replay** ([#51](https://github.com/Bohdankm22/token-ledger/issues/51))
  - **Scope:** `models.py`, `ledger_service.py`, `reconciliation_service.py`, `api.py`.
  - **Deliverables:** Persist immutable closed-window `account_balance_checkpoints` so `get_point_in_time_balance()` and historical audits sum `checkpoint.balance_nanos + SUM(delta lines after checkpoint)` instead of scanning full table history from genesis.

- [x] **Day 13 — Versioned Schema Migration Engine & PostgreSQL Declarative Monthly Partitioning** ([#53](https://github.com/Bohdankm22/token-ledger/issues/53))
  - **Scope:** `services/ledger/migrations/`, `db.py`, `partition_manager.py`, `tests/test_migrations_and_partitions.py`.
  - **Deliverables:** Add versioned schema migration tracking (`schema_migrations` + forward migration runner) and PostgreSQL 16 monthly range-partition helpers (`PARTITION BY RANGE`) for append-heavy `ledger_lines` and `usage_events`.

- [x] **Day 14 — Pluggable `HoldAdmissionBackend` & Sub-Millisecond Quota Tranche Leasing (Part 1 of [#11](https://github.com/Bohdankm22/token-ledger/issues/11))** ([#55](https://github.com/Bohdankm22/token-ledger/issues/55))
  - **Scope:** `admission_backend.py`, `holds_service.py`, `stripe_service.py`, `tests/test_quota_leasing.py`.
  - **Deliverables:** Introduce `HoldAdmissionBackend` with a bounded **Quota Tranche Leasing** implementation (plus optional Redis Lua adapter) allowing workers to lease micro-tranches (e.g., `$1.00`) from an org's prepaid wallet and authorize sub-cent holds locally in `< 1 ms` p99, with immediate lease revocation when `org.is_frozen` flips on dispute.

- [x] **Day 15 — Micro-Batched Rollup Settlement Worker & ADR 0006 (Closes [#11](https://github.com/Bohdankm22/token-ledger/issues/11))** ([#57](https://github.com/Bohdankm22/token-ledger/issues/57))
  - **Scope:** `rollup_service.py`, `metering_service.py`, `reconciliation_service.py`, `docs/adr/0006-hot-quota-leasing-and-rollup-journals.md`, `benchmarks/bench_ingestion.py`.
  - **Deliverables:** Implement `UsageSink` buffering and micro-batched rollup settlement posting 1 balanced `JournalEntry` + FIFO grant drawdown per `(org_id, model, pricing_version_id, window)` while linking every raw `UsageEvent.journal_entry_id` and preserving all 5 reconciliation invariants at 100×+ lower Postgres write amplification.

---

## Phase 4: Enterprise Invoicing, Auto-Topup, Tamper-Evident Audit Chain & ASC-606 (Days 16–20)

- [x] **Day 16 — Postpaid Billing Period Close & Line-Item Invoice Generator** ([#59](https://github.com/Bohdankm22/token-ledger/issues/59))
  - **Scope:** `models.py`, `invoice_service.py`, `api.py`, `tests/test_invoicing.py`.
  - **Deliverables:** Close an organization's postpaid billing period into immutable `billing_invoices` and `invoice_line_items` grouped by `(provider, model, deployment, pricing_version_id)`, reconciling directly against `org:<id>:postpaid_ar` and generating Stripe-ready invoice payloads.

- [x] **Day 17 — Automated Prepaid Low-Balance Auto-Topup Engine** ([#61](https://github.com/Bohdankm22/token-ledger/issues/61))
  - **Scope:** `models.py`, `auto_topup_service.py`, `holds_service.py`, `metering_service.py`, `stripe_service.py`.
  - **Deliverables:** Configurable per-org `auto_topup_threshold_nanos`, `auto_topup_amount_nanos`, and `monthly_topup_cap_nanos` with idempotent in-flight cooldown locks and pluggable Stripe PaymentIntent charging / webhook settlement.

- [x] **Day 18 — Tax / VAT Liability Accounting & Auditable Credit-Memo Adjustments** ([#63](https://github.com/Bohdankm22/token-ledger/issues/63))
  - **Scope:** `ledger_service.py`, `credits_service.py`, `invoice_service.py`, `stripe_service.py`, `api.py`.
  - **Deliverables:** Add `sys:tax_payable` liability accounting for taxed top-ups/invoices, proportional tax reversal on refunds, and operator-authenticated credit-memo / write-off journal entries requiring structured reason codes.

- [ ] **Day 19 — Cryptographic SHA-256 Hash-Chained Journal (`prev_entry_hash → entry_hash`)**
  - **Scope:** `models.py`, `ledger_service.py`, `reconciliation_service.py`, `api.py`, `tests/test_hash_chain.py`.
  - **Deliverables:** Compute deterministic SHA-256 `entry_hash` chaining each `JournalEntry` (and its sorted `LedgerLine`s) to `prev_entry_hash`, plus `GET /v1/ledger/verify-chain` proving cryptographic tamper-evidence for SOC2 and external financial audits.

- [ ] **Day 20 — ASC-606 Deferred Revenue Waterfall & General Ledger Exports (CSV / JSONL)**
  - **Scope:** `reporting_service.py`, `api.py`, `tests/test_asc606_exports.py`.
  - **Deliverables:** Streaming finance export endpoints for general-ledger trial balance, ASC-606 deferred-revenue rollforward (`opening_liability + prepaid_additions - recognized_usage - refunds - expired_breakage == closing_liability`), and ERP-compatible CSV/JSONL journal feeds.

---

## Phase 5: SRE Observability, CLI, Autonomous Worker & Agent Ecosystem (Days 21–25)

- [ ] **Day 21 — Prometheus `/metrics` & OpenTelemetry Distributed Tracing**
  - **Scope:** `observability.py`, `api.py`, `sdk/python`, `tests/test_metrics_and_tracing.py`.
  - **Deliverables:** Expose Prometheus text-format `/metrics` (active holds, hold/settle latency histograms, nanodollar burn counters by `{provider,model,deployment}`, reconciliation diff gauges) and W3C `traceparent` span correlation across SDK, FastAPI, and database transactions.

- [ ] **Day 22 — Official `token-ledger` Operations & FinOps CLI**
  - **Scope:** `services/ledger/src/token_ledger/cli.py`, `services/ledger/pyproject.toml`, `tests/test_cli.py`.
  - **Deliverables:** Ship a `token-ledger` console script (`org`, `pricing`, `holds`, `recon --strict`, `ledger verify-chain`, `dlq replay`, `export`) for SRE automation, CI gates, and terminal administration.

- [ ] **Day 23 — Leader-Elected Background Maintenance Worker (Advisory-Locked Sweeps & Recon)**
  - **Scope:** `worker.py`, `config.py`, `api.py`, `tests/test_background_worker.py`.
  - **Deliverables:** Optional in-process or standalone async worker using PostgreSQL session advisory leader election (`pg_try_advisory_lock`) to run expired-hold sweeps, expired-grant sweeps, rollup flushes, and scheduled 5-assertion reconciliation safely across multi-replica deployments.

- [ ] **Day 24 — LangChain, LlamaIndex & LiteLLM Native Callback / Logger Integrations**
  - **Scope:** `sdk/python/src/token_ledger_sdk/integrations/`, `tests/test_framework_integrations.py`.
  - **Deliverables:** Zero-boilerplate `TokenLedgerLangChainHandler` and `TokenLedgerLiteLLMLogger` (duck-typed without bloating core SDK dependencies) that automatically correlate multi-step agent tool/LLM calls under `agent_run_id` holds and settle exact usage.

- [ ] **Day 25 — Model Context Protocol Server (`mcp-server-token-ledger`)**
  - **Scope:** `sdk/python/src/token_ledger_sdk/mcp_server.py`, `tests/test_mcp_server.py`.
  - **Deliverables:** JSON-RPC / stdio MCP server exposing `check_budget_headroom`, `estimate_inference_cost`, `list_model_pricing`, and `get_finops_spend_summary` so AI coding assistants and autonomous agents can self-govern their compute spend in real time.

---

## Phase 6: Console v2 Analytics, Governance UI, Playwright E2E, Helm & `v1.0` (Days 26–30)

- [ ] **Day 26 — Time-Series Spend, Token Velocity & Gross-Margin Charts in Console**
  - **Scope:** `metering_service.py`, `api.py`, `apps/console/src/lib/api.ts`, `apps/console/src/app/page.tsx`.
  - **Deliverables:** Add `GET /v1/usage/timeseries` (hourly/daily SQL bucketed telemetry) and interactive `BigInt`-accurate SVG stacked burn, cache-savings, and gross-margin charts in the Next.js 15 Console.

- [ ] **Day 27 — Console Pricing Studio & "What-If" Historical Cost Replay Simulator**
  - **Scope:** `pricing_service.py`, `api.py`, `apps/console/src/components/PricingStudio.tsx`.
  - **Deliverables:** Publish effective-dated model prices directly from the Console, inspect `[effective_from, effective_to)` version timelines, and replay an organization's real historical `UsageEvent`s against candidate models (e.g., comparing `gpt-4.1` vs. self-hosted `vLLM Llama 3.3 H100`) to quantify exact nanodollar savings.

- [ ] **Day 28 — Console Tenant Governance, Scoped API Keys, Projects & Invoice Viewer**
  - **Scope:** `apps/console/src/components/GovernancePanel.tsx`, `apps/console/src/lib/api.ts`, `apps/console/src/app/page.tsx`.
  - **Deliverables:** Self-serve Console workflows for creating projects, issuing/revoking scoped `tl_live_...` keys, configuring rolling `DAILY`/`MONTHLY` budgets & auto-topup rules, viewing closed postpaid invoices, and downloading CSV ASC-606 reports.

- [ ] **Day 29 — Playwright E2E Browser CI Suite & Production Kubernetes Helm Chart**
  - **Scope:** `apps/console/e2e/`, `deploy/helm/token-ledger/`, `.github/workflows/ci.yml`.
  - **Deliverables:** Headless Chromium Playwright tests running against the full FastAPI + Postgres + Next.js stack in GitHub Actions, alongside a parameterized Helm chart (`values.yaml`, `Deployment`, `HPA`, `PodDisruptionBudget`, `CronJob`, `ServiceMonitor`).

- [ ] **Day 30 — `v1.0.0` Release Engineering: `SECURITY.md` Threat Model, Multi-Org Benchmark Report & Release Workflow**
  - **Scope:** `SECURITY.md`, `docs/benchmarks/v1-scalability-report.md`, `.github/workflows/release.yml`, `README.md`.
  - **Deliverables:** Comprehensive financial/cryptographic threat model (`SECURITY.md`), reproducible single-org vs. sharded multi-org vs. rollup benchmark report, automated tag-triggered GitHub Release + Python wheel / npm tarball build workflow, refreshed Console screenshots, and `v1.0.0` release notes.
