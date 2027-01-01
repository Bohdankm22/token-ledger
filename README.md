# TokenLedger

[![CI](https://github.com/Bohdankm22/token-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/Bohdankm22/token-ledger/actions/workflows/ci.yml)

**Universal double-entry billing ledger, pre-flight credit holds, idempotent usage metering, and 3-way Stripe reconciliation engine for any frontier AI or self-hosted open-source model, deployed anywhere.**

![TokenLedger Live Console Preview](docs/assets/console-preview.png)

---

## Why TokenLedger Exists

Traditional SaaS billing engines break down when applied to high-throughput LLM, reasoning, and self-hosted OSS GPU workloads:

1. **Sub-cent token & millisecond GPU precision loss:** A single cached token on Claude Haiku costs `$0.00000008` (`$0.08 / 1M tokens`), while 1 millisecond on an H100 GPU (`$3.60 / GPU-hr`) costs `$0.000001` (`1,000 nanodollars`). Floating-point math accumulates drift; integer cents force premature rounding across millions of calls.
2. **Streaming & agentic TOCTOU double-spend:** Reasoning and agentic calls (`o4-mini`, `deepseek-r1`, `claude-opus-4-5`, `gemini-2.5-pro`, or long vLLM generations) stream for 30–120+ seconds before final token or GPU usage is known. Checking `balance > 0` before inference and deducting *afterward* lets 500 parallel requests bypass a `$25` cap and burn `$250` of uncollectible compute.
3. **Cross-provider token double-charging & out-of-order retries:** OpenAI, vLLM, DeepSeek, and Gemini report *inclusive* prompt/completion counts (where `prompt_tokens` includes cached tokens and `completion_tokens` includes reasoning tokens), whereas Anthropic reports *disjoint* buckets—and retries or Batch jobs often arrive hours *after* a model price change.
4. **Chargeback & stolen-card ("LLM jacking") exposure:** Stripe handles payment rails well, but does not enforce sub-second AI spend caps or freeze new holds the instant a dispute arrives while still capturing already-authorized in-flight streams.

**TokenLedger** solves all four by combining payment-network clearing mechanics (**Authorization & Capture holds**) with an **append-only BIGINT nanodollar double-entry ledger** (`1 USD = 1,000,000,000 nanos`).

---

## Supported AI Providers & Open-Source Runtimes

TokenLedger prices and meters **any commercial LLM or open-source model** across three native integer billing modes (`PER_TOKEN`, `PER_SECOND`, and `HYBRID`):

| Ecosystem | Models / Runtimes | SDK Integration | Billing Dimensions |
|---|---|---|---|
| **OpenAI & Azure OpenAI** | `gpt-4.1`, `o4-mini`, Chat Completions & Responses API | `MeteredOpenAIClient` | Uncached input, cached prompt, output & `reasoning_tokens` |
| **Self-Hosted OSS Servers** | **vLLM**, **SGLang**, **Ollama `/v1`**, **HuggingFace TGI**, **LiteLLM** | `MeteredOpenAIClient` | Token rates, prefix-cache hits, **or GPU `compute_ms` (`$/GPU-hr`)** |
| **Serverless OSS Clouds** | **DeepSeek-R1**, **Meta Llama 3.3**, **Qwen**, Together, Fireworks, Groq, OpenRouter | `MeteredOpenAIClient` | Per-token + reasoning + `prompt_cache_hit_tokens` |
| **Google Gemini / Vertex** | `gemini-2.5-pro`, Gemini Flash | `MeteredGeminiClient` | Prompt, context cache, candidates & `thoughts_token_count` |
| **Anthropic Claude** | `claude-sonnet-4-5`, `claude-opus-4-5`, `claude-haiku-4-5` | `MeteredAnthropicClient` | Input, cache write (`1.25×`), cache read (`0.10×`), `>200K` tier, Batch `-50%` |
| **Custom GPU & Local OSS** | PyTorch, Transformers, Triton, **Modal**, **RunPod**, native **Ollama**, `llama.cpp` | `ledger.meter_inference(...)` | Auto-measured `compute_ms`, custom fees, or **`$0.00` local telemetry** |

---

## Architecture

```mermaid
flowchart LR
    SDK["Universal Python SDK\n(OpenAI / vLLM / Gemini / Claude / Custom GPU\n+ Durable JSONL DLQ)"] -->|"1. POST /v1/holds\n(Auto-Estimated or Max USD)"| API["FastAPI Ledger API\n(Async Python 3.12+)"]
    SDK -->|"2. Stream / Execute"| AI["Any Frontier LLM\nor Self-Hosted OSS GPU"]
    SDK -->|"3. POST /v1/usage/events\n(Disjoint Tokens + GPU ms)"| API

    Stripe["Stripe Webhooks\n(HMAC-SHA256 Signed)"] -->|"invoice.paid / refund / dispute"| API
    UI["Next.js 15 Live Console\n(Server Runtime Proxy /api/ledger)"] -->|"LEDGER_API_URL"| API

    API -->|"Batched sorted advisory locks\n+ FOR UPDATE + DB Triggers"| DB[("Any PostgreSQL 16+\n(RDS / Neon / Supabase / K8s)\nor Local SQLite WAL")]
    DB -->|"REPEATABLE READ Snapshot"| Recon["3-Way (5-Assertion) Reconciliation\n+ FinOps Spend Summary"]
```

### Pre-Flight Hold Lifecycle

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: POST /v1/holds\n(Auto-estimate from tokens/GPU ms or explicit max USD)
    ACTIVE --> SETTLED: POST /v1/usage/events (with hold_id)\n(Verify org ownership, capture even if frozen mid-stream, FIFO burn)
    ACTIVE --> RELEASED: POST /v1/holds/{id}/release\n(Upstream error or stream abort — restores funds & offsets AR)
    ACTIVE --> EXPIRED: POST /v1/holds/sweep-expired\n(SQL-indexed TTL sweep — prevents stranded credits)
```

---

## Double-Entry Accounting Model

Every billable state transition writes an immutable `journal_entries` header and balanced `ledger_lines` rows where `SUM(DEBIT) == SUM(CREDIT)` in exact 64-bit integer **nanodollars** (`float` inputs raise `TypeError`). Both **PostgreSQL triggers** (deferred per-journal balance check + append-only `BEFORE UPDATE OR DELETE` protection) and **non-negative `LIABILITY` check constraints** enforce invariants directly inside the database.

| Event | Debit Account | Credit Account | Notes |
|---|---|---|---|
| **Stripe Top-Up (`invoice.paid`)** | `sys:stripe_clearing` (Asset) | `org:<id>:prepaid_credits` (Liability) | Settles any `postpaid_ar` first; creates `PREPAID` credit grant |
| **Promotional Grant** | `sys:promo_marketing_expense` (Expense) | `org:<id>:prepaid_credits` (Liability) | Priority `1`, burns FIFO by earliest `expires_at` before `PREPAID` |
| **Grant Expiry Sweep** | `org:<id>:prepaid_credits` | `sys:promo_marketing_expense` (or `sys:expired_credit_breakage`) | Lazily swept before new holds and via `POST /v1/credits/sweep-expired` |
| **Pre-Flight Hold (`HOLD`)** | `org:<id>:prepaid_credits` | `org:<id>:held_credits` | Supports auto-estimated token/GPU bounds, postpaid credit lines & spend caps |
| **Hold Settlement (`SETTLE`)** | `org:<id>:held_credits` (+ `postpaid_ar` if overage) | `sys:usage_revenue` (+ surplus back to `prepaid_credits`) | Verifies `hold.org_id == org_id`; captures in-flight holds even if org froze mid-stream |
| **Hold Release / TTL Expiry** | `org:<id>:held_credits` | `org:<id>:prepaid_credits` | Restores reserved funds and auto-offsets any excess `postpaid_ar` deficit |
| **Zero-Cost Local OSS Event** | *(No zero-amount ledger lines)* | *(No zero-amount ledger lines)* | Persists `UsageEvent(computed_cost_nanos=0, journal_entry_id=None)` for FinOps telemetry |
| **Stripe Refund** | `org:<id>:prepaid_credits` (+ `sys:refund_contra_revenue` / `postpaid_ar`) | `sys:stripe_clearing` | Never drives `sys:usage_revenue` negative; locks & cuts `PREPAID` grants cleanly |
| **Dispute Opened** | `org:<id>:disputed_ar` | `sys:stripe_clearing` | Atomically sets `organizations.is_frozen = true` to halt new AI/GPU burn |
| **Dispute Lost (Chargeback)** | `org:<id>:prepaid_credits` (unspent clawback) + `sys:chargeback_loss` (net burn) | `org:<id>:disputed_ar` | Claws back unspent prepaid credits first so chargeback expense reflects true loss |

---

## Verified Test, Chaos & Benchmark Results

All **103 automated tests** (**87 Python `pytest` + 16 TypeScript `Vitest`**) — including a **500-concurrent hold+settle chaos storm** against a tight `$25.00` budget, **Tax / VAT liability accounting (`sys:tax_payable` on taxed top-ups/invoices, proportional tax reversal on full & partial Stripe refunds, and append-only operator-authenticated `CreditMemo` / bad-debt AR write-off adjustments with structured reason codes)**, **automated prepaid low-balance auto-topup engine (`auto_topup_threshold_nanos`, `auto_topup_amount_nanos`, `monthly_topup_cap_nanos`, idempotent in-flight cooldown locks, pluggable `StripePaymentIntentCharger` & `payment_intent.succeeded`/`payment_failed` webhook settlement)**, **postpaid billing period close into immutable `billing_invoices` & `invoice_line_items` grouped by `(provider, model, deployment, pricing_version_id)` with exact `postpaid_ar` reconciliation, cent-conserving Stripe-ready payloads & automatic `invoice.paid` settlement**, **`UsageSink` buffering & micro-batched double-entry rollup settlement (`100×–2,000×` journal write reduction)**, **pluggable `HoldAdmissionBackend`, sub-millisecond `< 1 ms` p99 quota tranche leasing & Redis Lua adapter with instant dispute freeze revocation**, **versioned SQL schema migrations (`schema_migrations` + SHA-256 tamper detection) & PostgreSQL 16 declarative monthly range partitioning (`ledger_lines` & `usage_events` with checkpoint-guarded detachment)**, **immutable account balance checkpoints & `O(delta)` point-in-time historical replay**, **64-way sharded hot system accounts (`sys:usage_revenue:00..63`, `sys:inference_cogs:00..63`, `sys:provider_payable:00..63`, `sys:stripe_clearing:00..15`) & 50-org concurrent multi-tenant scaling**, **double-entry upstream inference COGS, BYOK platform fees & GAAP gross-margin FinOps analytics**, **effective-dated enterprise custom rate cards (`PricingOverride`) & progressive graduated volume discount tiers**, **multimodal AI metering (Whisper/Realtime audio ms, GPT-Image/Flux megapixels, Veo video ms & vector embeddings)**, **drop-in OpenAI-compatible HTTP/SSE billing reverse proxy (`/gateway/v1/*`)**, **zero-dependency `BigInt` TypeScript SDK & Vercel AI SDK streaming middleware**, **HMAC-SHA256 signed outbound FinOps & governance webhooks with exponential backoff**, **rolling & calendar UTC periodic budget policies & token/request velocity caps**, **hierarchical project & runaway agent-run circuit breakers**, **scoped multi-tenant RBAC & org isolation suites**, **multi-provider & OSS GPU billing suites**, **cross-provider token double-charge prevention**, **cloud DSN portability**, **live concurrent snapshot reconciliation**, **DB append-only trigger proofs**, and **Hypothesis property-based proofs** — run in CI against **PostgreSQL 16**, **embedded SQLite WAL**, and **Node.js 22**:

```text
87 pytest passed + 16 Vitest passed (0 warnings, 0 ruff/tsc errors, clean Next.js 15 standalone build)
  ✓ test_multi_provider_frontier_oss_gpu_and_zero_cost_ollama_lifecycle
  ✓ test_extract_usage_prevents_double_charging_across_openai_gemini_ollama_and_anthropic
  ✓ test_metered_openai_and_vllm_streaming_and_responses_end_to_end
  ✓ test_metered_gemini_client_and_custom_oss_gpu_meter_inference
  ✓ test_normalize_database_url_across_cloud_postgres_and_sqlite_providers
  ✓ test_500_concurrent_hold_settle_storm_zero_double_spend
  ✓ test_live_concurrent_reconciliation_no_phantom_discrepancies
  ✓ test_db_append_only_triggers_and_optimistic_version_guard
  ✓ test_stripe_refund_during_active_hold_preserves_invariants_and_offsets_ar
  ✓ test_production_env_rejects_default_stripe_webhook_secret
```

Measured with `services/ledger/benchmarks/bench_ingestion.py` (500 full `place_hold + ingest_usage` lifecycles = **1,000 serialized ACID double-entry transactions** against a single contended org at concurrency 25):

| Metric | Embedded SQLite WAL (Apple Silicon) | PostgreSQL 16 (`fsync=on`, 2-vCPU GH CI) |
|---|---|---|
| Workload | 500 hold + settle lifecycles (1,000 ACID tx) | 500 hold + settle lifecycles (1,000 ACID tx) |
| Throughput (single hot org) | **~120–137 lifecycles/s** (**~240–273 tx/s**) | **~46.5 lifecycles/s** (**~93.0 tx/s**) |
| End-to-End Latency (p50 / p95 / p99) | **~181–198 ms / ~191–246 ms / ~200–361 ms** | **513.6 ms / 655.4 ms / 893.3 ms** |
| Post-Run 5-Assertion Reconciliation | **`CLEAN` (`invariant_ok=True`, `diffs=0`)** | **`CLEAN` (`invariant_ok=True`, `diffs=0`)** |

---

## Universal Python SDK Usage (`token-ledger-sdk`)

```python
from openai import AsyncOpenAI
from token_ledger_sdk import (
    MeteredAnthropicClient,
    MeteredGeminiClient,
    MeteredOpenAIClient,
    RetryDeadLetterQueue,
    TokenLedgerClient,
)

dlq = RetryDeadLetterQueue(storage_path="/var/lib/worker/ledger_dlq.jsonl")

async with TokenLedgerClient("http://localhost:8000", api_key="...") as ledger:
    # 1. OpenAI (gpt-4.1, o4-mini) OR any OpenAI-compatible OSS server (vLLM, SGLang, Ollama /v1, Together, DeepSeek)
    vllm_client = AsyncOpenAI(base_url="http://vllm-cluster.internal:8000/v1", api_key="EMPTY")
    metered_vllm = MeteredOpenAIClient(
        vllm_client,
        ledger=ledger,
        org_id="org_acme",
        provider="meta-oss",
        deployment="k8s-vllm-us-west",
        dlq=dlq,
    )

    # Auto-estimates pre-flight hold from token bounds & injects stream_options={"include_usage": True}
    async with metered_vllm.chat_completions_stream(
        model="meta-llama/llama-3.3-70b-instruct",
        estimated_input_tokens=8_000,
        max_tokens=2_048,
        messages=[{"role": "user", "content": "Design an append-only ledger."}],
    ) as stream:
        async for chunk in stream:
            pass
    print("Settled:", stream.settlement["computed_cost_usd"])

    # 2. Custom Self-Hosted GPU / PyTorch / Modal / RunPod / Native Ollama Workload
    async with ledger.meter_inference(
        org_id="org_acme",
        model="oss/llama-3.3-70b-vllm-h100",  # PER_SECOND @ $3.60/GPU-hr (1,000 nanos/ms)
        deployment="runpod-h100-sxm",
        estimated_compute_ms=15_000,          # Reserves 15s of H100 GPU budget pre-flight
        dlq=dlq,
    ) as session:
        # Run any custom GPU model; compute_ms is measured automatically via perf_counter_ns()
        output_ids = await run_custom_pytorch_or_triton_model()
        session.record_usage(input_tokens=2048, output_tokens=len(output_ids))
    print("GPU cost:", session.settlement["computed_cost_usd"])
```

---

## Official TypeScript / Node.js & Vercel AI SDK (`@token-ledger/sdk`)

Zero-runtime-dependency, `BigInt`-safe TypeScript SDK (`sdk/typescript`) supporting **Vercel AI SDK v4/v5 middleware**, OpenAI/vLLM, Anthropic, Google `@google/genai`, native Ollama, and durable JSONL DLQ retries:

```ts
import { wrapLanguageModel, streamText } from "ai";
import { openai } from "@ai-sdk/openai";
import {
  TokenLedgerClient,
  createTokenLedgerMiddleware,
  usdToNanos,
} from "@token-ledger/sdk";

const ledger = new TokenLedgerClient({
  baseUrl: process.env.LEDGER_API_URL ?? "http://localhost:8000",
  apiKey: process.env.LEDGER_API_KEY,
});

// Zero-buffering TransformStream middleware: places pre-flight hold before streaming,
// releases hold on error/abort, and settles exact disjoint tokens + computeMs on finish
const model = wrapLanguageModel({
  model: openai("gpt-4.1"),
  middleware: createTokenLedgerMiddleware({
    ledger,
    orgId: "org_acme",
    projectId: "proj_nextjs_assistant",
  }),
});

const result = streamText({
  model,
  prompt: "Explain double-entry authorization holds for streaming AI.",
  // Optional per-request multi-tenant attribution override:
  providerOptions: {
    tokenLedger: { endUserId: "usr_42", agentRunId: "run_99" },
  },
});
```

---

## Drop-In OpenAI-Compatible Billing Gateway (`/gateway/v1/*`)

Point **any** language or tool (Go, Rust, `curl`, Cursor, Continue, LangChain, LlamaIndex, or unmodified OpenAI SDKs) directly at TokenLedger (`OPENAI_BASE_URL=http://localhost:8000/gateway/v1`) with zero SDK integration code:

```bash
curl -N http://localhost:8000/gateway/v1/chat/completions \
  -H "Authorization: Bearer tl_live_a1b2c3d4_..." \
  -H "X-TokenLedger-Project-Id: proj_cursor" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-4.1",
    "stream": true,
    "messages": [{"role": "user", "content": "Stream SSE with pre-flight hold & exact settlement."}]
  }'
```

---

## Deploy Anywhere

TokenLedger is engineered for **zero-lock-in portability**:
- **Auto-normalized Database DSNs:** Pass standard `postgres://...`, `postgresql://...?sslmode=require` (RDS, Cloud SQL, Neon, Supabase, Render, Railway, Fly.io), or `sqlite:///...` directly via `DATABASE_URL`.
- **Build-once container images:** `apps/console` uses Next.js `output: "standalone"` with a server-side runtime proxy (`/api/ledger/[...path]`), so `LEDGER_API_URL` and `LEDGER_API_KEY` are configured at container **runtime** (never baked into client JS bundles).
- **Orchestrator-ready containers:** Non-root UID `1001`, dynamic `$PORT` & `$WEB_CONCURRENCY`, `/health` liveness and `/ready` database `SELECT 1` readiness probes.

### Option 1: Docker Compose (Anywhere — Laptop, EC2, GCP VM, Hetzner, On-Prem)

```bash
cp .env.example .env
docker compose up --build
```

- **Live Console:** `http://localhost:3000`
- **FastAPI Docs (Swagger):** `http://localhost:8000/docs`

### Option 2: Kubernetes (EKS / GKE / AKS / k3s / OpenShift)

```bash
kubectl apply -f deploy/kubernetes.yaml
```

Includes `Deployment`s, `Service`s, non-root `securityContext`, `/health` + `/ready` probes, and a scheduled `CronJob` sweeping expired holds and credit grants every minute.

### Option 3: Managed PaaS / Serverless Containers (Cloud Run, Render, Railway, Fly.io, Vercel)

- **Render 1-Click Blueprint:** Commit `render.yaml` and connect the repo in Render to provision managed PostgreSQL 16 + `token-ledger-api` + `token-ledger-console` automatically.
- **Google Cloud Run / AWS App Runner / Fly.io / Railway:** Deploy `services/ledger/Dockerfile` (setting `APP_ENV=production`, `DATABASE_URL`, `LEDGER_API_KEY`, `STRIPE_WEBHOOK_SECRET`, `ENABLE_DEMO_ENDPOINTS=false`) and `apps/console/Dockerfile` (setting `LEDGER_API_URL` and `LEDGER_API_KEY`). Both containers automatically bind `$PORT`.

### Option 4: Zero-Docker Local Development (Embedded SQLite WAL)

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e "./services/ledger[dev]" -e "./sdk/python"
PYTHONPATH=services/ledger/src:sdk/python/src uvicorn token_ledger.api:app --reload --port 8000

# In a second terminal:
cd apps/console && npm install && npm run dev
```

---

## 30-Day Engineering Roadmap & Scaling Path (`v0.2` → `v1.0`)

See **[docs/ROADMAP.md](docs/ROADMAP.md)** for the full 6-phase, 30-day execution checklist (scoped RBAC & hierarchical agent budgets, TypeScript SDK, `/gateway/v1/*` OpenAI-compatible HTTP billing proxy, multimodal & margin FinOps, sharded Postgres scaling, hash-chained ASC-606 audit exports, Prometheus/OTel, MCP server, and Console v2 analytics) and **[CONTRIBUTING.md](CONTRIBUTING.md)** for our financial invariant rules and PR workflow.

Key hyperscale database milestones tracked in Phase 3:
1. **Sharded Hot System Accounts ([#8](https://github.com/Bohdankm22/token-ledger/issues/8)) — Unlocks ~3,000–5,000 multi-org RPS on PostgreSQL:** Partition `sys:usage_revenue:00..63` and `sys:stripe_clearing:00..15` by `hash(idempotency_key) % N` to eliminate cross-tenant hot-row serialization.
2. **Time-Range Table Partitioning & Balance Checkpoints:** Monthly `PARTITION BY RANGE (created_at)` on `ledger_lines` and `usage_events` + periodic balance snapshots.
3. **Split Hot-Plane Quota Leasing + Micro-Batched Rollup Ledger ([#11](https://github.com/Bohdankm22/token-ledger/issues/11)) — Unlocks 100,000+ RPS:** Sub-millisecond Redis/gateway quota leases on the hot path + Kafka/Redpanda partitioned usage streams + 1-minute rollup journal entries (or TigerBeetle two-phase transfers).

---

## Monorepo Structure

```text
token-ledger/
├── services/ledger/          # FastAPI + SQLAlchemy 2.0 async double-entry ledger (token + GPU billing)
│   ├── migrations/           # PostgreSQL 16 DDL (triggers, CHECK constraints, fillfactor)
│   ├── src/token_ledger/     # money, db, ledger, credits, holds, pricing, metering, stripe, recon
│   ├── tests/                # 76 unit, rollup, leasing, migration, partitioning, checkpoint & chaos tests
│   └── benchmarks/           # End-to-end hold+settle throughput & latency benchmark
├── sdk/python/               # Universal SDK: OpenAI/vLLM, Gemini, Anthropic, Ollama & custom GPU + DLQ
├── apps/console/             # Next.js 15 standalone Console, /api/ledger runtime proxy & FinOps UI
├── deploy/kubernetes.yaml    # Cloud-agnostic Kubernetes Deployments, Services, Probes & TTL CronJob
├── render.yaml               # 1-click Render Blueprint (Postgres 16 + API + Console)
├── .env.example              # Documented runtime configuration template
├── CONTRIBUTING.md           # Financial invariants & Issue -> Branch -> Green-CI PR workflow
└── docs/
    ├── ROADMAP.md            # Living 6-phase / 30-day execution checklist (v0.2 -> v1.0)
    └── adr/                  # Architecture Decision Records (0001–0006)
└── docker-compose.yml        # PostgreSQL 16 + Ledger API + Standalone Console
```

## Architecture Decision Records

- [ADR 0001: Integer Nanodollar Arithmetic & Append-Only Double-Entry Ledger](docs/adr/0001-integer-nanodollar-double-entry-ledger.md)
- [ADR 0002: Pre-Flight Credit Holds (Auth & Capture) for Streaming LLMs](docs/adr/0002-preflight-credit-holds-for-streaming-llms.md)
- [ADR 0003: At-Least-Once Idempotent Usage Ingestion & Effective-Dated Pricing](docs/adr/0003-idempotency-and-effective-dated-pricing.md)
- [ADR 0004: Hybrid Stripe Integration, Chargeback Auto-Freeze & 3-Way Reconciliation](docs/adr/0004-hybrid-stripe-and-three-way-reconciliation.md)
- [ADR 0005: Universal Multi-Provider AI, Self-Hosted OSS GPU Billing & Deploy-Anywhere Portability](docs/adr/0005-multi-provider-oss-and-deploy-anywhere.md)
- [ADR 0006: Split Hot-Plane Quota Tranche Leasing & Micro-Batched Double-Entry Rollup Journals](docs/adr/0006-hot-quota-leasing-and-rollup-journals.md)
