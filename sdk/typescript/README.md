# `@token-ledger/sdk`

Official zero-runtime-dependency, `BigInt`-safe TypeScript / Node.js / Edge SDK for **TokenLedger** — double-entry nanodollar AI & OSS GPU billing, pre-flight streaming credit holds, cross-provider token normalization, and **Vercel AI SDK** middleware.

## Highlights

- **Zero runtime dependencies (`"dependencies": {}`)** — built strictly on Web Standard `fetch`, `ReadableStream` / `TransformStream`, `BigInt`, and built-in `node:crypto` (with lazy `node:fs/promises` only when durable JSONL DLQ disk persistence is enabled).
- **`BigInt`-safe nanodollar math** — `usdToNanos("25.50")` (`25_500_000_000n`), `nanosToUsdString(...)`, and `*_bigint` response fields avoid IEEE-754 `Number.MAX_SAFE_INTEGER` truncation.
- **Vercel AI SDK Middleware (`createTokenLedgerMiddleware`)** — drop-in `wrapGenerate` + zero-buffering `wrapStream` middleware supporting both AI SDK v4 and v5 plus per-call multi-tenant `providerOptions.tokenLedger`.
- **Cross-provider double-charge prevention (`extractUsage`)** — normalizes OpenAI (Chat Completions & Responses API), vLLM/SGLang/DeepSeek/OpenRouter, Anthropic Claude, Google `@google/genai` (`usageMetadata`), and native Ollama into strictly disjoint token + `computeMs` buckets.
- **Durable JSONL Dead-Letter Queue (`RetryDeadLetterQueue`)** — exponential backoff retry with atomic `.tmp -> rename` crash persistence and idempotent `replayAll()`.

## Quick Start (Vercel AI SDK)

```ts
import { wrapLanguageModel, streamText } from "ai";
import { openai } from "@ai-sdk/openai";
import { TokenLedgerClient, createTokenLedgerMiddleware } from "@token-ledger/sdk";

const ledger = new TokenLedgerClient({
  baseUrl: process.env.LEDGER_API_URL ?? "http://localhost:8000",
  apiKey: process.env.LEDGER_API_KEY,
});

const model = wrapLanguageModel({
  model: openai("gpt-4.1"),
  middleware: createTokenLedgerMiddleware({
    ledger,
    orgId: "org_acme",
    projectId: "proj_assistant",
  }),
});

const result = streamText({
  model,
  prompt: "Explain double-entry authorization holds for streaming AI.",
});
```
