/**
 * Cross-provider AI & OSS token + compute-time normalization without double-charging.
 *
 * Critical accounting invariant:
 * - OpenAI (Chat Completions & Responses API), vLLM, SGLang, LiteLLM, DeepSeek, Google Gemini,
 *   and Vercel AI SDK v5 (`LanguageModelV2Usage`) report *inclusive* input/output counts where
 *   cached prompt tokens are included inside `prompt_tokens` / `input_tokens` / `promptTokenCount`
 *   and reasoning tokens are included inside `completion_tokens` / `output_tokens`.
 * - Anthropic reports `input_tokens`, `cache_creation_input_tokens`, and `cache_read_input_tokens`
 *   as *disjoint* (additive) buckets.
 *
 * `extractUsage()` normalizes every response into strictly disjoint integer buckets.
 */

export interface NormalizedUsage {
  inputTokens: number;
  outputTokens: number;
  reasoningTokens: number;
  cacheCreationInputTokens: number;
  cacheReadInputTokens: number;
  computeMs: number;
  requestId: string | null;
  provider: string;
}

export interface ExtractUsageOptions {
  provider?: string;
  elapsedMs?: number;
  defaultRequestId?: string | null;
}

type UnknownRecord = Record<string, unknown>;

function asRecord(val: unknown): UnknownRecord | null {
  if (val !== null && typeof val === "object" && !Array.isArray(val)) {
    return val as UnknownRecord;
  }
  return null;
}

function intField(obj: UnknownRecord | null, ...keys: string[]): number {
  if (!obj) return 0;
  for (const k of keys) {
    const v = obj[k];
    if (typeof v === "number" && Number.isFinite(v)) {
      return Math.max(0, Math.trunc(v));
    }
  }
  return 0;
}

function hasAnyKey(obj: UnknownRecord | null, ...keys: string[]): boolean {
  if (!obj) return false;
  return keys.some((k) => obj[k] !== undefined && obj[k] !== null);
}

function strField(obj: UnknownRecord | null, ...keys: string[]): string | null {
  if (!obj) return null;
  for (const k of keys) {
    const v = obj[k];
    if (typeof v === "string" && v.length > 0) {
      return v;
    }
  }
  return null;
}

export function extractUsage(
  response: unknown,
  options?: ExtractUsageOptions,
): NormalizedUsage {
  const providerOpt = options?.provider ?? "auto";
  const safeElapsed = Math.max(0, Math.trunc(options?.elapsedMs ?? 0));
  const defaultReqId = options?.defaultRequestId ?? null;

  const rec = asRecord(response);
  if (!rec) {
    return {
      inputTokens: 0,
      outputTokens: 0,
      reasoningTokens: 0,
      cacheCreationInputTokens: 0,
      cacheReadInputTokens: 0,
      computeMs: safeElapsed,
      requestId: defaultReqId,
      provider: providerOpt === "auto" ? "custom" : providerOpt,
    };
  }

  const respMeta = asRecord(rec["response"]);
  const reqId =
    strField(rec, "id", "response_id", "responseId", "request_id", "requestId") ??
    strField(respMeta, "id") ??
    defaultReqId;

  // 1. Google Gemini (`@google/genai` camelCase `usageMetadata` or REST/Python `usage_metadata`)
  const geminiMeta = asRecord(rec["usageMetadata"] ?? rec["usage_metadata"]);
  const isGeminiDirect = hasAnyKey(
    rec,
    "promptTokenCount",
    "prompt_token_count",
    "candidatesTokenCount",
    "candidates_token_count",
  );
  if (
    providerOpt === "google" ||
    providerOpt === "gemini" ||
    (providerOpt === "auto" && (geminiMeta !== null || isGeminiDirect))
  ) {
    const meta = geminiMeta ?? rec;
    const promptTotal = intField(meta, "promptTokenCount", "prompt_token_count");
    const cached = intField(
      meta,
      "cachedContentTokenCount",
      "cached_content_token_count",
    );
    const candidates = intField(
      meta,
      "candidatesTokenCount",
      "candidates_token_count",
    );
    const thoughts = intField(meta, "thoughtsTokenCount", "thoughts_token_count");
    return {
      inputTokens: Math.max(0, promptTotal - cached),
      outputTokens: candidates,
      reasoningTokens: thoughts,
      cacheCreationInputTokens: 0,
      cacheReadInputTokens: cached,
      computeMs: safeElapsed,
      requestId: reqId,
      provider: providerOpt === "auto" ? "google" : providerOpt,
    };
  }

  // 2. Native Ollama (`/api/chat` or `/api/generate` with `prompt_eval_count` / `eval_count` / `total_duration`)
  const isNativeOllama = hasAnyKey(
    rec,
    "prompt_eval_count",
    "promptEvalCount",
    "eval_count",
    "evalCount",
    "total_duration",
    "totalDuration",
  );
  if (providerOpt === "ollama" || (providerOpt === "auto" && isNativeOllama)) {
    const inTok = intField(rec, "prompt_eval_count", "promptEvalCount");
    const outTok = intField(rec, "eval_count", "evalCount");
    const durNs = intField(rec, "total_duration", "totalDuration");
    const compMs = durNs > 0 ? Math.trunc(durNs / 1_000_000) : safeElapsed;
    return {
      inputTokens: inTok,
      outputTokens: outTok,
      reasoningTokens: 0,
      cacheCreationInputTokens: 0,
      cacheReadInputTokens: 0,
      computeMs: Math.max(0, compMs),
      requestId: reqId,
      provider: providerOpt === "auto" ? "ollama-local" : providerOpt,
    };
  }

  const usage = asRecord(rec["usage"]);
  if (!usage) {
    return {
      inputTokens: 0,
      outputTokens: 0,
      reasoningTokens: 0,
      cacheCreationInputTokens: 0,
      cacheReadInputTokens: 0,
      computeMs: safeElapsed,
      requestId: reqId,
      provider: providerOpt === "auto" ? "custom" : providerOpt,
    };
  }

  // 3. Vercel AI SDK v4 (`promptTokens` / `completionTokens`) & v5 (`inputTokens` / `outputTokens` / `cachedInputTokens`)
  const providerMetadata = asRecord(
    rec["providerMetadata"] ?? rec["experimental_providerMetadata"],
  );
  const isVercelUsage = hasAnyKey(
    usage,
    "promptTokens",
    "completionTokens",
    "inputTokens",
    "outputTokens",
    "cachedInputTokens",
  );
  if (isVercelUsage) {
    return extractVercelUsage(usage, providerMetadata, {
      provider: providerOpt,
      elapsedMs: safeElapsed,
      requestId: reqId,
    });
  }

  // 4. Anthropic Messages API (disjoint `input_tokens`, `cache_creation_input_tokens`, `cache_read_input_tokens`)
  const isOpenAiResponses =
    rec["object"] === "response" ||
    hasAnyKey(usage, "input_tokens_details", "output_tokens_details");
  const isAnthropic =
    providerOpt === "anthropic" ||
    (providerOpt === "auto" &&
      !isOpenAiResponses &&
      (rec["type"] === "message" ||
        hasAnyKey(usage, "cache_creation_input_tokens", "cache_read_input_tokens") ||
        (hasAnyKey(usage, "input_tokens") && !hasAnyKey(usage, "prompt_tokens"))));

  if (isAnthropic) {
    return {
      inputTokens: intField(usage, "input_tokens"),
      outputTokens: intField(usage, "output_tokens"),
      reasoningTokens: intField(usage, "reasoning_tokens"),
      cacheCreationInputTokens: intField(usage, "cache_creation_input_tokens"),
      cacheReadInputTokens: intField(usage, "cache_read_input_tokens"),
      computeMs: safeElapsed,
      requestId: reqId,
      provider: "anthropic",
    };
  }

  // 5. OpenAI Responses API (`input_tokens` includes `input_tokens_details.cached_tokens`,
  //    `output_tokens` includes `output_tokens_details.reasoning_tokens`)
  if (
    isOpenAiResponses ||
    (hasAnyKey(usage, "input_tokens") && !hasAnyKey(usage, "prompt_tokens"))
  ) {
    const rawIn = intField(usage, "input_tokens");
    const rawOut = intField(usage, "output_tokens");
    const inDetails = asRecord(usage["input_tokens_details"]);
    const outDetails = asRecord(usage["output_tokens_details"]);
    const cached = intField(inDetails, "cached_tokens");
    const reasoning = intField(outDetails, "reasoning_tokens");
    return {
      inputTokens: Math.max(0, rawIn - cached),
      outputTokens: Math.max(0, rawOut - reasoning),
      reasoningTokens: reasoning,
      cacheCreationInputTokens: 0,
      cacheReadInputTokens: cached,
      computeMs: safeElapsed,
      requestId: reqId,
      provider: providerOpt === "auto" ? "openai" : providerOpt,
    };
  }

  // 6. OpenAI Chat Completions & OpenAI-compatible OSS servers (vLLM, SGLang, Ollama /v1, DeepSeek, etc.)
  const promptTotal = intField(usage, "prompt_tokens");
  const completionTotal = intField(usage, "completion_tokens");
  const promptDetails = asRecord(usage["prompt_tokens_details"]);
  const completionDetails = asRecord(usage["completion_tokens_details"]);

  const cachedRead =
    intField(promptDetails, "cached_tokens") ||
    intField(usage, "prompt_cache_hit_tokens");
  const reasoningTok =
    intField(completionDetails, "reasoning_tokens") ||
    intField(usage, "reasoning_tokens");

  return {
    inputTokens: Math.max(0, promptTotal - cachedRead),
    outputTokens: Math.max(0, completionTotal - reasoningTok),
    reasoningTokens: reasoningTok,
    cacheCreationInputTokens: 0,
    cacheReadInputTokens: cachedRead,
    computeMs: safeElapsed,
    requestId: reqId,
    provider: providerOpt === "auto" ? "openai" : providerOpt,
  };
}

function extractVercelUsage(
  usage: UnknownRecord,
  providerMetadata: UnknownRecord | null,
  ctx: { provider: string; elapsedMs: number; requestId: string | null },
): NormalizedUsage {
  const anthropicMeta = asRecord(providerMetadata?.["anthropic"]);
  const openaiMeta = asRecord(providerMetadata?.["openai"]);
  const googleMeta = asRecord(providerMetadata?.["google"]);

  const detectedProvider =
    ctx.provider !== "auto"
      ? ctx.provider
      : anthropicMeta
        ? "anthropic"
        : openaiMeta
          ? "openai"
          : googleMeta
            ? "google"
            : "custom";

  // Vercel AI SDK v5 (`inputTokens` / `outputTokens` / `cachedInputTokens` / `reasoningTokens`)
  if (hasAnyKey(usage, "inputTokens", "outputTokens")) {
    const rawIn = intField(usage, "inputTokens");
    const rawOut = intField(usage, "outputTokens");
    const cacheWrite = intField(
      anthropicMeta,
      "cacheCreationInputTokens",
      "cache_creation_input_tokens",
    );
    const cacheRead =
      intField(usage, "cachedInputTokens") ||
      intField(anthropicMeta, "cacheReadInputTokens", "cache_read_input_tokens") ||
      intField(openaiMeta, "cachedPromptTokens");
    const reasoning =
      intField(usage, "reasoningTokens") ||
      intField(openaiMeta, "reasoningTokens") ||
      intField(googleMeta, "thoughtsTokenCount");

    // In AI SDK v5, `inputTokens` for OpenAI/Google/v5 unified usage includes `cachedInputTokens`,
    // whereas Anthropic's `providerMetadata.anthropic` reports disjoint cacheCreation/cacheRead if `cachedInputTokens` wasn't rolled in.
    const uncachedIn =
      anthropicMeta && !hasAnyKey(usage, "cachedInputTokens")
        ? rawIn
        : Math.max(0, rawIn - cacheRead);
    const visibleOut = Math.max(0, rawOut - reasoning);

    return {
      inputTokens: uncachedIn,
      outputTokens: visibleOut,
      reasoningTokens: reasoning,
      cacheCreationInputTokens: cacheWrite,
      cacheReadInputTokens: cacheRead,
      computeMs: ctx.elapsedMs,
      requestId: ctx.requestId,
      provider: detectedProvider,
    };
  }

  // Vercel AI SDK v4 (`promptTokens` / `completionTokens` + `providerMetadata`)
  const promptTotal = intField(usage, "promptTokens");
  const completionTotal = intField(usage, "completionTokens");

  if (anthropicMeta) {
    // Vercel `@ai-sdk/anthropic` v4 sets `promptTokens` to uncached `input_tokens` and attaches cache counts in `providerMetadata.anthropic`
    const cacheWrite = intField(
      anthropicMeta,
      "cacheCreationInputTokens",
      "cache_creation_input_tokens",
    );
    const cacheRead = intField(
      anthropicMeta,
      "cacheReadInputTokens",
      "cache_read_input_tokens",
    );
    return {
      inputTokens: promptTotal,
      outputTokens: completionTotal,
      reasoningTokens: 0,
      cacheCreationInputTokens: cacheWrite,
      cacheReadInputTokens: cacheRead,
      computeMs: ctx.elapsedMs,
      requestId: ctx.requestId,
      provider: detectedProvider,
    };
  }

  const cachedRead =
    intField(openaiMeta, "cachedPromptTokens") ||
    intField(googleMeta, "cachedContentTokenCount");
  const reasoning =
    intField(openaiMeta, "reasoningTokens") ||
    intField(googleMeta, "thoughtsTokenCount");

  return {
    inputTokens: Math.max(0, promptTotal - cachedRead),
    outputTokens: Math.max(0, completionTotal - reasoning),
    reasoningTokens: reasoning,
    cacheCreationInputTokens: 0,
    cacheReadInputTokens: cachedRead,
    computeMs: googleMeta ? ctx.elapsedMs : ctx.elapsedMs,
    requestId: ctx.requestId,
    provider: detectedProvider,
  };
}
