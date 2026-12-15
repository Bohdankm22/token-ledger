/**
 * Provider-agnostic inference wrappers (`meterInference`, `MeteredOpenAI`, `MeteredAnthropic`,
 * `MeteredGemini`) with pre-flight credit holds, streaming settlement, automatic hold release on
 * upstream errors, and durable DLQ retries.
 */

import { randomUUID } from "node:crypto";

import type {
  IngestUsagePayload,
  IngestUsageResponse,
  TokenLedgerClient,
} from "./client.js";
import { RetryDeadLetterQueue } from "./dlq.js";
import { extractUsage, type NormalizedUsage } from "./usage.js";

export interface MeteringAttributionOptions {
  orgId: string;
  provider?: string;
  deployment?: string;
  projectId?: string;
  endUserId?: string;
  agentRunId?: string;
  agentRunLimitUsd?: string;
  metadata?: Record<string, unknown>;
  dlq?: RetryDeadLetterQueue;
  onSettled?: (
    settlement: IngestUsageResponse | null,
    usage: NormalizedUsage,
  ) => void | Promise<void>;
}

export interface PerCallMeteringOptions {
  model: string;
  requestId?: string;
  useHold?: boolean;
  estimatedMaxUsd?: string;
  estimatedInputTokens?: number;
  maxOutputTokens?: number;
  estimatedReasoningTokens?: number;
  estimatedComputeMs?: number;
  toolCalls?: number;
  isBatch?: boolean;
  deployment?: string;
  projectId?: string;
  endUserId?: string;
  agentRunId?: string;
  agentRunLimitUsd?: string;
  metadata?: Record<string, unknown>;
}

export function makeRequestId(): string {
  return `req_${randomUUID().replace(/-/g, "").slice(0, 16)}`;
}

export async function safeReleaseHoldViaDlq(params: {
  ledger: TokenLedgerClient;
  dlq: RetryDeadLetterQueue;
  orgId: string;
  holdId: string;
  reason: string;
}): Promise<void> {
  try {
    await params.dlq.sendWithRetry({
      idempotencyKey: `sdk_release:${params.holdId}`,
      payload: {
        hold_id: params.holdId,
        org_id: params.orgId,
        reason: params.reason,
      },
      operation: "release_hold",
      sender: async (p) =>
        params.ledger.releaseHold(String(p["hold_id"]), {
          reason: String(p["reason"]),
          orgId: String(p["org_id"]),
        }),
    });
  } catch {
    // Never mask an upstream AI / streaming exception with a hold-release failure.
  }
}

export async function placeOptionalHold(params: {
  ledger: TokenLedgerClient;
  base: MeteringAttributionOptions;
  call: PerCallMeteringOptions;
  reqId: string;
  defaultProvider: string;
}): Promise<string | null> {
  const hasBudgetBounds =
    params.call.estimatedMaxUsd !== undefined ||
    (params.call.estimatedInputTokens ?? 0) > 0 ||
    (params.call.maxOutputTokens ?? 0) > 0 ||
    (params.call.estimatedReasoningTokens ?? 0) > 0 ||
    (params.call.estimatedComputeMs ?? 0) > 0;

  const shouldHold =
    params.call.useHold !== undefined ? params.call.useHold : hasBudgetBounds;
  if (!shouldHold) {
    return null;
  }

  const hold = await params.ledger.placeHold({
    orgId: params.base.orgId,
    model: params.call.model,
    idempotencyKey: `sdk_hold:${params.reqId}`,
    estimatedMaxUsd: params.call.estimatedMaxUsd,
    estimatedInputTokens: params.call.estimatedInputTokens ?? 0,
    maxOutputTokens: params.call.maxOutputTokens ?? 0,
    estimatedReasoningTokens: params.call.estimatedReasoningTokens ?? 0,
    estimatedComputeMs: params.call.estimatedComputeMs ?? 0,
    toolCalls: params.call.toolCalls ?? 0,
    isBatch: params.call.isBatch ?? false,
    provider: params.base.provider ?? params.defaultProvider,
    deployment: params.call.deployment ?? params.base.deployment ?? "cloud-api",
    projectId: params.call.projectId ?? params.base.projectId,
    endUserId: params.call.endUserId ?? params.base.endUserId,
    agentRunId: params.call.agentRunId ?? params.base.agentRunId,
    agentRunLimitUsd:
      params.call.agentRunLimitUsd ?? params.base.agentRunLimitUsd,
    metadata: params.call.metadata ?? params.base.metadata,
  });
  return hold.hold_id;
}

export async function settleNormalizedUsage(params: {
  ledger: TokenLedgerClient;
  dlq: RetryDeadLetterQueue;
  base: MeteringAttributionOptions;
  call: PerCallMeteringOptions;
  norm: NormalizedUsage;
  reqId: string;
  holdId: string | null;
  defaultProvider: string;
}): Promise<IngestUsageResponse | null> {
  const resolvedReqId = params.norm.requestId ?? params.reqId;
  const resolvedProvider =
    params.base.provider ??
    (params.norm.provider !== "custom"
      ? params.norm.provider
      : params.defaultProvider);

  const payload: IngestUsagePayload = {
    org_id: params.base.orgId,
    idempotency_key: `sdk_usage:${params.reqId}`,
    request_id: resolvedReqId,
    model: params.call.model,
    provider: resolvedProvider,
    deployment: params.call.deployment ?? params.base.deployment ?? "cloud-api",
    input_tokens: params.norm.inputTokens,
    output_tokens: params.norm.outputTokens,
    reasoning_tokens: params.norm.reasoningTokens,
    cache_creation_input_tokens: params.norm.cacheCreationInputTokens,
    cache_read_input_tokens: params.norm.cacheReadInputTokens,
    compute_ms: params.norm.computeMs,
    tool_calls: params.call.toolCalls ?? 0,
    is_batch: params.call.isBatch ?? false,
    hold_id: params.holdId,
  };
  const projectId = params.call.projectId ?? params.base.projectId;
  const endUserId = params.call.endUserId ?? params.base.endUserId;
  const agentRunId = params.call.agentRunId ?? params.base.agentRunId;
  const agentRunLimitUsd =
    params.call.agentRunLimitUsd ?? params.base.agentRunLimitUsd;
  const metadata = params.call.metadata ?? params.base.metadata;

  if (projectId !== undefined) payload.project_id = projectId;
  if (endUserId !== undefined) payload.end_user_id = endUserId;
  if (agentRunId !== undefined) payload.agent_run_id = agentRunId;
  if (agentRunLimitUsd !== undefined)
    payload.agent_run_limit_usd = agentRunLimitUsd;
  if (metadata !== undefined) payload.metadata = metadata;

  const settlement = await params.dlq.sendWithRetry({
    idempotencyKey: payload.idempotency_key,
    payload: payload as unknown as Record<string, unknown>,
    operation: "ingest_usage",
    sender: async (p) =>
      params.ledger.ingestUsage(p as unknown as IngestUsagePayload),
  });

  if (params.base.onSettled) {
    await params.base.onSettled(settlement, params.norm);
  }
  return settlement;
}

export class InferenceSessionRecorder {
  public holdId: string | null = null;
  public recorded: NormalizedUsage | null = null;
  private explicitComputeMs: number | null = null;

  constructor(
    public readonly requestId: string,
    private readonly defaultProvider: string,
  ) {}

  public recordUsage(usage: {
    inputTokens?: number;
    outputTokens?: number;
    reasoningTokens?: number;
    cacheCreationInputTokens?: number;
    cacheReadInputTokens?: number;
    computeMs?: number;
    requestId?: string;
    provider?: string;
  }): void {
    if (usage.computeMs !== undefined) {
      this.explicitComputeMs = Math.max(0, Math.trunc(usage.computeMs));
    }
    this.recorded = {
      inputTokens: Math.max(0, Math.trunc(usage.inputTokens ?? 0)),
      outputTokens: Math.max(0, Math.trunc(usage.outputTokens ?? 0)),
      reasoningTokens: Math.max(0, Math.trunc(usage.reasoningTokens ?? 0)),
      cacheCreationInputTokens: Math.max(
        0,
        Math.trunc(usage.cacheCreationInputTokens ?? 0),
      ),
      cacheReadInputTokens: Math.max(
        0,
        Math.trunc(usage.cacheReadInputTokens ?? 0),
      ),
      computeMs: this.explicitComputeMs ?? 0,
      requestId: usage.requestId ?? this.requestId,
      provider: usage.provider ?? this.defaultProvider,
    };
  }

  public recordResponse(
    response: unknown,
    provider = "auto",
    elapsedMs = 0,
  ): NormalizedUsage {
    const norm = extractUsage(response, {
      provider: provider === "auto" ? this.defaultProvider : provider,
      elapsedMs,
      defaultRequestId: this.requestId,
    });
    this.explicitComputeMs = norm.computeMs;
    this.recorded = norm;
    return norm;
  }

  public finalize(rawResult: unknown, elapsedMs: number): NormalizedUsage {
    if (this.recorded) {
      return {
        ...this.recorded,
        computeMs:
          this.explicitComputeMs !== null ? this.explicitComputeMs : elapsedMs,
      };
    }
    return extractUsage(rawResult, {
      provider: this.defaultProvider,
      elapsedMs,
      defaultRequestId: this.requestId,
    });
  }
}

/**
 * Universal async inference wrapper for any custom OSS / GPU / Ollama / HuggingFace / Modal call.
 */
export async function meterInference<TResult>(
  ledger: TokenLedgerClient,
  options: MeteringAttributionOptions & PerCallMeteringOptions,
  execute: (session: InferenceSessionRecorder) => Promise<TResult>,
): Promise<{
  result: TResult;
  settlement: IngestUsageResponse | null;
  usage: NormalizedUsage;
}> {
  const dlq = options.dlq ?? new RetryDeadLetterQueue();
  const reqId = options.requestId ?? makeRequestId();
  const defaultProvider = options.provider ?? "auto";
  const base: MeteringAttributionOptions = {
    ...options,
    deployment: options.deployment ?? "self-hosted",
  };
  const holdId = await placeOptionalHold({
    ledger,
    base,
    call: options,
    reqId,
    defaultProvider: defaultProvider === "auto" ? "custom" : defaultProvider,
  });

  const session = new InferenceSessionRecorder(reqId, defaultProvider);
  session.holdId = holdId;
  const startMs = performance.now();
  let result: TResult;
  try {
    result = await execute(session);
  } catch (err) {
    if (holdId) {
      await safeReleaseHoldViaDlq({
        ledger,
        dlq,
        orgId: options.orgId,
        holdId,
        reason: "upstream_inference_error",
      });
    }
    throw err;
  }
  const elapsedMs = Math.max(0, Math.round(performance.now() - startMs));
  const usage = session.finalize(result, elapsedMs);
  const settlement = await settleNormalizedUsage({
    ledger,
    dlq,
    base,
    call: base.deployment ? { ...options, deployment: base.deployment } : options,
    norm: usage,
    reqId,
    holdId,
    defaultProvider: defaultProvider === "auto" ? "custom" : defaultProvider,
  });
  return { result, settlement, usage };
}

/**
 * Metered wrapper for OpenAI & any OpenAI-compatible OSS runtime (vLLM, SGLang, Ollama `/v1`, DeepSeek, Groq).
 */
export class MeteredOpenAI {
  private readonly dlq: RetryDeadLetterQueue;

  constructor(
    private readonly openaiClient: {
      chat?: { completions: { create: (args: Record<string, unknown>) => Promise<unknown> } };
      responses?: { create: (args: Record<string, unknown>) => Promise<unknown> };
    },
    private readonly ledger: TokenLedgerClient,
    private readonly options: MeteringAttributionOptions,
  ) {
    this.dlq = options.dlq ?? new RetryDeadLetterQueue();
  }

  public async chatCreate<T = unknown>(
    params: Record<string, unknown> & { model: string },
    metering?: Partial<PerCallMeteringOptions>,
  ): Promise<{ response: T; settlement: IngestUsageResponse | null }> {
    const reqId = metering?.requestId ?? makeRequestId();
    const maxOut =
      metering?.maxOutputTokens ??
      Number(params["max_completion_tokens"] ?? params["max_tokens"] ?? 1024);
    const call: PerCallMeteringOptions = {
      model: params.model,
      estimatedInputTokens: metering?.estimatedInputTokens ?? 4096,
      maxOutputTokens: maxOut,
      useHold: metering?.useHold ?? true,
      ...metering,
    };
    const holdId = await placeOptionalHold({
      ledger: this.ledger,
      base: this.options,
      call,
      reqId,
      defaultProvider: "openai",
    });

    const startMs = performance.now();
    let response: unknown;
    try {
      if (!this.openaiClient.chat) {
        throw new Error("OpenAI client is missing `chat.completions.create`.");
      }
      response = await this.openaiClient.chat.completions.create(params);
    } catch (err) {
      if (holdId) {
        await safeReleaseHoldViaDlq({
          ledger: this.ledger,
          dlq: this.dlq,
          orgId: this.options.orgId,
          holdId,
          reason: "upstream_openai_error",
        });
      }
      throw err;
    }
    const elapsedMs = Math.max(0, Math.round(performance.now() - startMs));
    const norm = extractUsage(response, {
      provider: this.options.provider ?? "openai",
      elapsedMs,
      defaultRequestId: reqId,
    });
    const settlement = await settleNormalizedUsage({
      ledger: this.ledger,
      dlq: this.dlq,
      base: this.options,
      call,
      norm,
      reqId,
      holdId,
      defaultProvider: "openai",
    });
    return { response: response as T, settlement };
  }

  public async chatStream<TChunk = Record<string, unknown>>(
    params: Record<string, unknown> & { model: string },
    metering?: Partial<PerCallMeteringOptions>,
  ): Promise<{
    stream: AsyncIterable<TChunk>;
    holdId: string | null;
    getSettlement: () => IngestUsageResponse | null;
  }> {
    const reqId = metering?.requestId ?? makeRequestId();
    const maxOut =
      metering?.maxOutputTokens ??
      Number(params["max_completion_tokens"] ?? params["max_tokens"] ?? 1024);
    const call: PerCallMeteringOptions = {
      model: params.model,
      estimatedInputTokens: metering?.estimatedInputTokens ?? 4096,
      maxOutputTokens: maxOut,
      useHold: metering?.useHold ?? true,
      ...metering,
    };
    const holdId = await placeOptionalHold({
      ledger: this.ledger,
      base: this.options,
      call,
      reqId,
      defaultProvider: "openai",
    });

    const startMs = performance.now();
    let rawStream: AsyncIterable<TChunk>;
    try {
      if (!this.openaiClient.chat) {
        throw new Error("OpenAI client is missing `chat.completions.create`.");
      }
      const streamOpts =
        (params["stream_options"] as Record<string, unknown> | undefined) ?? {};
      rawStream = (await this.openaiClient.chat.completions.create({
        ...params,
        stream: true,
        stream_options: { include_usage: true, ...streamOpts },
      })) as AsyncIterable<TChunk>;
    } catch (err) {
      if (holdId) {
        await safeReleaseHoldViaDlq({
          ledger: this.ledger,
          dlq: this.dlq,
          orgId: this.options.orgId,
          holdId,
          reason: "upstream_openai_stream_start_error",
        });
      }
      throw err;
    }

    let settlementResult: IngestUsageResponse | null = null;
    const ledger = this.ledger;
    const dlq = this.dlq;
    const base = this.options;

    async function* wrappedGenerator(): AsyncGenerator<TChunk> {
      let lastUsageChunk: unknown = null;
      let completedCleanly = false;
      try {
        for await (const chunk of rawStream) {
          const rec = chunk as unknown as Record<string, unknown>;
          if (rec && rec["usage"]) {
            lastUsageChunk = chunk;
          }
          yield chunk;
        }
        completedCleanly = true;
      } catch (err) {
        if (holdId) {
          await safeReleaseHoldViaDlq({
            ledger,
            dlq,
            orgId: base.orgId,
            holdId,
            reason: "upstream_openai_stream_error",
          });
        }
        throw err;
      } finally {
        if (!completedCleanly && holdId) {
          // Consumer broke out of `for await` early — release reserved hold cleanly
          await safeReleaseHoldViaDlq({
            ledger,
            dlq,
            orgId: base.orgId,
            holdId,
            reason: "client_stream_aborted",
          });
        }
      }

      const elapsedMs = Math.max(0, Math.round(performance.now() - startMs));
      const norm = extractUsage(lastUsageChunk, {
        provider: base.provider ?? "openai",
        elapsedMs,
        defaultRequestId: reqId,
      });
      settlementResult = await settleNormalizedUsage({
        ledger,
        dlq,
        base,
        call,
        norm,
        reqId,
        holdId,
        defaultProvider: "openai",
      });
    }

    return {
      stream: wrappedGenerator(),
      holdId,
      getSettlement: () => settlementResult,
    };
  }
}

/**
 * Metered wrapper for `@anthropic-ai/sdk` Messages API (`messages.create`).
 */
export class MeteredAnthropic {
  private readonly dlq: RetryDeadLetterQueue;

  constructor(
    private readonly anthropicClient: {
      messages: { create: (args: Record<string, unknown>) => Promise<unknown> };
    },
    private readonly ledger: TokenLedgerClient,
    private readonly options: MeteringAttributionOptions,
  ) {
    this.dlq = options.dlq ?? new RetryDeadLetterQueue();
  }

  public async messagesCreate<T = unknown>(
    params: Record<string, unknown> & { model: string },
    metering?: Partial<PerCallMeteringOptions>,
  ): Promise<{ response: T; settlement: IngestUsageResponse | null }> {
    const reqId = metering?.requestId ?? makeRequestId();
    const maxOut =
      metering?.maxOutputTokens ?? Number(params["max_tokens"] ?? 1024);
    const call: PerCallMeteringOptions = {
      model: params.model,
      estimatedInputTokens: metering?.estimatedInputTokens ?? 4096,
      maxOutputTokens: maxOut,
      useHold: metering?.useHold ?? true,
      ...metering,
    };
    const holdId = await placeOptionalHold({
      ledger: this.ledger,
      base: this.options,
      call,
      reqId,
      defaultProvider: "anthropic",
    });

    const startMs = performance.now();
    let response: unknown;
    try {
      response = await this.anthropicClient.messages.create(params);
    } catch (err) {
      if (holdId) {
        await safeReleaseHoldViaDlq({
          ledger: this.ledger,
          dlq: this.dlq,
          orgId: this.options.orgId,
          holdId,
          reason: "upstream_anthropic_error",
        });
      }
      throw err;
    }
    const elapsedMs = Math.max(0, Math.round(performance.now() - startMs));
    const norm = extractUsage(response, {
      provider: "anthropic",
      elapsedMs,
      defaultRequestId: reqId,
    });
    const settlement = await settleNormalizedUsage({
      ledger: this.ledger,
      dlq: this.dlq,
      base: this.options,
      call,
      norm,
      reqId,
      holdId,
      defaultProvider: "anthropic",
    });
    return { response: response as T, settlement };
  }
}

/**
 * Metered wrapper for Google `@google/genai` (`models.generateContent`).
 */
export class MeteredGemini {
  private readonly dlq: RetryDeadLetterQueue;

  constructor(
    private readonly geminiClient: {
      models: { generateContent: (args: Record<string, unknown>) => Promise<unknown> };
    },
    private readonly ledger: TokenLedgerClient,
    private readonly options: MeteringAttributionOptions,
  ) {
    this.dlq = options.dlq ?? new RetryDeadLetterQueue();
  }

  public async generateContent<T = unknown>(
    params: Record<string, unknown> & { model: string },
    metering?: Partial<PerCallMeteringOptions>,
  ): Promise<{ response: T; settlement: IngestUsageResponse | null }> {
    const reqId = metering?.requestId ?? makeRequestId();
    const cfg = params["config"] as Record<string, unknown> | undefined;
    const maxOut =
      metering?.maxOutputTokens ??
      Number(cfg?.["maxOutputTokens"] ?? cfg?.["max_output_tokens"] ?? 2048);
    const call: PerCallMeteringOptions = {
      model: params.model,
      estimatedInputTokens: metering?.estimatedInputTokens ?? 4096,
      maxOutputTokens: maxOut,
      useHold: metering?.useHold ?? true,
      ...metering,
    };
    const holdId = await placeOptionalHold({
      ledger: this.ledger,
      base: this.options,
      call,
      reqId,
      defaultProvider: "google",
    });

    const startMs = performance.now();
    let response: unknown;
    try {
      response = await this.geminiClient.models.generateContent(params);
    } catch (err) {
      if (holdId) {
        await safeReleaseHoldViaDlq({
          ledger: this.ledger,
          dlq: this.dlq,
          orgId: this.options.orgId,
          holdId,
          reason: "upstream_gemini_error",
        });
      }
      throw err;
    }
    const elapsedMs = Math.max(0, Math.round(performance.now() - startMs));
    const norm = extractUsage(response, {
      provider: "google",
      elapsedMs,
      defaultRequestId: reqId,
    });
    const settlement = await settleNormalizedUsage({
      ledger: this.ledger,
      dlq: this.dlq,
      base: this.options,
      call,
      norm,
      reqId,
      holdId,
      defaultProvider: "google",
    });
    return { response: response as T, settlement };
  }
}
