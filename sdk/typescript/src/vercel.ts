/**
 * First-class Vercel AI SDK (`ai`) Language Model Middleware (`wrapGenerate` & `wrapStream`).
 *
 * Compatible with both Vercel AI SDK v4 (`LanguageModelV1Middleware`) and v5
 * (`LanguageModelV2Middleware`) with zero runtime dependency on the `ai` package:
 *
 * ```ts
 * import { wrapLanguageModel } from "ai";
 * import { openai } from "@ai-sdk/openai";
 * import { TokenLedgerClient, createTokenLedgerMiddleware } from "@token-ledger/sdk";
 *
 * const ledger = new TokenLedgerClient({ baseUrl: process.env.LEDGER_URL, apiKey: process.env.LEDGER_API_KEY });
 * const model = wrapLanguageModel({
 *   model: openai("gpt-4.1"),
 *   middleware: createTokenLedgerMiddleware({ ledger, orgId: "org_acme", projectId: "proj_chat" }),
 * });
 * ```
 *
 * Also supports per-request multi-tenant overrides via `providerOptions: { tokenLedger: { orgId, projectId, endUserId, agentRunId } }`.
 */

import type { IngestUsageResponse, TokenLedgerClient } from "./client.js";
import { RetryDeadLetterQueue } from "./dlq.js";
import { extractUsage, type NormalizedUsage } from "./usage.js";
import {
  makeRequestId,
  placeOptionalHold,
  safeReleaseHoldViaDlq,
  settleNormalizedUsage,
  type MeteringAttributionOptions,
  type PerCallMeteringOptions,
} from "./wrappers.js";

export interface TokenLedgerMiddlewareOptions {
  ledger: TokenLedgerClient;
  orgId?: string;
  model?: string;
  provider?: string;
  deployment?: string;
  projectId?: string;
  endUserId?: string;
  agentRunId?: string;
  agentRunLimitUsd?: string;
  metadata?: Record<string, unknown>;
  useHold?: boolean;
  estimatedMaxUsd?: string;
  defaultEstimatedInputTokens?: number;
  defaultMaxOutputTokens?: number;
  dlq?: RetryDeadLetterQueue;
  specificationVersion?: "v1" | "v2";
  onSettled?: (
    settlement: IngestUsageResponse | null,
    usage: NormalizedUsage,
  ) => void | Promise<void>;
}

export interface VercelModelLike {
  modelId: string;
  provider?: string;
}

export interface VercelCallParamsLike {
  maxTokens?: number;
  maxOutputTokens?: number;
  prompt?: unknown;
  providerMetadata?: Record<string, Record<string, unknown>>;
  providerOptions?: Record<string, Record<string, unknown>>;
  [key: string]: unknown;
}

export interface VercelGenerateResultLike {
  usage?: Record<string, unknown>;
  providerMetadata?: Record<string, unknown>;
  experimental_providerMetadata?: Record<string, unknown>;
  response?: { id?: string; [key: string]: unknown };
  [key: string]: unknown;
}

export interface VercelStreamPartLike {
  type: string;
  usage?: Record<string, unknown>;
  providerMetadata?: Record<string, unknown>;
  experimental_providerMetadata?: Record<string, unknown>;
  error?: unknown;
  [key: string]: unknown;
}

export interface TokenLedgerVercelMiddleware {
  specificationVersion?: "v2";
  wrapGenerate: <TResult extends VercelGenerateResultLike>(options: {
    doGenerate: () => PromiseLike<TResult>;
    params: VercelCallParamsLike;
    model: VercelModelLike;
  }) => Promise<TResult>;
  wrapStream: <
    TPart extends VercelStreamPartLike,
    TStreamResult extends { stream: ReadableStream<TPart> },
  >(options: {
    doStream: () => PromiseLike<TStreamResult>;
    params: VercelCallParamsLike;
    model: VercelModelLike;
  }) => Promise<TStreamResult>;
}

function normalizeVercelProviderName(rawProvider?: string): string {
  if (!rawProvider) return "custom";
  const lower = rawProvider.toLowerCase();
  if (lower.startsWith("openai")) return "openai";
  if (lower.startsWith("anthropic")) return "anthropic";
  if (lower.startsWith("google") || lower.startsWith("vertex")) return "google";
  if (lower.startsWith("ollama")) return "ollama-local";
  const prefix = lower.split(".")[0];
  return prefix || lower;
}

function estimatePromptTokensFromParams(
  params: VercelCallParamsLike,
  fallback: number,
): number {
  if (!params.prompt) return fallback;
  try {
    const serialized = JSON.stringify(params.prompt);
    // Conservative ~3.5 chars/token heuristic floored by `fallback` if prompt is tiny
    const approx = Math.ceil(serialized.length / 3.5);
    return Math.max(fallback, approx);
  } catch {
    return fallback;
  }
}

interface ResolvedCallContext {
  base: MeteringAttributionOptions;
  call: PerCallMeteringOptions;
  reqId: string;
  defaultProvider: string;
}

function resolveCallContext(
  mwOpts: TokenLedgerMiddlewareOptions,
  params: VercelCallParamsLike,
  model: VercelModelLike,
): ResolvedCallContext {
  const perReq =
    params.providerOptions?.["tokenLedger"] ??
    params.providerMetadata?.["tokenLedger"] ??
    {};

  const orgId =
    (typeof perReq["orgId"] === "string" ? perReq["orgId"] : undefined) ??
    mwOpts.orgId;
  if (!orgId) {
    throw new Error(
      "TokenLedger Vercel middleware requires `orgId` either in `createTokenLedgerMiddleware({ orgId })` or per-call `providerOptions: { tokenLedger: { orgId } }`.",
    );
  }

  const defaultProvider =
    (typeof perReq["provider"] === "string" ? perReq["provider"] : undefined) ??
    mwOpts.provider ??
    normalizeVercelProviderName(model.provider);
  const resolvedModel =
    (typeof perReq["model"] === "string" ? perReq["model"] : undefined) ??
    mwOpts.model ??
    model.modelId;
  const reqId =
    (typeof perReq["requestId"] === "string"
      ? perReq["requestId"]
      : undefined) ?? makeRequestId();

  const maxOut =
    (typeof perReq["maxOutputTokens"] === "number"
      ? perReq["maxOutputTokens"]
      : undefined) ??
    params.maxOutputTokens ??
    params.maxTokens ??
    mwOpts.defaultMaxOutputTokens ??
    1024;

  const estIn =
    (typeof perReq["estimatedInputTokens"] === "number"
      ? perReq["estimatedInputTokens"]
      : undefined) ??
    estimatePromptTokensFromParams(
      params,
      mwOpts.defaultEstimatedInputTokens ?? 1024,
    );

  const useHold =
    typeof perReq["useHold"] === "boolean"
      ? perReq["useHold"]
      : (mwOpts.useHold ?? true);

  const base: MeteringAttributionOptions = {
    orgId,
    provider: defaultProvider,
    deployment:
      (typeof perReq["deployment"] === "string"
        ? perReq["deployment"]
        : undefined) ??
      mwOpts.deployment ??
      "cloud-api",
    projectId:
      (typeof perReq["projectId"] === "string"
        ? perReq["projectId"]
        : undefined) ?? mwOpts.projectId,
    endUserId:
      (typeof perReq["endUserId"] === "string"
        ? perReq["endUserId"]
        : undefined) ?? mwOpts.endUserId,
    agentRunId:
      (typeof perReq["agentRunId"] === "string"
        ? perReq["agentRunId"]
        : undefined) ?? mwOpts.agentRunId,
    agentRunLimitUsd:
      (typeof perReq["agentRunLimitUsd"] === "string"
        ? perReq["agentRunLimitUsd"]
        : undefined) ?? mwOpts.agentRunLimitUsd,
    metadata:
      (perReq["metadata"] as Record<string, unknown> | undefined) ??
      mwOpts.metadata,
    onSettled: mwOpts.onSettled,
  };

  const call: PerCallMeteringOptions = {
    model: resolvedModel,
    requestId: reqId,
    useHold,
    estimatedMaxUsd:
      (typeof perReq["estimatedMaxUsd"] === "string"
        ? perReq["estimatedMaxUsd"]
        : undefined) ?? mwOpts.estimatedMaxUsd,
    estimatedInputTokens: estIn,
    maxOutputTokens: maxOut,
  };

  return { base, call, reqId, defaultProvider };
}

export function createTokenLedgerMiddleware(
  options: TokenLedgerMiddlewareOptions,
): TokenLedgerVercelMiddleware {
  const dlq = options.dlq ?? new RetryDeadLetterQueue();
  const ledger = options.ledger;

  const middleware: TokenLedgerVercelMiddleware = {
    async wrapGenerate({ doGenerate, params, model }) {
      const ctx = resolveCallContext(options, params, model);
      const holdId = await placeOptionalHold({
        ledger,
        base: ctx.base,
        call: ctx.call,
        reqId: ctx.reqId,
        defaultProvider: ctx.defaultProvider,
      });

      const startMs = performance.now();
      let result;
      try {
        result = await doGenerate();
      } catch (err) {
        if (holdId) {
          await safeReleaseHoldViaDlq({
            ledger,
            dlq,
            orgId: ctx.base.orgId,
            holdId,
            reason: "vercel_generate_error",
          });
        }
        throw err;
      }

      const elapsedMs = Math.max(0, Math.round(performance.now() - startMs));
      const norm = extractUsage(result, {
        provider: ctx.defaultProvider,
        elapsedMs,
        defaultRequestId: ctx.reqId,
      });
      await settleNormalizedUsage({
        ledger,
        dlq,
        base: ctx.base,
        call: ctx.call,
        norm,
        reqId: ctx.reqId,
        holdId,
        defaultProvider: ctx.defaultProvider,
      });
      return result;
    },

    async wrapStream({ doStream, params, model }) {
      const ctx = resolveCallContext(options, params, model);
      const holdId = await placeOptionalHold({
        ledger,
        base: ctx.base,
        call: ctx.call,
        reqId: ctx.reqId,
        defaultProvider: ctx.defaultProvider,
      });

      const startMs = performance.now();
      let streamResult;
      try {
        streamResult = await doStream();
      } catch (err) {
        if (holdId) {
          await safeReleaseHoldViaDlq({
            ledger,
            dlq,
            orgId: ctx.base.orgId,
            holdId,
            reason: "vercel_stream_start_error",
          });
        }
        throw err;
      }

      let finishPart: VercelStreamPartLike | null = null;
      let sawErrorPart = false;
      let responseIdFromPart: string | null = null;
      let holdFinalized = false;

      const releaseOnce = async (reason: string): Promise<void> => {
        if (holdFinalized) return;
        holdFinalized = true;
        if (holdId) {
          await safeReleaseHoldViaDlq({
            ledger,
            dlq,
            orgId: ctx.base.orgId,
            holdId,
            reason,
          });
        }
      };

      const transform = new TransformStream<
        VercelStreamPartLike,
        VercelStreamPartLike
      >({
        transform(part, controller) {
          if (part.type === "response-metadata" && typeof part["id"] === "string") {
            responseIdFromPart = part["id"];
          } else if (part.type === "finish") {
            finishPart = part;
          } else if (part.type === "error") {
            sawErrorPart = true;
          }
          controller.enqueue(part);
        },
        async flush() {
          if (sawErrorPart || !finishPart) {
            await releaseOnce(
              sawErrorPart
                ? "vercel_stream_error_part"
                : "vercel_stream_incomplete",
            );
            return;
          }

          holdFinalized = true;
          const elapsedMs = Math.max(
            0,
            Math.round(performance.now() - startMs),
          );
          const norm = extractUsage(finishPart, {
            provider: ctx.defaultProvider,
            elapsedMs,
            defaultRequestId: responseIdFromPart ?? ctx.reqId,
          });
          await settleNormalizedUsage({
            ledger,
            dlq,
            base: ctx.base,
            call: ctx.call,
            norm,
            reqId: ctx.reqId,
            holdId,
            defaultProvider: ctx.defaultProvider,
          });
        },
      });

      // Pipe manually so upstream stream errors or downstream cancellations also release the hold!
      const reader = streamResult.stream.getReader();
      const writer = transform.writable.getWriter();

      void (async () => {
        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) {
              await writer.close();
              break;
            }
            await writer.write(value);
          }
        } catch (err) {
          await releaseOnce("vercel_stream_aborted_or_failed");
          try {
            await writer.abort(err);
          } catch {
            // Writer may already be closed/cancelled
          }
        }
      })();

      return {
        ...streamResult,
        stream: transform.readable,
      };
    },
  };

  if (options.specificationVersion === "v2") {
    middleware.specificationVersion = "v2";
  }
  return middleware;
}
