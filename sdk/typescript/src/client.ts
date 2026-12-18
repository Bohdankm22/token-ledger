/**
 * Zero-dependency, `BigInt`-safe TypeScript HTTP client for the TokenLedger API.
 */

import { parseNanos } from "./money.js";

export class TokenLedgerApiError extends Error {
  public readonly statusCode: number;
  public readonly errorCode: string;
  public readonly detail: string;

  constructor(params: { statusCode: number; errorCode: string; detail: string }) {
    super(`TokenLedger API error (${params.statusCode} ${params.errorCode}): ${params.detail}`);
    this.name = "TokenLedgerApiError";
    this.statusCode = params.statusCode;
    this.errorCode = params.errorCode;
    this.detail = params.detail;
  }
}

export interface TokenLedgerClientOptions {
  baseUrl?: string;
  apiKey?: string;
  fetchImpl?: typeof fetch;
  defaultHeaders?: Record<string, string>;
}

export interface CreateOrgParams {
  orgId: string;
  name: string;
  spendLimitUsd?: string;
  postpaidCreditLimitUsd?: string;
  lowBalanceThresholdUsd?: string;
  softAlertThresholdBps?: number;
}

export interface GrantCreditsParams {
  orgId: string;
  amountUsd: string;
  grantType?: "PREPAID" | "PROMOTIONAL";
  expiresAt?: string;
  idempotencyKey?: string;
  referenceId?: string;
}

export interface CreateProjectParams {
  orgId: string;
  projectId: string;
  name: string;
  spendLimitUsd?: string;
  defaultAgentRunLimitUsd?: string;
  metadata?: Record<string, unknown>;
}

export interface CreateBudgetPolicyParams {
  orgId: string;
  name: string;
  periodType: "HOURLY" | "DAILY" | "WEEKLY" | "MONTHLY";
  windowMode?: "CALENDAR_UTC" | "ROLLING";
  projectId?: string;
  policyId?: string;
  maxSpendUsd?: string;
  maxTokens?: number;
  maxRequests?: number;
  isEnabled?: boolean;
}

export interface CreateWebhookEndpointParams {
  url: string;
  orgId?: string;
  events?: string[];
  description?: string;
  signingSecret?: string;
}

export interface PlaceHoldParams {
  orgId: string;
  model: string;
  idempotencyKey: string;
  estimatedMaxUsd?: string;
  estimatedInputTokens?: number;
  maxOutputTokens?: number;
  estimatedReasoningTokens?: number;
  estimatedComputeMs?: number;
  estimatedImageCount?: number;
  estimatedImageKilopixels?: number;
  estimatedImageMegapixels?: string;
  estimatedAudioInputMs?: number;
  estimatedAudioOutputMs?: number;
  estimatedVideoMs?: number;
  estimatedEmbeddingTokens?: number;
  toolCalls?: number;
  isBatch?: boolean;
  provider?: string;
  deployment?: string;
  projectId?: string;
  endUserId?: string;
  agentRunId?: string;
  agentRunLimitUsd?: string;
  metadata?: Record<string, unknown>;
  ttlSeconds?: number;
}

export interface HoldResponse {
  hold_id: string;
  org_id: string;
  project_id: string | null;
  end_user_id: string | null;
  agent_run_id: string | null;
  agent_run_limit_nanos: number;
  estimated_tokens: number;
  metadata: Record<string, unknown> | null;
  model: string;
  provider: string;
  deployment: string | null;
  status: string;
  held_nanos: number;
  held_nanos_str: string;
  held_nanos_bigint: bigint;
  held_prepaid_nanos: number;
  held_postpaid_nanos: number;
  held_usd: string;
  expires_at: string;
  hold_journal_id: string | null;
}

export interface IngestUsagePayload {
  org_id: string;
  idempotency_key: string;
  request_id: string;
  model: string;
  provider?: string;
  deployment?: string;
  project_id?: string;
  end_user_id?: string;
  agent_run_id?: string;
  agent_run_limit_usd?: string;
  metadata?: Record<string, unknown>;
  input_tokens?: number;
  output_tokens?: number;
  reasoning_tokens?: number;
  cache_creation_input_tokens?: number;
  cache_read_input_tokens?: number;
  compute_ms?: number;
  tool_calls?: number;
  image_count?: number;
  image_kilopixels?: number;
  image_megapixels?: string;
  audio_input_ms?: number;
  audio_output_ms?: number;
  video_ms?: number;
  embedding_tokens?: number;
  is_batch?: boolean;
  hold_id?: string | null;
  event_timestamp?: string;
}

export interface IngestUsageResponse {
  event_id: string;
  idempotent_replay: boolean;
  org_id: string;
  project_id: string | null;
  end_user_id: string | null;
  agent_run_id: string | null;
  metadata: Record<string, unknown> | null;
  model: string;
  provider: string;
  deployment: string;
  pricing_version_id: string;
  computed_cost_nanos: number;
  computed_cost_nanos_str: string;
  computed_cost_nanos_bigint: bigint;
  computed_cost_usd: string;
  journal_entry_id: string | null;
  hold_id: string | null;
}

export interface EstimateCostParams {
  model: string;
  inputTokens?: number;
  outputTokens?: number;
  reasoningTokens?: number;
  cacheCreationInputTokens?: number;
  cacheReadInputTokens?: number;
  computeMs?: number;
  toolCalls?: number;
  imageCount?: number;
  imageKilopixels?: number;
  imageMegapixels?: string;
  audioInputMs?: number;
  audioOutputMs?: number;
  videoMs?: number;
  embeddingTokens?: number;
  isBatch?: boolean;
  asOf?: string;
}

export class TokenLedgerClient {
  public readonly baseUrl: string;
  private readonly apiKey: string | undefined;
  private readonly fetchImpl: typeof fetch;
  private readonly defaultHeaders: Record<string, string>;

  constructor(options?: TokenLedgerClientOptions) {
    const rawUrl = options?.baseUrl ?? "http://localhost:8000";
    this.baseUrl = rawUrl.replace(/\/+$/, "");
    this.apiKey = options?.apiKey;
    this.fetchImpl = options?.fetchImpl ?? globalThis.fetch.bind(globalThis);
    this.defaultHeaders = { ...(options?.defaultHeaders ?? {}) };
  }

  private buildHeaders(hasJsonBody: boolean): Record<string, string> {
    const headers: Record<string, string> = {
      Accept: "application/json",
      ...this.defaultHeaders,
    };
    if (hasJsonBody) {
      headers["Content-Type"] = "application/json";
    }
    if (this.apiKey) {
      headers["X-API-Key"] = this.apiKey;
      headers["Authorization"] = `Bearer ${this.apiKey}`;
    }
    return headers;
  }

  private async request<T>(
    method: string,
    path: string,
    options?: {
      query?: Record<string, string | number | boolean | undefined>;
      body?: unknown;
    },
  ): Promise<T> {
    const url = new URL(`${this.baseUrl}${path}`);
    if (options?.query) {
      for (const [k, v] of Object.entries(options.query)) {
        if (v !== undefined) {
          url.searchParams.set(k, String(v));
        }
      }
    }

    const hasBody = options?.body !== undefined;
    const response = await this.fetchImpl(url.toString(), {
      method,
      headers: this.buildHeaders(hasBody),
      body: hasBody ? JSON.stringify(options.body) : undefined,
    });

    const text = await response.text();
    let parsed: unknown = null;
    if (text.length > 0) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = null;
      }
    }

    if (!response.ok) {
      const errObj =
        parsed !== null && typeof parsed === "object"
          ? (parsed as Record<string, unknown>)
          : null;
      const errorCode =
        typeof errObj?.["error"] === "string"
          ? errObj["error"]
          : `http_${response.status}`;
      const detail =
        typeof errObj?.["detail"] === "string"
          ? errObj["detail"]
          : text || response.statusText;
      throw new TokenLedgerApiError({
        statusCode: response.status,
        errorCode,
        detail,
      });
    }

    return parsed as T;
  }

  public async whoami(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/auth/whoami");
  }

  public async createOrg(params: CreateOrgParams): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/orgs", {
      body: {
        org_id: params.orgId,
        name: params.name,
        spend_limit_usd: params.spendLimitUsd ?? "0",
        postpaid_credit_limit_usd: params.postpaidCreditLimitUsd ?? "0",
        low_balance_threshold_usd: params.lowBalanceThresholdUsd ?? "0",
        soft_alert_threshold_bps: params.softAlertThresholdBps ?? 8000,
      },
    });
  }

  public async getOrgSummary(orgId: string): Promise<
    Record<string, unknown> & {
      prepaid_credits_bigint: bigint;
      held_credits_bigint: bigint;
      available_to_spend_bigint: bigint;
    }
  > {
    const raw = await this.request<Record<string, unknown>>(
      "GET",
      `/v1/orgs/${encodeURIComponent(orgId)}/summary`,
    );
    return {
      ...raw,
      prepaid_credits_bigint: parseNanos(
        (raw["prepaid_credits_nanos_str"] as string | undefined) ??
          (raw["prepaid_credits_nanos"] as number),
      ),
      held_credits_bigint: parseNanos(
        (raw["held_credits_nanos_str"] as string | undefined) ??
          (raw["held_credits_nanos"] as number),
      ),
      available_to_spend_bigint: parseNanos(
        (raw["available_to_spend_nanos_str"] as string | undefined) ??
          (raw["available_to_spend_nanos"] as number),
      ),
    };
  }

  public async grantCredits(params: GrantCreditsParams): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = {
      amount_usd: params.amountUsd,
      grant_type: params.grantType ?? "PREPAID",
    };
    if (params.expiresAt !== undefined) body["expires_at"] = params.expiresAt;
    if (params.idempotencyKey !== undefined) body["idempotency_key"] = params.idempotencyKey;
    if (params.referenceId !== undefined) body["reference_id"] = params.referenceId;
    return this.request("POST", `/v1/orgs/${encodeURIComponent(params.orgId)}/credits`, { body });
  }

  public async createProject(params: CreateProjectParams): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = {
      project_id: params.projectId,
      name: params.name,
      spend_limit_usd: params.spendLimitUsd ?? "0",
      default_agent_run_limit_usd: params.defaultAgentRunLimitUsd ?? "0",
    };
    if (params.metadata !== undefined) body["metadata"] = params.metadata;
    return this.request("POST", `/v1/orgs/${encodeURIComponent(params.orgId)}/projects`, { body });
  }

  public async listProjects(orgId: string): Promise<Record<string, unknown>> {
    return this.request("GET", `/v1/orgs/${encodeURIComponent(orgId)}/projects`);
  }

  public async createBudgetPolicy(
    params: CreateBudgetPolicyParams,
  ): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = {
      name: params.name,
      period_type: params.periodType,
      window_mode: params.windowMode ?? "CALENDAR_UTC",
      max_spend_usd: params.maxSpendUsd ?? "0",
      max_tokens: params.maxTokens ?? 0,
      max_requests: params.maxRequests ?? 0,
      is_enabled: params.isEnabled ?? true,
    };
    if (params.projectId !== undefined) body["project_id"] = params.projectId;
    if (params.policyId !== undefined) body["policy_id"] = params.policyId;
    return this.request("POST", `/v1/orgs/${encodeURIComponent(params.orgId)}/budgets`, { body });
  }

  public async listBudgetPolicies(params: {
    orgId: string;
    projectId?: string;
    asOf?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("GET", `/v1/orgs/${encodeURIComponent(params.orgId)}/budgets`, {
      query: {
        project_id: params.projectId,
        as_of: params.asOf,
      },
    });
  }

  public async createWebhookEndpoint(
    params: CreateWebhookEndpointParams,
  ): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = {
      url: params.url,
      description: params.description ?? "",
    };
    if (params.events !== undefined) body["events"] = params.events;
    if (params.signingSecret !== undefined) body["signing_secret"] = params.signingSecret;
    const path = params.orgId
      ? `/v1/orgs/${encodeURIComponent(params.orgId)}/webhooks`
      : "/v1/webhooks/endpoints";
    return this.request("POST", path, { body });
  }

  public async listWebhookDeliveries(params?: {
    orgId?: string;
    endpointId?: string;
    eventType?: string;
    status?: string;
    limit?: number;
  }): Promise<Record<string, unknown>> {
    const path = params?.orgId
      ? `/v1/orgs/${encodeURIComponent(params.orgId)}/webhooks/deliveries`
      : "/v1/webhooks/deliveries";
    return this.request("GET", path, {
      query: {
        endpoint_id: params?.endpointId,
        event_type: params?.eventType,
        status: params?.status,
        limit: params?.limit ?? 50,
      },
    });
  }

  public async placeHold(params: PlaceHoldParams): Promise<HoldResponse> {
    const body: Record<string, unknown> = {
      org_id: params.orgId,
      model: params.model,
      estimated_input_tokens: params.estimatedInputTokens ?? 0,
      max_output_tokens: params.maxOutputTokens ?? 0,
      estimated_reasoning_tokens: params.estimatedReasoningTokens ?? 0,
      estimated_compute_ms: params.estimatedComputeMs ?? 0,
      estimated_image_count: params.estimatedImageCount ?? 0,
      estimated_image_kilopixels: params.estimatedImageKilopixels ?? 0,
      estimated_audio_input_ms: params.estimatedAudioInputMs ?? 0,
      estimated_audio_output_ms: params.estimatedAudioOutputMs ?? 0,
      estimated_video_ms: params.estimatedVideoMs ?? 0,
      estimated_embedding_tokens: params.estimatedEmbeddingTokens ?? 0,
      tool_calls: params.toolCalls ?? 0,
      is_batch: params.isBatch ?? false,
      idempotency_key: params.idempotencyKey,
    };
    if (params.estimatedImageMegapixels !== undefined)
      body["estimated_image_megapixels"] = params.estimatedImageMegapixels;
    if (params.estimatedMaxUsd !== undefined) body["estimated_max_usd"] = params.estimatedMaxUsd;
    if (params.provider !== undefined) body["provider"] = params.provider;
    if (params.deployment !== undefined) body["deployment"] = params.deployment;
    if (params.projectId !== undefined) body["project_id"] = params.projectId;
    if (params.endUserId !== undefined) body["end_user_id"] = params.endUserId;
    if (params.agentRunId !== undefined) body["agent_run_id"] = params.agentRunId;
    if (params.agentRunLimitUsd !== undefined)
      body["agent_run_limit_usd"] = params.agentRunLimitUsd;
    if (params.metadata !== undefined) body["metadata"] = params.metadata;
    if (params.ttlSeconds !== undefined) body["ttl_seconds"] = params.ttlSeconds;

    const raw = await this.request<Omit<HoldResponse, "held_nanos_bigint">>("POST", "/v1/holds", {
      body,
    });
    return {
      ...raw,
      held_nanos_bigint: parseNanos(raw.held_nanos_str ?? raw.held_nanos),
    };
  }

  public async releaseHold(
    holdId: string,
    options?: { reason?: string; orgId?: string },
  ): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = {
      reason: options?.reason ?? "client_released",
    };
    if (options?.orgId !== undefined) body["org_id"] = options.orgId;
    return this.request("POST", `/v1/holds/${encodeURIComponent(holdId)}/release`, { body });
  }

  public async estimateCost(params: EstimateCostParams): Promise<
    Record<string, unknown> & { estimated_cost_nanos_bigint: bigint }
  > {
    const raw = await this.request<Record<string, unknown>>("POST", "/v1/pricing/estimate", {
      body: {
        model: params.model,
        input_tokens: params.inputTokens ?? 0,
        output_tokens: params.outputTokens ?? 0,
        reasoning_tokens: params.reasoningTokens ?? 0,
        cache_creation_input_tokens: params.cacheCreationInputTokens ?? 0,
        cache_read_input_tokens: params.cacheReadInputTokens ?? 0,
        compute_ms: params.computeMs ?? 0,
        tool_calls: params.toolCalls ?? 0,
        image_count: params.imageCount ?? 0,
        image_kilopixels: params.imageKilopixels ?? 0,
        image_megapixels: params.imageMegapixels,
        audio_input_ms: params.audioInputMs ?? 0,
        audio_output_ms: params.audioOutputMs ?? 0,
        video_ms: params.videoMs ?? 0,
        embedding_tokens: params.embeddingTokens ?? 0,
        is_batch: params.isBatch ?? false,
        as_of: params.asOf,
      },
    });
    return {
      ...raw,
      estimated_cost_nanos_bigint: parseNanos(
        (raw["estimated_cost_nanos_str"] as string | undefined) ??
          (raw["estimated_cost_nanos"] as number),
      ),
    };
  }

  public async ingestUsage(payload: IngestUsagePayload): Promise<IngestUsageResponse> {
    const raw = await this.request<Omit<IngestUsageResponse, "computed_cost_nanos_bigint">>(
      "POST",
      "/v1/usage/events",
      { body: payload },
    );
    return {
      ...raw,
      computed_cost_nanos_bigint: parseNanos(
        raw.computed_cost_nanos_str ?? raw.computed_cost_nanos,
      ),
    };
  }

  public async getUsageSummary(params?: {
    orgId?: string;
    projectId?: string;
    endUserId?: string;
    agentRunId?: string;
    groupBy?: "model" | "project" | "end_user" | "agent_run";
  }): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/usage/summary", {
      query: {
        org_id: params?.orgId,
        project_id: params?.projectId,
        end_user_id: params?.endUserId,
        agent_run_id: params?.agentRunId,
        group_by: params?.groupBy ?? "model",
      },
    });
  }
}
