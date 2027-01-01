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
  taxRateBps?: number;
  taxUsd?: string;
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
  isByok?: boolean;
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
  is_byok?: boolean;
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
  is_byok?: boolean;
  pricing_version_id: string;
  pricing_override_id?: string | null;
  applied_discount_bps?: number;
  volume_discount_nanos?: number;
  volume_discount_usd?: string;
  computed_cost_nanos: number;
  computed_cost_nanos_str: string;
  computed_cost_nanos_bigint: bigint;
  computed_cost_usd: string;
  upstream_cogs_nanos?: number;
  upstream_cogs_nanos_str?: string;
  upstream_cogs_usd?: string;
  gross_margin_nanos?: number;
  gross_margin_nanos_str?: string;
  gross_margin_usd?: string;
  gross_margin_bps?: number;
  journal_entry_id: string | null;
  hold_id: string | null;
}

export interface EstimateCostParams {
  model: string;
  orgId?: string;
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
  isByok?: boolean;
  asOf?: string;
}

export interface CreatePricingOverrideParams {
  orgId: string;
  effectiveFrom: string;
  model?: string;
  description?: string;
  contractDiscountBps?: number;
  inputUsdPerMtok?: string;
  outputUsdPerMtok?: string;
  cacheWriteUsdPerMtok?: string;
  cacheReadUsdPerMtok?: string;
  reasoningUsdPerMtok?: string;
  computeUsdPerHour?: string;
  requestBaseUsd?: string;
  toolCallUsd?: string;
  imageUsdPerUnit?: string;
  imageUsdPerMegapixel?: string;
  audioInputUsdPerMinute?: string;
  audioOutputUsdPerMinute?: string;
  videoUsdPerSecond?: string;
  embeddingUsdPerMtok?: string;
  batchDiscountBps?: number;
  markupBps?: number;
  byokFeeBps?: number;
  byokFlatFeeUsd?: string;
}

export interface VolumeTierSpec {
  min_spend_usd: string;
  discount_bps: number;
}

export interface CreateVolumeTiersParams {
  tiers: VolumeTierSpec[];
  effectiveFrom: string;
  periodType?: "DAILY" | "MONTHLY";
  orgId?: string;
}

export interface GetGrossMarginAnalyticsParams {
  groupBy?: "org" | "provider" | "deployment" | "model" | "project";
  orgId?: string;
  provider?: string;
  deployment?: string;
  projectId?: string;
  fromTimestamp?: string;
  toTimestamp?: string;
}

export interface CreateCheckpointsParams {
  cutoffAt?: string;
  orgId?: string;
  accountIds?: string[];
}

export interface ListCheckpointsParams {
  orgId?: string;
  accountId?: string;
  checkpointBatchId?: string;
  limit?: number;
  offset?: number;
}

export interface PointInTimeReplayPlan {
  accounts_evaluated: number;
  checkpoints_used: number;
  checkpoint_lines_skipped: number;
  delta_lines_scanned: number;
  used_pure_id_range: boolean;
}

export interface PointInTimeBalanceResponse {
  account_id: string;
  as_of: string;
  balance_nanos: number;
  balance_nanos_str: string;
  balance_nanos_bigint: bigint;
  balance_usd: string;
  replay_plan: PointInTimeReplayPlan;
}

export interface EnsurePartitionsParams {
  tableName: "ledger_lines" | "usage_events";
  referenceTime?: string;
  monthsBack?: number;
  monthsAhead?: number;
  dryRun?: boolean;
}

export interface CloseBillingPeriodParams {
  orgId: string;
  periodStart: string;
  periodEnd: string;
  dueDays?: number;
  idempotencyKey?: string;
  stripeCustomerId?: string;
  currency?: string;
  taxRateBps?: number;
}

export interface InvoiceLineItemResponse {
  id: string;
  invoice_id: string;
  org_id: string;
  provider: string;
  model: string;
  deployment: string;
  pricing_version_id: string;
  description: string;
  event_count: number;
  input_tokens: number;
  output_tokens: number;
  reasoning_tokens: number;
  cache_creation_input_tokens: number;
  cache_read_input_tokens: number;
  compute_ms: number;
  tool_calls: number;
  gross_amount_nanos: number;
  gross_amount_nanos_str: string;
  gross_amount_usd: string;
  volume_discount_nanos: number;
  volume_discount_usd: string;
  net_amount_nanos: number;
  net_amount_nanos_str: string;
  net_amount_usd: string;
  amount_cents: number;
}

export interface InvoiceResponse {
  invoice_id: string;
  invoice_number: string;
  idempotency_key: string | null;
  org_id: string;
  currency: string;
  status: "FINALIZED" | "PAID" | "VOID";
  period_start: string;
  period_end: string;
  due_at: string;
  opening_ar_nanos: number;
  opening_ar_usd: string;
  gross_usage_nanos: number;
  gross_usage_usd: string;
  volume_discount_nanos: number;
  volume_discount_usd: string;
  total_usage_nanos: number;
  total_usage_nanos_str: string;
  total_usage_usd: string;
  prepaid_applied_nanos: number;
  prepaid_applied_usd: string;
  postpaid_ar_accrued_nanos: number;
  postpaid_ar_accrued_usd: string;
  other_ar_adjustments_nanos: number;
  period_ar_payments_nanos: number;
  tax_rate_bps?: number;
  tax_nanos?: number;
  tax_nanos_str?: string;
  tax_usd?: string;
  closing_ar_nanos: number;
  closing_ar_nanos_str: string;
  closing_ar_usd: string;
  amount_due_nanos: number;
  amount_due_nanos_str: string;
  amount_due_nanos_bigint: bigint;
  amount_due_usd: string;
  amount_due_cents: number;
  ar_reconciliation_diff_nanos: number;
  line_item_count: number;
  usage_event_count: number;
  stripe_invoice_id: string | null;
  payment_journal_entry_id: string | null;
  void_reason: string | null;
  finalized_at: string;
  paid_at: string | null;
  voided_at: string | null;
  idempotent_replay?: boolean;
  line_items?: InvoiceLineItemResponse[];
  stripe_payload?: Record<string, unknown>;
}

export interface ConfigureAutoTopupParams {
  orgId: string;
  autoTopupThresholdUsd: string;
  autoTopupAmountUsd: string;
  monthlyTopupCapUsd?: string;
  cooldownSeconds?: number;
  isEnabled?: boolean;
  stripeCustomerId?: string;
  stripePaymentMethodId?: string;
  currency?: string;
}

export interface AutoTopupStatusResponse {
  org_id: string;
  configured: boolean;
  is_enabled: boolean;
  auto_topup_threshold_nanos?: number;
  auto_topup_threshold_nanos_str?: string;
  auto_topup_threshold_nanos_bigint?: bigint;
  auto_topup_threshold_usd?: string;
  auto_topup_amount_nanos?: number;
  auto_topup_amount_nanos_str?: string;
  auto_topup_amount_nanos_bigint?: bigint;
  auto_topup_amount_usd?: string;
  monthly_topup_cap_nanos?: number;
  monthly_topup_cap_nanos_str?: string;
  monthly_topup_cap_nanos_bigint?: bigint;
  monthly_topup_cap_usd?: string;
  cooldown_seconds?: number;
  cooldown_remaining_seconds?: number;
  is_in_flight?: boolean;
  active_attempt_id?: string | null;
  available_prepaid_nanos: number;
  available_prepaid_nanos_str: string;
  available_prepaid_nanos_bigint: bigint;
  available_prepaid_usd: string;
  monthly_used_nanos: number;
  monthly_used_usd: string;
  monthly_remaining_cap_nanos?: number | null;
  monthly_remaining_cap_usd?: string | null;
  stripe_customer_id?: string | null;
  stripe_payment_method_id?: string | null;
  last_failure_reason?: string | null;
}

export interface AutoTopupAttemptResponse {
  attempt_id: string;
  idempotency_key: string;
  org_id: string;
  trigger_source: string;
  trigger_reference_id: string | null;
  available_balance_nanos: number;
  threshold_nanos: number;
  requested_amount_nanos: number;
  requested_amount_nanos_str: string;
  requested_amount_nanos_bigint: bigint;
  requested_amount_usd: string;
  requested_amount_cents: number;
  currency: string;
  status: "PENDING" | "CHARGING" | "SUCCEEDED" | "FAILED" | "CANCELED";
  stripe_payment_intent_id: string | null;
  stripe_event_id: string | null;
  journal_entry_id: string | null;
  failure_code: string | null;
  failure_reason: string | null;
  created_at: string;
  updated_at: string;
  completed_at: string | null;
}

export type CreditMemoType = "PREPAID_CREDIT" | "AR_CREDIT_MEMO" | "AR_WRITEOFF";

export type CreditMemoReasonCode =
  | "SLA_BREACH"
  | "BILLING_ERROR"
  | "SERVICE_OUTAGE"
  | "GOODWILL"
  | "BAD_DEBT_WRITEOFF"
  | "DUPLICATE_CHARGE"
  | "CONTRACT_ADJUSTMENT";

export interface CreateCreditMemoParams {
  orgId: string;
  memoType: CreditMemoType;
  amountUsd: string;
  reasonCode: CreditMemoReasonCode;
  reasonDetail: string;
  idempotencyKey: string;
  taxAdjustmentUsd?: string;
  invoiceId?: string;
  referenceId?: string;
  expiresAt?: string;
  effectiveAt?: string;
}

export interface CreditMemoResponse {
  credit_memo_id: string;
  idempotency_key: string;
  org_id: string;
  memo_type: CreditMemoType;
  reason_code: CreditMemoReasonCode;
  reason_detail: string;
  operator_id: string;
  invoice_id: string | null;
  reference_id: string | null;
  amount_nanos: number;
  amount_nanos_str: string;
  amount_nanos_bigint: bigint;
  amount_usd: string;
  tax_adjustment_nanos: number;
  tax_adjustment_nanos_str: string;
  tax_adjustment_usd: string;
  total_adjustment_nanos: number;
  total_adjustment_nanos_str: string;
  total_adjustment_nanos_bigint: bigint;
  total_adjustment_usd: string;
  credit_grant_id: string | null;
  journal_entry_id: string;
  effective_at: string;
  created_at: string;
  idempotent_replay?: boolean;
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
    if (params.taxRateBps !== undefined) body["tax_rate_bps"] = params.taxRateBps;
    if (params.taxUsd !== undefined) body["tax_usd"] = params.taxUsd;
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
      is_byok: params.isByok ?? false,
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
        org_id: params.orgId,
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
        is_byok: params.isByok ?? false,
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

  public async createPricingOverride(
    params: CreatePricingOverrideParams,
  ): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = {
      model: params.model ?? "*",
      description: params.description ?? "",
      contract_discount_bps: params.contractDiscountBps ?? 0,
      effective_from: params.effectiveFrom,
    };
    if (params.inputUsdPerMtok !== undefined) body["input_usd_per_mtok"] = params.inputUsdPerMtok;
    if (params.outputUsdPerMtok !== undefined)
      body["output_usd_per_mtok"] = params.outputUsdPerMtok;
    if (params.cacheWriteUsdPerMtok !== undefined)
      body["cache_write_usd_per_mtok"] = params.cacheWriteUsdPerMtok;
    if (params.cacheReadUsdPerMtok !== undefined)
      body["cache_read_usd_per_mtok"] = params.cacheReadUsdPerMtok;
    if (params.reasoningUsdPerMtok !== undefined)
      body["reasoning_usd_per_mtok"] = params.reasoningUsdPerMtok;
    if (params.computeUsdPerHour !== undefined)
      body["compute_usd_per_hour"] = params.computeUsdPerHour;
    if (params.requestBaseUsd !== undefined) body["request_base_usd"] = params.requestBaseUsd;
    if (params.toolCallUsd !== undefined) body["tool_call_usd"] = params.toolCallUsd;
    if (params.imageUsdPerUnit !== undefined) body["image_usd_per_unit"] = params.imageUsdPerUnit;
    if (params.imageUsdPerMegapixel !== undefined)
      body["image_usd_per_megapixel"] = params.imageUsdPerMegapixel;
    if (params.audioInputUsdPerMinute !== undefined)
      body["audio_input_usd_per_minute"] = params.audioInputUsdPerMinute;
    if (params.audioOutputUsdPerMinute !== undefined)
      body["audio_output_usd_per_minute"] = params.audioOutputUsdPerMinute;
    if (params.videoUsdPerSecond !== undefined)
      body["video_usd_per_second"] = params.videoUsdPerSecond;
    if (params.embeddingUsdPerMtok !== undefined)
      body["embedding_usd_per_mtok"] = params.embeddingUsdPerMtok;
    if (params.batchDiscountBps !== undefined) body["batch_discount_bps"] = params.batchDiscountBps;
    if (params.markupBps !== undefined) body["markup_bps"] = params.markupBps;
    if (params.byokFeeBps !== undefined) body["byok_fee_bps"] = params.byokFeeBps;
    if (params.byokFlatFeeUsd !== undefined) body["byok_flat_fee_usd"] = params.byokFlatFeeUsd;
    return this.request("POST", `/v1/orgs/${encodeURIComponent(params.orgId)}/pricing-overrides`, {
      body,
    });
  }

  public async listPricingOverrides(orgId: string): Promise<Record<string, unknown>> {
    return this.request("GET", `/v1/orgs/${encodeURIComponent(orgId)}/pricing-overrides`);
  }

  public async createVolumeTiers(
    params: CreateVolumeTiersParams,
  ): Promise<Record<string, unknown>> {
    const path = params.orgId
      ? `/v1/orgs/${encodeURIComponent(params.orgId)}/volume-tiers`
      : "/v1/pricing/volume-tiers";
    return this.request("POST", path, {
      body: {
        period_type: params.periodType ?? "MONTHLY",
        tiers: params.tiers,
        effective_from: params.effectiveFrom,
      },
    });
  }

  public async listVolumeTiers(orgId?: string): Promise<Record<string, unknown>> {
    const path = orgId
      ? `/v1/orgs/${encodeURIComponent(orgId)}/volume-tiers`
      : "/v1/pricing/volume-tiers";
    return this.request("GET", path);
  }

  public async getGrossMarginAnalytics(
    params?: GetGrossMarginAnalyticsParams,
  ): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/finops/margins", {
      query: {
        group_by: params?.groupBy ?? "org",
        org_id: params?.orgId,
        provider: params?.provider,
        deployment: params?.deployment,
        project_id: params?.projectId,
        from_timestamp: params?.fromTimestamp,
        to_timestamp: params?.toTimestamp,
      },
    });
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

  public async createCheckpoints(
    params?: CreateCheckpointsParams,
  ): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = {};
    if (params?.cutoffAt !== undefined) body["cutoff_at"] = params.cutoffAt;
    if (params?.orgId !== undefined) body["org_id"] = params.orgId;
    if (params?.accountIds !== undefined) body["account_ids"] = params.accountIds;
    return this.request("POST", "/v1/ledger/checkpoints", { body });
  }

  public async listCheckpoints(
    params?: ListCheckpointsParams,
  ): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/ledger/checkpoints", {
      query: {
        org_id: params?.orgId,
        account_id: params?.accountId,
        checkpoint_batch_id: params?.checkpointBatchId,
        limit: params?.limit ?? 100,
        offset: params?.offset ?? 0,
      },
    });
  }

  public async getPointInTimeBalance(
    accountId: string,
    options?: { asOf?: string },
  ): Promise<PointInTimeBalanceResponse> {
    const raw = await this.request<Omit<PointInTimeBalanceResponse, "balance_nanos_bigint">>(
      "GET",
      `/v1/ledger/accounts/${encodeURIComponent(accountId)}/point-in-time`,
      {
        query: {
          as_of: options?.asOf,
        },
      },
    );
    return {
      ...raw,
      balance_nanos_bigint: parseNanos(raw.balance_nanos_str ?? raw.balance_nanos),
    };
  }

  public async getSchemaMigrations(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/admin/schema/migrations");
  }

  public async applySchemaMigrations(options?: {
    targetVersion?: string;
  }): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = {};
    if (options?.targetVersion !== undefined) body["target_version"] = options.targetVersion;
    return this.request("POST", "/v1/admin/schema/migrations/apply", { body });
  }

  public async listStoragePartitions(options?: {
    tableName?: "ledger_lines" | "usage_events";
  }): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/admin/storage/partitions", {
      query: { table_name: options?.tableName },
    });
  }

  public async ensureStoragePartitions(
    params: EnsurePartitionsParams,
  ): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = {
      table_name: params.tableName,
      months_back: params.monthsBack ?? 0,
      months_ahead: params.monthsAhead ?? 3,
      dry_run: params.dryRun ?? false,
    };
    if (params.referenceTime !== undefined) body["reference_time"] = params.referenceTime;
    return this.request("POST", "/v1/admin/storage/partitions/ensure", { body });
  }

  public async getAdmissionLeases(options?: {
    orgId?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/admin/admission/leases", {
      query: { org_id: options?.orgId },
    });
  }

  public async revokeAdmissionLeases(
    orgId: string,
    options?: { reason?: string; markFrozen?: boolean },
  ): Promise<Record<string, unknown>> {
    return this.request("POST", `/v1/admin/admission/leases/${encodeURIComponent(orgId)}/revoke`, {
      body: {
        reason: options?.reason ?? "admin_revoked",
        mark_frozen: options?.markFrozen ?? false,
      },
    });
  }

  public async bufferUsage(payload: IngestUsagePayload): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/usage/events/buffered", { body: payload });
  }

  public async flushUsageRollups(options?: {
    maxEvents?: number;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/admin/rollup/flush", {
      body: { max_events: options?.maxEvents ?? 10_000 },
    });
  }

  public async getRollupStats(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/admin/rollup/stats");
  }

  public async closeBillingPeriod(params: CloseBillingPeriodParams): Promise<InvoiceResponse> {
    const body: Record<string, unknown> = {
      period_start: params.periodStart,
      period_end: params.periodEnd,
      due_days: params.dueDays ?? 30,
      currency: params.currency ?? "usd",
      tax_rate_bps: params.taxRateBps ?? 0,
    };
    if (params.idempotencyKey !== undefined) body["idempotency_key"] = params.idempotencyKey;
    if (params.stripeCustomerId !== undefined) body["stripe_customer_id"] = params.stripeCustomerId;
    const raw = await this.request<Omit<InvoiceResponse, "amount_due_nanos_bigint">>(
      "POST",
      `/v1/orgs/${encodeURIComponent(params.orgId)}/invoices/close`,
      { body },
    );
    return {
      ...raw,
      amount_due_nanos_bigint: parseNanos(raw.amount_due_nanos_str ?? raw.amount_due_nanos),
    };
  }

  public async listInvoices(params?: {
    orgId?: string;
    status?: "FINALIZED" | "PAID" | "VOID";
    limit?: number;
    offset?: number;
  }): Promise<Record<string, unknown>> {
    const path = params?.orgId
      ? `/v1/orgs/${encodeURIComponent(params.orgId)}/invoices`
      : "/v1/invoices";
    return this.request("GET", path, {
      query: {
        status: params?.status,
        limit: params?.limit ?? 50,
        offset: params?.offset ?? 0,
      },
    });
  }

  public async getInvoice(invoiceId: string): Promise<InvoiceResponse> {
    const raw = await this.request<Omit<InvoiceResponse, "amount_due_nanos_bigint">>(
      "GET",
      `/v1/invoices/${encodeURIComponent(invoiceId)}`,
    );
    return {
      ...raw,
      amount_due_nanos_bigint: parseNanos(raw.amount_due_nanos_str ?? raw.amount_due_nanos),
    };
  }

  public async voidInvoice(
    invoiceId: string,
    options?: { reason?: string },
  ): Promise<InvoiceResponse> {
    const raw = await this.request<Omit<InvoiceResponse, "amount_due_nanos_bigint">>(
      "POST",
      `/v1/invoices/${encodeURIComponent(invoiceId)}/void`,
      { body: { reason: options?.reason ?? "admin_voided" } },
    );
    return {
      ...raw,
      amount_due_nanos_bigint: parseNanos(raw.amount_due_nanos_str ?? raw.amount_due_nanos),
    };
  }

  public async markInvoicePaid(
    invoiceId: string,
    options?: {
      stripeInvoiceId?: string;
      paymentJournalEntryId?: string;
      paidAt?: string;
    },
  ): Promise<InvoiceResponse> {
    const body: Record<string, unknown> = {};
    if (options?.stripeInvoiceId !== undefined)
      body["stripe_invoice_id"] = options.stripeInvoiceId;
    if (options?.paymentJournalEntryId !== undefined)
      body["payment_journal_entry_id"] = options.paymentJournalEntryId;
    if (options?.paidAt !== undefined) body["paid_at"] = options.paidAt;
    const raw = await this.request<Omit<InvoiceResponse, "amount_due_nanos_bigint">>(
      "POST",
      `/v1/invoices/${encodeURIComponent(invoiceId)}/mark-paid`,
      { body },
    );
    return {
      ...raw,
      amount_due_nanos_bigint: parseNanos(raw.amount_due_nanos_str ?? raw.amount_due_nanos),
    };
  }

  private hydrateAutoTopupStatus(raw: Record<string, unknown>): AutoTopupStatusResponse {
    const out: AutoTopupStatusResponse = {
      ...(raw as unknown as AutoTopupStatusResponse),
      available_prepaid_nanos_bigint: parseNanos(
        (raw["available_prepaid_nanos_str"] as string | undefined) ??
          (raw["available_prepaid_nanos"] as number),
      ),
    };
    if (
      raw["auto_topup_threshold_nanos_str"] !== undefined ||
      raw["auto_topup_threshold_nanos"] !== undefined
    ) {
      out.auto_topup_threshold_nanos_bigint = parseNanos(
        (raw["auto_topup_threshold_nanos_str"] as string | undefined) ??
          (raw["auto_topup_threshold_nanos"] as number),
      );
    }
    if (
      raw["auto_topup_amount_nanos_str"] !== undefined ||
      raw["auto_topup_amount_nanos"] !== undefined
    ) {
      out.auto_topup_amount_nanos_bigint = parseNanos(
        (raw["auto_topup_amount_nanos_str"] as string | undefined) ??
          (raw["auto_topup_amount_nanos"] as number),
      );
    }
    if (
      raw["monthly_topup_cap_nanos_str"] !== undefined ||
      raw["monthly_topup_cap_nanos"] !== undefined
    ) {
      out.monthly_topup_cap_nanos_bigint = parseNanos(
        (raw["monthly_topup_cap_nanos_str"] as string | undefined) ??
          (raw["monthly_topup_cap_nanos"] as number),
      );
    }
    return out;
  }

  public async configureAutoTopup(
    params: ConfigureAutoTopupParams,
  ): Promise<AutoTopupStatusResponse> {
    const body: Record<string, unknown> = {
      is_enabled: params.isEnabled ?? true,
      auto_topup_threshold_usd: params.autoTopupThresholdUsd,
      auto_topup_amount_usd: params.autoTopupAmountUsd,
      monthly_topup_cap_usd: params.monthlyTopupCapUsd ?? "0",
      cooldown_seconds: params.cooldownSeconds ?? 300,
      currency: params.currency ?? "usd",
    };
    if (params.stripeCustomerId !== undefined)
      body["stripe_customer_id"] = params.stripeCustomerId;
    if (params.stripePaymentMethodId !== undefined)
      body["stripe_payment_method_id"] = params.stripePaymentMethodId;
    const raw = await this.request<Record<string, unknown>>(
      "PUT",
      `/v1/orgs/${encodeURIComponent(params.orgId)}/auto-topup`,
      { body },
    );
    return this.hydrateAutoTopupStatus(raw);
  }

  public async getAutoTopupStatus(orgId: string): Promise<AutoTopupStatusResponse> {
    const raw = await this.request<Record<string, unknown>>(
      "GET",
      `/v1/orgs/${encodeURIComponent(orgId)}/auto-topup`,
    );
    return this.hydrateAutoTopupStatus(raw);
  }

  public async evaluateAutoTopup(
    orgId: string,
    options?: { triggerSource?: string; triggerReferenceId?: string },
  ): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = {
      trigger_source: options?.triggerSource ?? "manual_evaluate",
    };
    if (options?.triggerReferenceId !== undefined) {
      body["trigger_reference_id"] = options.triggerReferenceId;
    }
    return this.request("POST", `/v1/orgs/${encodeURIComponent(orgId)}/auto-topup/evaluate`, {
      body,
    });
  }

  public async listAutoTopupAttempts(
    orgId: string,
    options?: {
      status?: "PENDING" | "CHARGING" | "SUCCEEDED" | "FAILED" | "CANCELED";
      limit?: number;
      offset?: number;
    },
  ): Promise<{ org_id: string; attempts: AutoTopupAttemptResponse[]; limit: number; offset: number }> {
    const raw = await this.request<{
      org_id: string;
      attempts: Array<Omit<AutoTopupAttemptResponse, "requested_amount_nanos_bigint">>;
      limit: number;
      offset: number;
    }>("GET", `/v1/orgs/${encodeURIComponent(orgId)}/auto-topup/attempts`, {
      query: {
        status: options?.status,
        limit: options?.limit ?? 50,
        offset: options?.offset ?? 0,
      },
    });
    return {
      ...raw,
      attempts: raw.attempts.map((a) => ({
        ...a,
        requested_amount_nanos_bigint: parseNanos(
          a.requested_amount_nanos_str ?? a.requested_amount_nanos,
        ),
      })),
    };
  }

  public async releaseAutoTopupLock(
    orgId: string,
    options?: { reason?: string },
  ): Promise<AutoTopupStatusResponse> {
    const raw = await this.request<Record<string, unknown>>(
      "POST",
      `/v1/orgs/${encodeURIComponent(orgId)}/auto-topup/release-lock`,
      { body: { reason: options?.reason ?? "admin_released" } },
    );
    return this.hydrateAutoTopupStatus(raw);
  }

  private hydrateCreditMemo(
    raw: Omit<CreditMemoResponse, "amount_nanos_bigint" | "total_adjustment_nanos_bigint">,
  ): CreditMemoResponse {
    return {
      ...raw,
      amount_nanos_bigint: parseNanos(raw.amount_nanos_str ?? raw.amount_nanos),
      total_adjustment_nanos_bigint: parseNanos(
        raw.total_adjustment_nanos_str ?? raw.total_adjustment_nanos,
      ),
    };
  }

  public async createCreditMemo(params: CreateCreditMemoParams): Promise<CreditMemoResponse> {
    const body: Record<string, unknown> = {
      memo_type: params.memoType,
      amount_usd: params.amountUsd,
      tax_adjustment_usd: params.taxAdjustmentUsd ?? "0",
      reason_code: params.reasonCode,
      reason_detail: params.reasonDetail,
      idempotency_key: params.idempotencyKey,
    };
    if (params.invoiceId !== undefined) body["invoice_id"] = params.invoiceId;
    if (params.referenceId !== undefined) body["reference_id"] = params.referenceId;
    if (params.expiresAt !== undefined) body["expires_at"] = params.expiresAt;
    if (params.effectiveAt !== undefined) body["effective_at"] = params.effectiveAt;
    const raw = await this.request<
      Omit<CreditMemoResponse, "amount_nanos_bigint" | "total_adjustment_nanos_bigint">
    >("POST", `/v1/orgs/${encodeURIComponent(params.orgId)}/credit-memos`, { body });
    return this.hydrateCreditMemo(raw);
  }

  public async listCreditMemos(params?: {
    orgId?: string;
    memoType?: CreditMemoType;
    reasonCode?: CreditMemoReasonCode;
    limit?: number;
    offset?: number;
  }): Promise<{ credit_memos: CreditMemoResponse[]; limit: number; offset: number }> {
    const path = params?.orgId
      ? `/v1/orgs/${encodeURIComponent(params.orgId)}/credit-memos`
      : "/v1/credit-memos";
    const raw = await this.request<{
      credit_memos: Array<
        Omit<CreditMemoResponse, "amount_nanos_bigint" | "total_adjustment_nanos_bigint">
      >;
      limit: number;
      offset: number;
    }>("GET", path, {
      query: {
        memo_type: params?.memoType,
        reason_code: params?.reasonCode,
        limit: params?.limit ?? 50,
        offset: params?.offset ?? 0,
      },
    });
    return {
      ...raw,
      credit_memos: raw.credit_memos.map((m) => this.hydrateCreditMemo(m)),
    };
  }

  public async getCreditMemo(memoId: string): Promise<CreditMemoResponse> {
    const raw = await this.request<
      Omit<CreditMemoResponse, "amount_nanos_bigint" | "total_adjustment_nanos_bigint">
    >("GET", `/v1/credit-memos/${encodeURIComponent(memoId)}`);
    return this.hydrateCreditMemo(raw);
  }
}
