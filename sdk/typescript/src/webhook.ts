/**
 * HMAC-SHA256 outbound webhook signature signer & constant-time verifier for TokenLedger alerts
 * (`X-TokenLedger-Signature: t=<unix_epoch>,v1=<hex_hmac_sha256>`).
 */

import { createHmac, timingSafeEqual } from "node:crypto";

export const TOKEN_LEDGER_SIGNATURE_HEADER = "X-TokenLedger-Signature";

export function signWebhookPayload(
  payload: string | Uint8Array,
  secret: string,
  timestampEpochSeconds?: number,
): string {
  const ts =
    timestampEpochSeconds !== undefined
      ? Math.trunc(timestampEpochSeconds)
      : Math.trunc(Date.now() / 1000);
  const rawBytes =
    typeof payload === "string" ? Buffer.from(payload, "utf-8") : Buffer.from(payload);
  const prefix = Buffer.from(`${ts}.`, "utf-8");
  const digest = createHmac("sha256", secret)
    .update(prefix)
    .update(rawBytes)
    .digest("hex");
  return `t=${ts},v1=${digest}`;
}

export interface VerifyWebhookOptions {
  toleranceSeconds?: number;
  nowEpochSeconds?: number;
}

export function verifyWebhookSignature<TPayload = Record<string, unknown>>(
  payload: string | Uint8Array,
  signatureHeader: string,
  secret: string,
  options?: VerifyWebhookOptions,
): TPayload {
  if (!signatureHeader || !signatureHeader.trim()) {
    throw new Error("Missing X-TokenLedger-Signature header.");
  }

  const parts = new Map<string, string[]>();
  for (const chunk of signatureHeader.split(",")) {
    const eqIdx = chunk.indexOf("=");
    if (eqIdx <= 0) continue;
    const k = chunk.slice(0, eqIdx).trim();
    const v = chunk.slice(eqIdx + 1).trim();
    const existing = parts.get(k) ?? [];
    existing.push(v);
    parts.set(k, existing);
  }

  const tsValues = parts.get("t");
  const sigValues = parts.get("v1");
  if (!tsValues?.length || !sigValues?.length) {
    throw new Error("Malformed X-TokenLedger-Signature header.");
  }

  const ts = Number(tsValues[0]);
  if (!Number.isInteger(ts)) {
    throw new Error("Invalid timestamp in X-TokenLedger-Signature header.");
  }

  const tolerance = options?.toleranceSeconds ?? 300;
  const now = options?.nowEpochSeconds ?? Math.trunc(Date.now() / 1000);
  if (tolerance > 0 && Math.abs(now - ts) > tolerance) {
    throw new Error("Webhook timestamp outside replay tolerance window.");
  }

  const rawBytes =
    typeof payload === "string" ? Buffer.from(payload, "utf-8") : Buffer.from(payload);
  const expectedHex = createHmac("sha256", secret)
    .update(Buffer.from(`${ts}.`, "utf-8"))
    .update(rawBytes)
    .digest("hex");
  const expectedBuf = Buffer.from(expectedHex, "utf-8");

  const matched = sigValues.some((candidate) => {
    const candBuf = Buffer.from(candidate, "utf-8");
    if (candBuf.length !== expectedBuf.length) return false;
    return timingSafeEqual(expectedBuf, candBuf);
  });

  if (!matched) {
    throw new Error("Webhook HMAC-SHA256 signature verification failed.");
  }

  const decoded =
    typeof payload === "string" ? payload : Buffer.from(payload).toString("utf-8");
  const parsed: unknown = JSON.parse(decoded);
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("Webhook JSON root must be an object.");
  }
  return parsed as TPayload;
}
