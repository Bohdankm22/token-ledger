/**
 * Exponential backoff retry runner and durable JSONL Dead-Letter Queue (DLQ) for guaranteed
 * at-least-once usage settlement and pre-flight hold release.
 *
 * Uses lazy dynamic imports for `node:fs/promises` and `node:path` only when `storagePath` is
 * configured, keeping the in-memory default 100% compatible with Edge / Web Worker runtimes.
 */

export type DeadLetterOperation = "ingest_usage" | "release_hold" | string;

export interface DeadLetterEntry<TPayload = Record<string, unknown>> {
  idempotencyKey: string;
  payload: TPayload;
  attempts: number;
  lastError: string;
  operation: DeadLetterOperation;
  failedAt: string;
}

export interface RetryDeadLetterQueueOptions {
  maxAttempts?: number;
  baseBackoffMs?: number;
  storagePath?: string;
}

function sleep(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function formatError(err: unknown): string {
  if (err instanceof Error) {
    return `${err.name}: ${err.message}`;
  }
  return String(err);
}

export class RetryDeadLetterQueue {
  public readonly maxAttempts: number;
  public readonly baseBackoffMs: number;
  public readonly storagePath: string | undefined;
  public deadLetters: DeadLetterEntry[] = [];
  private loadedPromise: Promise<void> | null = null;

  constructor(options?: RetryDeadLetterQueueOptions) {
    this.maxAttempts = Math.max(1, Math.trunc(options?.maxAttempts ?? 3));
    this.baseBackoffMs = Math.max(0, Math.trunc(options?.baseBackoffMs ?? 50));
    this.storagePath = options?.storagePath;
  }

  public async ensureLoaded(): Promise<void> {
    if (!this.storagePath) return;
    if (!this.loadedPromise) {
      this.loadedPromise = this.loadFromDisk();
    }
    await this.loadedPromise;
  }

  private async loadFromDisk(): Promise<void> {
    if (!this.storagePath) return;
    const fs = await import("node:fs/promises");
    try {
      const content = await fs.readFile(this.storagePath, "utf-8");
      const entries: DeadLetterEntry[] = [];
      for (const rawLine of content.split(/\r?\n/)) {
        const line = rawLine.trim();
        if (!line) continue;
        const parsed = JSON.parse(line) as Record<string, unknown>;
        entries.push({
          idempotencyKey: String(parsed["idempotencyKey"] ?? parsed["idempotency_key"] ?? ""),
          payload: (parsed["payload"] as Record<string, unknown>) ?? {},
          attempts: Number(parsed["attempts"] ?? 1),
          lastError: String(parsed["lastError"] ?? parsed["last_error"] ?? ""),
          operation: String(parsed["operation"] ?? "ingest_usage"),
          failedAt: String(parsed["failedAt"] ?? parsed["failed_at"] ?? new Date().toISOString()),
        });
      }
      this.deadLetters = entries;
    } catch (err: unknown) {
      const code = (err as { code?: string })?.code;
      if (code === "ENOENT") {
        return;
      }
      throw err;
    }
  }

  private async persistToDisk(): Promise<void> {
    if (!this.storagePath) return;
    const fs = await import("node:fs/promises");
    const path = await import("node:path");
    await fs.mkdir(path.dirname(this.storagePath), { recursive: true });
    const tmpPath = `${this.storagePath}.tmp`;
    const serialized = this.deadLetters
      .map((entry) => JSON.stringify(entry))
      .join("\n") + (this.deadLetters.length > 0 ? "\n" : "");
    await fs.writeFile(tmpPath, serialized, "utf-8");
    await fs.rename(tmpPath, this.storagePath);
  }

  public async sendWithRetry<TPayload extends Record<string, unknown>, TResult>(params: {
    idempotencyKey: string;
    payload: TPayload;
    sender: (payload: TPayload) => Promise<TResult>;
    operation?: DeadLetterOperation;
  }): Promise<TResult | null> {
    await this.ensureLoaded();
    const operation = params.operation ?? "ingest_usage";
    let lastError = "";

    for (let attempt = 1; attempt <= this.maxAttempts; attempt++) {
      try {
        return await params.sender(params.payload);
      } catch (err: unknown) {
        lastError = formatError(err);
        if (attempt < this.maxAttempts) {
          const delay = this.baseBackoffMs * 2 ** (attempt - 1);
          await sleep(delay);
        }
      }
    }

    this.deadLetters.push({
      idempotencyKey: params.idempotencyKey,
      payload: params.payload,
      attempts: this.maxAttempts,
      lastError,
      operation,
      failedAt: new Date().toISOString(),
    });
    await this.persistToDisk();
    return null;
  }

  public async replayAll(params: {
    sender: (payload: Record<string, unknown>) => Promise<unknown>;
    releaseSender?: (payload: Record<string, unknown>) => Promise<unknown>;
  }): Promise<number> {
    await this.ensureLoaded();
    const remaining: DeadLetterEntry[] = [];
    let drained = 0;

    for (const entry of this.deadLetters) {
      const target =
        entry.operation === "release_hold" && params.releaseSender
          ? params.releaseSender
          : params.sender;
      try {
        await target(entry.payload);
        drained += 1;
      } catch (err: unknown) {
        entry.attempts += 1;
        entry.lastError = formatError(err);
        remaining.push(entry);
      }
    }

    this.deadLetters = remaining;
    await this.persistToDisk();
    return drained;
  }
}
