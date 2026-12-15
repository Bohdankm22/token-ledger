/**
 * Zero-dependency exact `BigInt` nanodollar arithmetic (`1 USD = 1,000,000,000 nanodollars`).
 *
 * JavaScript `number` is an IEEE-754 double whose integer precision silently degrades above
 * `Number.MAX_SAFE_INTEGER` (`9,007,199,254,740,991` nanos ≈ `$9,007,199.25`). All monetary
 * conversions in `@token-ledger/sdk` operate strictly on `bigint` and decimal `string` values.
 */

export const NANO_PER_USD = 1_000_000_000n;
export const NANO_PER_CENT = 10_000_000n;

const DECIMAL_RE = /^([+-])?(?:(\d+)(?:\.(\d*))?|\.(\d+))$/;

/**
 * Parse an exact USD decimal string (e.g. `"25.50"`, `"0.000000313"`) into `bigint` nanodollars
 * using deterministic half-up rounding beyond 9 decimal places. Rejects `number` inputs.
 */
export function usdToNanos(usd: string, options?: { allowNegative?: boolean }): bigint {
  if (typeof usd !== "string") {
    throw new TypeError(
      `usdToNanos requires a decimal string to preserve nanodollar precision; received ${typeof usd}.`,
    );
  }
  const trimmed = usd.trim();
  const match = DECIMAL_RE.exec(trimmed);
  if (!match) {
    throw new RangeError(`Invalid USD decimal string: ${JSON.stringify(usd)}`);
  }

  const signStr = match[1] ?? "+";
  const isNegative = signStr === "-";
  const wholePart = match[2] ?? "0";
  const fracRaw = (match[3] ?? match[4] ?? "");

  const paddedFrac = fracRaw.padEnd(10, "0");
  const firstNine = paddedFrac.slice(0, 9);
  const tenthDigit = Number(paddedFrac.charCodeAt(9) - 48);

  let magnitude = BigInt(wholePart) * NANO_PER_USD + BigInt(firstNine);
  if (tenthDigit >= 5) {
    magnitude += 1n;
  }

  const signed = isNegative && magnitude > 0n ? -magnitude : magnitude;
  if (signed < 0n && !options?.allowNegative) {
    throw new RangeError(`USD amount cannot be negative: ${JSON.stringify(usd)}`);
  }
  return signed;
}

/**
 * Format `bigint` (or integer string) nanodollars into a fixed-decimal USD string (`decimals` 0..9)
 * using pure `BigInt` half-up rounding with zero floating-point conversion.
 */
export function nanosToUsdString(nanos: bigint | string, decimals = 6): string {
  if (!Number.isInteger(decimals) || decimals < 0 || decimals > 9) {
    throw new RangeError(`decimals must be an integer between 0 and 9; received ${decimals}`);
  }
  const value = typeof nanos === "bigint" ? nanos : parseNanos(nanos);
  const isNegative = value < 0n;
  const abs = isNegative ? -value : value;

  const scaleDiff = 9 - decimals;
  const divisor = 10n ** BigInt(scaleDiff);
  const half = divisor / 2n;
  const roundedUnits = scaleDiff === 0 ? abs : (abs + half) / divisor;

  const unitPerUsd = 10n ** BigInt(decimals);
  const whole = roundedUnits / unitPerUsd;
  const signPrefix = isNegative && roundedUnits > 0n ? "-" : "";

  if (decimals === 0) {
    return `${signPrefix}${whole.toString()}`;
  }
  const frac = (roundedUnits % unitPerUsd).toString().padStart(decimals, "0");
  return `${signPrefix}${whole.toString()}.${frac}`;
}

/**
 * Safely parse a `*_nanos_str` string, `bigint`, or safe integer `number` into a `bigint`.
 * Throws `TypeError` / `RangeError` on floating-point or unsafe `number` inputs.
 */
export function parseNanos(value: bigint | string | number): bigint {
  if (typeof value === "bigint") {
    return value;
  }
  if (typeof value === "string") {
    const clean = value.trim();
    if (!/^[+-]?\d+$/.test(clean)) {
      throw new RangeError(`Invalid integer nanodollar string: ${JSON.stringify(value)}`);
    }
    return BigInt(clean);
  }
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value)) {
      throw new RangeError(
        `Unsafe or non-integer JS number for nanodollars (${value}); use string (*_nanos_str) or bigint.`,
      );
    }
    return BigInt(value);
  }
  throw new TypeError(`Unsupported nanodollar type: ${typeof value}`);
}
