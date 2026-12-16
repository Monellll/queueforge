import type { RetryPolicy } from "./types.ts";

/**
 * Subset of {@link RetryPolicy} required to compute exponential backoff delay.
 */
export type BackoffPolicy = Pick<
  RetryPolicy,
  "baseDelayMs" | "maxDelayMs" | "multiplier" | "jitterRatio"
>;

/**
 * Computes exponential backoff delay in milliseconds with ceiling cap and bounded jitter.
 *
 * Delay formula before jitter: `min(maxDelayMs, baseDelayMs * multiplier^(attempt - 1))`.
 * When `jitterRatio > 0`, the returned delay lies within `[capped * (1 - jitterRatio), capped]`,
 * ensuring delays never exceed `maxDelayMs`.
 */
export function calculateBackoffMs(
  attempt: number,
  policy: BackoffPolicy,
  random: () => number = Math.random,
): number {
  if (!Number.isInteger(attempt) || attempt < 1) {
    throw new RangeError("attempt must be a positive integer (>= 1)");
  }
  if (!Number.isFinite(policy.baseDelayMs) || policy.baseDelayMs < 0) {
    throw new RangeError("baseDelayMs must be a non-negative finite number");
  }
  if (!Number.isFinite(policy.maxDelayMs) || policy.maxDelayMs < 0) {
    throw new RangeError("maxDelayMs must be a non-negative finite number");
  }

  const multiplier = policy.multiplier ?? 2;
  if (!Number.isFinite(multiplier) || multiplier < 1) {
    throw new RangeError("multiplier must be a finite number >= 1");
  }

  const jitterRatio = policy.jitterRatio ?? 0.2;
  if (!Number.isFinite(jitterRatio) || jitterRatio < 0 || jitterRatio > 1) {
    throw new RangeError("jitterRatio must be within [0, 1]");
  }

  const exponential = policy.baseDelayMs * Math.pow(multiplier, attempt - 1);
  const capped = Math.min(policy.maxDelayMs, exponential);

  if (jitterRatio === 0 || capped === 0) {
    return Math.round(capped);
  }

  const sample = Math.min(1, Math.max(0, random()));
  const minDelay = capped * (1 - jitterRatio);
  const jittered = minDelay + (capped - minDelay) * sample;

  return Math.max(0, Math.round(jittered));
}
