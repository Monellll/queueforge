/**
 * Lifecycle statuses for background jobs.
 */
export const JOB_STATUSES = {
  PENDING: "pending",
  PROCESSING: "processing",
  COMPLETED: "completed",
  DEAD_LETTER: "dead_letter",
} as const;

/**
 * Union type of valid job statuses.
 */
export type JobStatus = (typeof JOB_STATUSES)[keyof typeof JOB_STATUSES];

/**
 * Exponential backoff and retry configuration.
 */
export interface RetryPolicy {
  /** Total execution attempts allowed before dead-lettering (must be >= 1). */
  maxAttempts: number;
  /** Initial retry delay in milliseconds (must be >= 0). */
  baseDelayMs: number;
  /** Upper bound for retry delay in milliseconds (must be >= 0). */
  maxDelayMs: number;
  /** Exponential multiplier per failed attempt (defaults to `2`). */
  multiplier?: number;
  /** Bounded jitter ratio in `[0, 1]` (defaults to `0.2`). */
  jitterRatio?: number;
}

/**
 * Options accepted when enqueuing a job.
 */
export interface EnqueueOptions {
  /** Scheduling priority; higher numbers run first (defaults to `0`). */
  priority?: number;
  /** Delay in milliseconds before the job becomes eligible (defaults to `0`). */
  delayMs?: number;
  /** Explicit epoch timestamp (ms) when the job becomes eligible (overrides `delayMs`). */
  runAtMs?: number;
  /** Maximum attempts allowed for this job (defaults to `3`). */
  maxAttempts?: number;
  /** Optional per-job execution timeout in milliseconds. */
  timeoutMs?: number;
  /** Optional deduplication key across active (`pending` / `processing`) jobs. */
  idempotencyKey?: string;
}

/**
 * Persisted job record stored in the primary `jobs` table.
 */
export interface JobRecord<TPayload = unknown> {
  id: string;
  type: string;
  payload: TPayload;
  status: JobStatus;
  priority: number;
  attempts: number;
  maxAttempts: number;
  timeoutMs: number | null;
  idempotencyKey: string | null;
  availableAtMs: number;
  createdAtMs: number;
  updatedAtMs: number;
  startedAtMs: number | null;
  completedAtMs: number | null;
  lockedBy: string | null;
  lastError: string | null;
}

/**
 * Permanently failed job archived in the `dead_letter_jobs` table.
 */
export interface DeadLetterRecord<TPayload = unknown> {
  id: string;
  originalJobId: string;
  type: string;
  payload: TPayload;
  priority: number;
  attempts: number;
  maxAttempts: number;
  timeoutMs: number | null;
  lastError: string;
  failedAtMs: number;
  createdAtMs: number;
}

/**
 * Queue counts read from SQLite storage.
 */
export interface QueueStoreStats {
  pending: number;
  delayed: number;
  processing: number;
  completed: number;
  deadLetter: number;
}

/**
 * Combined queue storage counts and live worker execution metrics.
 */
export interface WorkerStats extends QueueStoreStats {
  activeJobs: number;
  processedCount: number;
  succeededCount: number;
  retriedCount: number;
  deadLetteredCount: number;
}

/**
 * Execution context passed to registered {@link JobHandler} callbacks.
 */
export interface JobContext {
  /** Signal aborted when the job exceeds its timeout or worker shuts down forcefully. */
  signal: AbortSignal;
  /** 1-indexed attempt number for the current run. */
  attempt: number;
  /** Configured maximum attempts for the job. */
  maxAttempts: number;
  /** Identifier of the worker executing this job. */
  workerId: string;
}

/**
 * Handler callback registered for a job type.
 */
export type JobHandler<TPayload = unknown, TResult = unknown> = (
  job: JobRecord<TPayload>,
  context: JobContext,
) => Promise<TResult> | TResult;

/**
 * Lifecycle events emitted by {@link QueueWorker}.
 */
export interface WorkerEventMap {
  started: { workerId: string };
  claimed: { job: JobRecord };
  completed: { job: JobRecord; result: unknown };
  retried: { job: JobRecord; error: Error; delayMs: number; nextAvailableAtMs: number };
  "dead-lettered": { job: JobRecord; deadLetter: DeadLetterRecord; error: Error };
  error: { error: Error };
  stopped: { workerId: string };
}
