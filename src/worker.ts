import { randomUUID } from "node:crypto";
import { EventEmitter } from "node:events";
import { calculateBackoffMs } from "./backoff.ts";
import type { SqliteJobStore } from "./storage.ts";
import type {
  JobContext,
  JobHandler,
  JobRecord,
  RetryPolicy,
  WorkerEventMap,
  WorkerStats,
} from "./types.ts";

/**
 * Error raised when a job exceeds its configured execution timeout.
 */
export class JobTimeoutError extends Error {
  readonly jobId: string;
  readonly timeoutMs: number;

  constructor(jobId: string, timeoutMs: number) {
    super(`Job "${jobId}" timed out after ${timeoutMs}ms`);
    this.name = "JobTimeoutError";
    this.jobId = jobId;
    this.timeoutMs = timeoutMs;
  }
}

/**
 * Configuration options for {@link QueueWorker}.
 */
export interface QueueWorkerOptions {
  /** Backing {@link SqliteJobStore} instance. */
  store: SqliteJobStore;
  /** Unique identifier assigned to locks claimed by this worker. */
  workerId?: string;
  /** Maximum concurrent jobs processed in parallel (defaults to `4`). */
  concurrency?: number;
  /** Polling interval in ms when idle (defaults to `25`). */
  pollIntervalMs?: number;
  /** Default execution timeout applied if a job has no explicit `timeoutMs`. */
  defaultTimeoutMs?: number;
  /** Optional list of job types this worker claims (defaults to all types). */
  types?: readonly string[];
  /** Default retry policy applied when failures occur. */
  retryPolicy?: Partial<RetryPolicy>;
  /** Injectable clock source returning epoch ms (defaults to `Date.now`). */
  now?: () => number;
  /** Injectable PRNG in `[0, 1]` used for backoff jitter. */
  random?: () => number;
}

/**
 * Concurrent background worker polling {@link SqliteJobStore} with bounded concurrency,
 * cooperative `AbortController` timeouts, exponential backoff retries, DLQ routing,
 * and graceful shutdown.
 */
export class QueueWorker {
  readonly workerId: string;

  private readonly store: SqliteJobStore;
  private readonly concurrency: number;
  private readonly pollIntervalMs: number;
  private readonly defaultTimeoutMs: number | null;
  private readonly types: readonly string[] | undefined;
  private readonly retryPolicy: RetryPolicy;
  private readonly now: () => number;
  private readonly random: () => number;

  private readonly handlers = new Map<string, JobHandler<unknown, unknown>>();
  private readonly activePromises = new Set<Promise<void>>();
  private readonly emitter = new EventEmitter();

  private pollTimer: ReturnType<typeof setTimeout> | null = null;
  private running = false;
  private stopping = false;
  private stopPromise: Promise<void> | null = null;

  private processedCount = 0;
  private succeededCount = 0;
  private retriedCount = 0;
  private deadLetteredCount = 0;

  constructor(options: QueueWorkerOptions) {
    const concurrency = options.concurrency ?? 4;
    const pollIntervalMs = options.pollIntervalMs ?? 25;

    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new RangeError("concurrency must be a positive integer (>= 1)");
    }
    if (!Number.isInteger(pollIntervalMs) || pollIntervalMs < 1) {
      throw new RangeError("pollIntervalMs must be a positive integer (>= 1)");
    }
    if (
      options.defaultTimeoutMs !== undefined &&
      (!Number.isInteger(options.defaultTimeoutMs) || options.defaultTimeoutMs < 1)
    ) {
      throw new RangeError("defaultTimeoutMs must be a positive integer (>= 1)");
    }

    this.store = options.store;
    this.workerId = options.workerId ?? `worker-${randomUUID().slice(0, 8)}`;
    this.concurrency = concurrency;
    this.pollIntervalMs = pollIntervalMs;
    this.defaultTimeoutMs = options.defaultTimeoutMs ?? null;
    this.types = options.types;
    this.now = options.now ?? (() => Date.now());
    this.random = options.random ?? Math.random;

    this.retryPolicy = {
      maxAttempts: options.retryPolicy?.maxAttempts ?? 3,
      baseDelayMs: options.retryPolicy?.baseDelayMs ?? 100,
      maxDelayMs: options.retryPolicy?.maxDelayMs ?? 30_000,
      multiplier: options.retryPolicy?.multiplier ?? 2,
      jitterRatio: options.retryPolicy?.jitterRatio ?? 0.2,
    };
  }

  /**
   * Registers a typed handler for jobs of `type`.
   */
  register<TPayload = unknown, TResult = unknown>(
    type: string,
    handler: JobHandler<TPayload, TResult>,
  ): this {
    if (typeof type !== "string" || type.trim().length === 0) {
      throw new TypeError("Job type must be a non-empty string");
    }
    this.handlers.set(type.trim(), handler as JobHandler<unknown, unknown>);
    return this;
  }

  /**
   * Subscribes to a worker lifecycle event.
   */
  on<K extends keyof WorkerEventMap>(
    event: K,
    listener: (payload: WorkerEventMap[K]) => void,
  ): this {
    this.emitter.on(event, listener);
    return this;
  }

  /**
   * Subscribes once to a worker lifecycle event.
   */
  once<K extends keyof WorkerEventMap>(
    event: K,
    listener: (payload: WorkerEventMap[K]) => void,
  ): this {
    this.emitter.once(event, listener);
    return this;
  }

  /**
   * Unsubscribes a listener from a worker lifecycle event.
   */
  off<K extends keyof WorkerEventMap>(
    event: K,
    listener: (payload: WorkerEventMap[K]) => void,
  ): this {
    this.emitter.off(event, listener);
    return this;
  }

  private emitEvent<K extends keyof WorkerEventMap>(event: K, payload: WorkerEventMap[K]): void {
    this.emitter.emit(event, payload);
  }

  /**
   * Starts polling and executing jobs up to configured `concurrency`.
   */
  start(): void {
    if (this.running || this.stopping) {
      return;
    }
    this.running = true;
    this.emitEvent("started", { workerId: this.workerId });
    this.drainAndSchedule();
  }

  /**
   * Gracefully stops claiming new jobs and waits for all active in-flight jobs to complete.
   */
  async stop(): Promise<void> {
    if (this.stopPromise !== null) {
      return this.stopPromise;
    }
    if (!this.running && this.activePromises.size === 0) {
      return;
    }

    this.stopping = true;
    this.running = false;
    if (this.pollTimer !== null) {
      clearTimeout(this.pollTimer);
      this.pollTimer = null;
    }

    this.stopPromise = (async () => {
      while (this.activePromises.size > 0) {
        await Promise.allSettled([...this.activePromises]);
      }
      this.stopping = false;
      this.stopPromise = null;
      this.emitEvent("stopped", { workerId: this.workerId });
    })();

    return this.stopPromise;
  }

  /**
   * Claims and executes at most one ready job right now; returns `true` if a job ran.
   */
  async processOnce(): Promise<boolean> {
    const job = this.store.claimNext(this.workerId, {
      types: this.types,
      nowMs: this.now(),
    });
    if (!job) {
      return false;
    }
    await this.executeClaimedJob(job);
    return true;
  }

  /**
   * Waits until there are no active jobs and no immediately ready pending jobs.
   */
  async waitForIdle(timeoutMs: number = 5_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;

    while (Date.now() <= deadline) {
      const stats = this.store.getStats(this.now());
      const readyCount = Math.max(0, stats.pending - stats.delayed);
      if (this.activePromises.size === 0 && stats.processing === 0 && readyCount === 0) {
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 10));
    }

    throw new Error(`QueueWorker did not become idle within ${timeoutMs}ms`);
  }

  /**
   * Returns combined storage queue counts and live worker execution metrics.
   */
  getStats(): WorkerStats {
    const storeStats = this.store.getStats(this.now());
    return {
      ...storeStats,
      activeJobs: this.activePromises.size,
      processedCount: this.processedCount,
      succeededCount: this.succeededCount,
      retriedCount: this.retriedCount,
      deadLetteredCount: this.deadLetteredCount,
    };
  }

  private scheduleNextPoll(): void {
    if (!this.running || this.stopping || this.pollTimer !== null) {
      return;
    }
    this.pollTimer = setTimeout(() => {
      this.pollTimer = null;
      this.drainAndSchedule();
    }, this.pollIntervalMs);
  }

  private drainAndSchedule(): void {
    if (!this.running || this.stopping) {
      return;
    }

    try {
      while (this.running && !this.stopping && this.activePromises.size < this.concurrency) {
        const job = this.store.claimNext(this.workerId, {
          types: this.types,
          nowMs: this.now(),
        });
        if (!job) {
          break;
        }

        const task = this.executeClaimedJob(job).finally(() => {
          this.activePromises.delete(task);
          if (this.running && !this.stopping) {
            queueMicrotask(() => this.drainAndSchedule());
          }
        });
        this.activePromises.add(task);
      }
    } catch (error) {
      const err = error instanceof Error ? error : new Error(String(error));
      this.emitEvent("error", { error: err });
    }

    if (this.running && !this.stopping) {
      this.scheduleNextPoll();
    }
  }

  private async runWithTimeout(job: JobRecord): Promise<unknown> {
    const handler = this.handlers.get(job.type);
    if (!handler) {
      throw new Error(`No handler registered for job type "${job.type}"`);
    }

    const controller = new AbortController();
    const context: JobContext = {
      signal: controller.signal,
      attempt: job.attempts,
      maxAttempts: job.maxAttempts,
      workerId: this.workerId,
    };

    const effectiveTimeoutMs = job.timeoutMs ?? this.defaultTimeoutMs;
    if (effectiveTimeoutMs === null) {
      return await handler(job, context);
    }

    let timeoutHandle: ReturnType<typeof setTimeout> | null = null;
    const timeoutPromise = new Promise<never>((_resolve, reject) => {
      timeoutHandle = setTimeout(() => {
        const timeoutError = new JobTimeoutError(job.id, effectiveTimeoutMs);
        controller.abort(timeoutError);
        reject(timeoutError);
      }, effectiveTimeoutMs);
    });

    try {
      return await Promise.race([Promise.resolve(handler(job, context)), timeoutPromise]);
    } finally {
      if (timeoutHandle !== null) {
        clearTimeout(timeoutHandle);
      }
    }
  }

  private async executeClaimedJob(job: JobRecord): Promise<void> {
    this.emitEvent("claimed", { job });
    this.processedCount += 1;

    try {
      const result = await this.runWithTimeout(job);
      const completed = this.store.markCompleted(job.id, this.now());
      this.succeededCount += 1;
      this.emitEvent("completed", { job: completed, result });
    } catch (error) {
      const err = error instanceof Error ? error : new Error(String(error));
      const failureTimeMs = this.now();

      if (job.attempts < job.maxAttempts) {
        const delayMs = calculateBackoffMs(job.attempts, this.retryPolicy, this.random);
        const nextAvailableAtMs = failureTimeMs + delayMs;
        const rescheduled = this.store.reschedule(
          job.id,
          nextAvailableAtMs,
          err.message,
          failureTimeMs,
        );
        this.retriedCount += 1;
        this.emitEvent("retried", {
          job: rescheduled,
          error: err,
          delayMs,
          nextAvailableAtMs,
        });
      } else {
        const deadLetter = this.store.moveToDeadLetter(job.id, err.message, failureTimeMs);
        this.deadLetteredCount += 1;
        this.emitEvent("dead-lettered", {
          job,
          deadLetter,
          error: err,
        });
      }
    }
  }
}
