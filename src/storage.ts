import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import type {
  DeadLetterRecord,
  EnqueueOptions,
  JobRecord,
  JobStatus,
  QueueStoreStats,
} from "./types.ts";

/**
 * Configuration options for {@link SqliteJobStore}.
 */
export interface SqliteJobStoreOptions {
  /** SQLite database file path or `":memory:"` (defaults to `":memory:"`). */
  filename?: string;
  /** SQLite lock busy timeout in milliseconds (defaults to `5_000`). */
  busyTimeoutMs?: number;
  /** Injectable clock source returning epoch ms (defaults to `Date.now`). */
  now?: () => number;
}

interface JobRow {
  id: string;
  type: string;
  payload_json: string;
  status: JobStatus;
  priority: number;
  attempts: number;
  max_attempts: number;
  timeout_ms: number | null;
  idempotency_key: string | null;
  available_at_ms: number;
  created_at_ms: number;
  updated_at_ms: number;
  started_at_ms: number | null;
  completed_at_ms: number | null;
  locked_by: string | null;
  last_error: string | null;
}

interface DeadLetterRow {
  id: string;
  original_job_id: string;
  type: string;
  payload_json: string;
  priority: number;
  attempts: number;
  max_attempts: number;
  timeout_ms: number | null;
  last_error: string;
  failed_at_ms: number;
  created_at_ms: number;
}

function mapJobRow<TPayload = unknown>(row: JobRow): JobRecord<TPayload> {
  return {
    id: row.id,
    type: row.type,
    payload: JSON.parse(row.payload_json) as TPayload,
    status: row.status,
    priority: row.priority,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    timeoutMs: row.timeout_ms,
    idempotencyKey: row.idempotency_key,
    availableAtMs: row.available_at_ms,
    createdAtMs: row.created_at_ms,
    updatedAtMs: row.updated_at_ms,
    startedAtMs: row.started_at_ms,
    completedAtMs: row.completed_at_ms,
    lockedBy: row.locked_by,
    lastError: row.last_error,
  };
}

function mapDeadLetterRow<TPayload = unknown>(row: DeadLetterRow): DeadLetterRecord<TPayload> {
  return {
    id: row.id,
    originalJobId: row.original_job_id,
    type: row.type,
    payload: JSON.parse(row.payload_json) as TPayload,
    priority: row.priority,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    timeoutMs: row.timeout_ms,
    lastError: row.last_error,
    failedAtMs: row.failed_at_ms,
    createdAtMs: row.created_at_ms,
  };
}

function validateEnqueueOptions(
  type: string,
  options: EnqueueOptions,
  nowMs: number,
): {
  priority: number;
  availableAtMs: number;
  maxAttempts: number;
  timeoutMs: number | null;
  idempotencyKey: string | null;
} {
  if (typeof type !== "string" || type.trim().length === 0) {
    throw new TypeError("Job type must be a non-empty string");
  }

  const priority = options.priority ?? 0;
  if (!Number.isInteger(priority)) {
    throw new RangeError("priority must be an integer");
  }

  const maxAttempts = options.maxAttempts ?? 3;
  if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
    throw new RangeError("maxAttempts must be a positive integer (>= 1)");
  }

  let availableAtMs = nowMs;
  if (options.runAtMs !== undefined) {
    if (!Number.isFinite(options.runAtMs)) {
      throw new RangeError("runAtMs must be a finite timestamp");
    }
    availableAtMs = Math.floor(options.runAtMs);
  } else if (options.delayMs !== undefined) {
    if (!Number.isFinite(options.delayMs) || options.delayMs < 0) {
      throw new RangeError("delayMs must be a non-negative finite number");
    }
    availableAtMs = Math.floor(nowMs + options.delayMs);
  }

  let timeoutMs: number | null = null;
  if (options.timeoutMs !== undefined) {
    if (!Number.isInteger(options.timeoutMs) || options.timeoutMs < 1) {
      throw new RangeError("timeoutMs must be a positive integer (>= 1)");
    }
    timeoutMs = options.timeoutMs;
  }

  let idempotencyKey: string | null = null;
  if (options.idempotencyKey !== undefined) {
    if (options.idempotencyKey.trim().length === 0) {
      throw new TypeError("idempotencyKey must be a non-empty string when provided");
    }
    idempotencyKey = options.idempotencyKey;
  }

  return { priority, availableAtMs, maxAttempts, timeoutMs, idempotencyKey };
}

/**
 * Persistent SQLite-backed job store providing transactional job enqueueing,
 * atomic claiming via `BEGIN IMMEDIATE`, retry rescheduling, and dead-letter replay.
 */
export class SqliteJobStore {
  private readonly db: DatabaseSync;
  private readonly now: () => number;
  private closed = false;

  private readonly insertJobStmt;
  private readonly selectJobByIdStmt;
  private readonly selectActiveIdempotentStmt;
  private readonly claimUpdateStmt;
  private readonly markCompletedStmt;
  private readonly rescheduleStmt;
  private readonly insertDlqStmt;
  private readonly deleteJobStmt;
  private readonly selectDlqByIdStmt;
  private readonly deleteDlqByIdStmt;

  constructor(options: SqliteJobStoreOptions = {}) {
    const filename = options.filename ?? ":memory:";
    const busyTimeoutMs = options.busyTimeoutMs ?? 5_000;

    if (!Number.isInteger(busyTimeoutMs) || busyTimeoutMs < 0) {
      throw new RangeError("busyTimeoutMs must be a non-negative integer");
    }

    this.now = options.now ?? (() => Date.now());
    this.db = new DatabaseSync(filename);

    this.db.exec(`PRAGMA busy_timeout = ${busyTimeoutMs};`);
    this.db.exec("PRAGMA foreign_keys = ON;");
    if (filename !== ":memory:") {
      this.db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;");
    }

    this.initializeSchema();

    this.insertJobStmt = this.db.prepare(`
      INSERT INTO jobs (
        id, type, payload_json, status, priority, attempts, max_attempts,
        timeout_ms, idempotency_key, available_at_ms, created_at_ms, updated_at_ms,
        started_at_ms, completed_at_ms, locked_by, last_error
      )
      VALUES (?, ?, ?, 'pending', ?, 0, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL)
    `);
    this.selectJobByIdStmt = this.db.prepare("SELECT * FROM jobs WHERE id = ?");
    this.selectActiveIdempotentStmt = this.db.prepare(
      "SELECT * FROM jobs WHERE idempotency_key = ? AND status IN ('pending', 'processing') LIMIT 1",
    );
    this.claimUpdateStmt = this.db.prepare(`
      UPDATE jobs
      SET status = 'processing',
          attempts = attempts + 1,
          started_at_ms = ?,
          updated_at_ms = ?,
          locked_by = ?
      WHERE id = ? AND status = 'pending'
    `);
    this.markCompletedStmt = this.db.prepare(`
      UPDATE jobs
      SET status = 'completed',
          completed_at_ms = ?,
          updated_at_ms = ?,
          locked_by = NULL
      WHERE id = ? AND status = 'processing'
    `);
    this.rescheduleStmt = this.db.prepare(`
      UPDATE jobs
      SET status = 'pending',
          available_at_ms = ?,
          last_error = ?,
          updated_at_ms = ?,
          locked_by = NULL
      WHERE id = ? AND status = 'processing'
    `);
    this.insertDlqStmt = this.db.prepare(`
      INSERT INTO dead_letter_jobs (
        id, original_job_id, type, payload_json, priority, attempts,
        max_attempts, timeout_ms, last_error, failed_at_ms, created_at_ms
      )
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    this.deleteJobStmt = this.db.prepare("DELETE FROM jobs WHERE id = ?");
    this.selectDlqByIdStmt = this.db.prepare("SELECT * FROM dead_letter_jobs WHERE id = ?");
    this.deleteDlqByIdStmt = this.db.prepare("DELETE FROM dead_letter_jobs WHERE id = ?");
  }

  private initializeSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY,
        type TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('pending', 'processing', 'completed')),
        priority INTEGER NOT NULL DEFAULT 0,
        attempts INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL DEFAULT 3,
        timeout_ms INTEGER,
        idempotency_key TEXT,
        available_at_ms INTEGER NOT NULL,
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        started_at_ms INTEGER,
        completed_at_ms INTEGER,
        locked_by TEXT,
        last_error TEXT
      );

      CREATE INDEX IF NOT EXISTS idx_jobs_claimable
        ON jobs (status, available_at_ms, priority DESC, created_at_ms ASC);

      CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency_active
        ON jobs (idempotency_key)
        WHERE idempotency_key IS NOT NULL AND status IN ('pending', 'processing');

      CREATE TABLE IF NOT EXISTS dead_letter_jobs (
        id TEXT PRIMARY KEY,
        original_job_id TEXT NOT NULL,
        type TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        priority INTEGER NOT NULL,
        attempts INTEGER NOT NULL,
        max_attempts INTEGER NOT NULL,
        timeout_ms INTEGER,
        last_error TEXT NOT NULL,
        failed_at_ms INTEGER NOT NULL,
        created_at_ms INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_dlq_failed_at
        ON dead_letter_jobs (failed_at_ms DESC);
    `);
  }

  private assertOpen(): void {
    if (this.closed) {
      throw new Error("SqliteJobStore has already been closed");
    }
  }

  private withImmediateTransaction<T>(fn: () => T): T {
    this.assertOpen();
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn();
      this.db.exec("COMMIT");
      return result;
    } catch (error) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        // Ignore rollback failure when transaction already aborted.
      }
      throw error;
    }
  }

  /**
   * Enqueues a new persistent job (or returns the active duplicate if `idempotencyKey` matches).
   */
  enqueue<TPayload = unknown>(
    type: string,
    payload: TPayload,
    options: EnqueueOptions = {},
  ): JobRecord<TPayload> {
    const nowMs = Math.floor(this.now());
    const validated = validateEnqueueOptions(type, options, nowMs);
    const payloadJson = JSON.stringify(payload === undefined ? null : payload);

    return this.withImmediateTransaction(() => {
      if (validated.idempotencyKey !== null) {
        const existing = this.selectActiveIdempotentStmt.get(validated.idempotencyKey) as
          | JobRow
          | undefined;
        if (existing) {
          return mapJobRow<TPayload>(existing);
        }
      }

      const id = randomUUID();
      this.insertJobStmt.run(
        id,
        type.trim(),
        payloadJson,
        validated.priority,
        validated.maxAttempts,
        validated.timeoutMs,
        validated.idempotencyKey,
        validated.availableAtMs,
        nowMs,
        nowMs,
      );

      const inserted = this.selectJobByIdStmt.get(id) as JobRow;
      return mapJobRow<TPayload>(inserted);
    });
  }

  /**
   * Atomically claims the highest-priority eligible pending job inside a `BEGIN IMMEDIATE` transaction.
   */
  claimNext(
    workerId: string,
    options: { types?: readonly string[]; nowMs?: number } = {},
  ): JobRecord | null {
    if (typeof workerId !== "string" || workerId.trim().length === 0) {
      throw new TypeError("workerId must be a non-empty string");
    }

    const nowMs = Math.floor(options.nowMs ?? this.now());
    const types = options.types?.filter((t) => t.trim().length > 0);
    if (options.types !== undefined && (!types || types.length === 0)) {
      return null;
    }

    return this.withImmediateTransaction(() => {
      let candidate: JobRow | undefined;

      if (types && types.length > 0) {
        const placeholders = types.map(() => "?").join(", ");
        const stmt = this.db.prepare(`
          SELECT * FROM jobs
          WHERE status = 'pending'
            AND available_at_ms <= ?
            AND type IN (${placeholders})
          ORDER BY priority DESC, available_at_ms ASC, created_at_ms ASC, rowid ASC
          LIMIT 1
        `);
        candidate = stmt.get(nowMs, ...types) as JobRow | undefined;
      } else {
        const stmt = this.db.prepare(`
          SELECT * FROM jobs
          WHERE status = 'pending'
            AND available_at_ms <= ?
          ORDER BY priority DESC, available_at_ms ASC, created_at_ms ASC, rowid ASC
          LIMIT 1
        `);
        candidate = stmt.get(nowMs) as JobRow | undefined;
      }

      if (!candidate) {
        return null;
      }

      const result = this.claimUpdateStmt.run(nowMs, nowMs, workerId, candidate.id);
      if (Number(result.changes) !== 1) {
        return null;
      }

      const claimed = this.selectJobByIdStmt.get(candidate.id) as JobRow;
      return mapJobRow(claimed);
    });
  }

  /**
   * Marks an active `processing` job as `completed`.
   */
  markCompleted(jobId: string, nowMs: number = this.now()): JobRecord {
    this.assertOpen();
    const ts = Math.floor(nowMs);
    const result = this.markCompletedStmt.run(ts, ts, jobId);
    if (Number(result.changes) !== 1) {
      throw new Error(`Cannot mark job "${jobId}" completed: not found or not processing`);
    }
    const row = this.selectJobByIdStmt.get(jobId) as JobRow;
    return mapJobRow(row);
  }

  /**
   * Returns a failed `processing` job back to `pending` at `nextAvailableAtMs`.
   */
  reschedule(
    jobId: string,
    nextAvailableAtMs: number,
    errorMessage: string,
    nowMs: number = this.now(),
  ): JobRecord {
    this.assertOpen();
    if (!Number.isFinite(nextAvailableAtMs)) {
      throw new RangeError("nextAvailableAtMs must be a finite timestamp");
    }
    const ts = Math.floor(nowMs);
    const result = this.rescheduleStmt.run(
      Math.floor(nextAvailableAtMs),
      errorMessage,
      ts,
      jobId,
    );
    if (Number(result.changes) !== 1) {
      throw new Error(`Cannot reschedule job "${jobId}": not found or not processing`);
    }
    const row = this.selectJobByIdStmt.get(jobId) as JobRow;
    return mapJobRow(row);
  }

  /**
   * Atomically archives a permanently failed job into `dead_letter_jobs` and removes it from `jobs`.
   */
  moveToDeadLetter(
    jobId: string,
    errorMessage: string,
    nowMs: number = this.now(),
  ): DeadLetterRecord {
    const ts = Math.floor(nowMs);
    return this.withImmediateTransaction(() => {
      const job = this.selectJobByIdStmt.get(jobId) as JobRow | undefined;
      if (!job) {
        throw new Error(`Cannot move job "${jobId}" to dead-letter queue: job not found`);
      }
      if (job.status === "completed") {
        throw new Error(`Cannot move completed job "${jobId}" to dead-letter queue`);
      }

      const dlqId = randomUUID();
      this.insertDlqStmt.run(
        dlqId,
        job.id,
        job.type,
        job.payload_json,
        job.priority,
        job.attempts,
        job.max_attempts,
        job.timeout_ms,
        errorMessage,
        ts,
        job.created_at_ms,
      );
      this.deleteJobStmt.run(job.id);

      const dlqRow = this.selectDlqByIdStmt.get(dlqId) as DeadLetterRow;
      return mapDeadLetterRow(dlqRow);
    });
  }

  /**
   * Lists dead-lettered jobs ordered newest-failure first.
   */
  listDeadLetters(
    options: { limit?: number; offset?: number; type?: string } = {},
  ): DeadLetterRecord[] {
    this.assertOpen();
    const limit = options.limit ?? 100;
    const offset = options.offset ?? 0;

    if (!Number.isInteger(limit) || limit < 1) {
      throw new RangeError("limit must be a positive integer");
    }
    if (!Number.isInteger(offset) || offset < 0) {
      throw new RangeError("offset must be a non-negative integer");
    }

    if (options.type !== undefined) {
      const stmt = this.db.prepare(`
        SELECT * FROM dead_letter_jobs
        WHERE type = ?
        ORDER BY failed_at_ms DESC, rowid DESC
        LIMIT ? OFFSET ?
      `);
      return (stmt.all(options.type, limit, offset) as unknown as DeadLetterRow[]).map(
        mapDeadLetterRow,
      );
    }

    const stmt = this.db.prepare(`
      SELECT * FROM dead_letter_jobs
      ORDER BY failed_at_ms DESC, rowid DESC
      LIMIT ? OFFSET ?
    `);
    return (stmt.all(limit, offset) as unknown as DeadLetterRow[]).map(mapDeadLetterRow);
  }

  /**
   * Replays a dead-letter record back onto the `jobs` queue with fresh attempt counters.
   */
  replayDeadLetter(deadLetterId: string, options: EnqueueOptions = {}): JobRecord {
    const nowMs = Math.floor(this.now());

    return this.withImmediateTransaction(() => {
      const dlq = this.selectDlqByIdStmt.get(deadLetterId) as DeadLetterRow | undefined;
      if (!dlq) {
        throw new Error(`Dead-letter record "${deadLetterId}" not found`);
      }

      const validated = validateEnqueueOptions(
        dlq.type,
        {
          priority: options.priority ?? dlq.priority,
          maxAttempts: options.maxAttempts ?? dlq.max_attempts,
          timeoutMs: options.timeoutMs ?? (dlq.timeout_ms ?? undefined),
          delayMs: options.delayMs,
          runAtMs: options.runAtMs,
          idempotencyKey: options.idempotencyKey,
        },
        nowMs,
      );

      if (validated.idempotencyKey !== null) {
        const active = this.selectActiveIdempotentStmt.get(validated.idempotencyKey) as
          | JobRow
          | undefined;
        if (active) {
          throw new Error(
            `Cannot replay dead-letter "${deadLetterId}": active job exists with idempotencyKey "${validated.idempotencyKey}"`,
          );
        }
      }

      const newJobId = randomUUID();
      this.insertJobStmt.run(
        newJobId,
        dlq.type,
        dlq.payload_json,
        validated.priority,
        validated.maxAttempts,
        validated.timeoutMs,
        validated.idempotencyKey,
        validated.availableAtMs,
        nowMs,
        nowMs,
      );
      this.deleteDlqByIdStmt.run(deadLetterId);

      const replayed = this.selectJobByIdStmt.get(newJobId) as JobRow;
      return mapJobRow(replayed);
    });
  }

  /**
   * Retrieves a single job from `jobs` by ID, or `null` if not found.
   */
  getJob<TPayload = unknown>(jobId: string): JobRecord<TPayload> | null {
    this.assertOpen();
    const row = this.selectJobByIdStmt.get(jobId) as JobRow | undefined;
    return row ? mapJobRow<TPayload>(row) : null;
  }

  /**
   * Lists jobs from `jobs` filtered optionally by status or type.
   */
  listJobs(
    options: { status?: "pending" | "processing" | "completed"; type?: string; limit?: number } = {},
  ): JobRecord[] {
    this.assertOpen();
    const limit = options.limit ?? 100;
    if (!Number.isInteger(limit) || limit < 1) {
      throw new RangeError("limit must be a positive integer");
    }

    const conditions: string[] = [];
    const params: Array<string | number> = [];

    if (options.status !== undefined) {
      conditions.push("status = ?");
      params.push(options.status);
    }
    if (options.type !== undefined) {
      conditions.push("type = ?");
      params.push(options.type);
    }

    const where = conditions.length > 0 ? `WHERE ${conditions.join(" AND ")}` : "";
    const stmt = this.db.prepare(
      `SELECT * FROM jobs ${where} ORDER BY priority DESC, created_at_ms ASC, rowid ASC LIMIT ?`,
    );
    return (stmt.all(...params, limit) as unknown as JobRow[]).map(mapJobRow);
  }

  /**
   * Reclaims stalled `processing` jobs whose locks exceeded `staleThresholdMs`.
   * Requeues jobs with remaining attempts and dead-letters exhausted jobs.
   */
  reclaimStaleProcessingJobs(staleThresholdMs: number, nowMs: number = this.now()): number {
    if (!Number.isInteger(staleThresholdMs) || staleThresholdMs < 1) {
      throw new RangeError("staleThresholdMs must be a positive integer");
    }

    const ts = Math.floor(nowMs);
    const cutoff = ts - staleThresholdMs;

    return this.withImmediateTransaction(() => {
      const staleRows = this.db
        .prepare(
          "SELECT * FROM jobs WHERE status = 'processing' AND started_at_ms IS NOT NULL AND started_at_ms <= ?",
        )
        .all(cutoff) as unknown as JobRow[];

      for (const job of staleRows) {
        const errorMessage = `Worker lock expired after ${staleThresholdMs}ms`;
        if (job.attempts < job.max_attempts) {
          this.rescheduleStmt.run(ts, errorMessage, ts, job.id);
        } else {
          this.insertDlqStmt.run(
            randomUUID(),
            job.id,
            job.type,
            job.payload_json,
            job.priority,
            job.attempts,
            job.max_attempts,
            job.timeout_ms,
            errorMessage,
            ts,
            job.created_at_ms,
          );
          this.deleteJobStmt.run(job.id);
        }
      }

      return staleRows.length;
    });
  }

  /**
   * Computes current queue depth and status statistics.
   */
  getStats(nowMs: number = this.now()): QueueStoreStats {
    this.assertOpen();
    const ts = Math.floor(nowMs);

    const jobCounts = this.db
      .prepare(`
        SELECT
          SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending,
          SUM(CASE WHEN status = 'pending' AND available_at_ms > ? THEN 1 ELSE 0 END) AS delayed,
          SUM(CASE WHEN status = 'processing' THEN 1 ELSE 0 END) AS processing,
          SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed
        FROM jobs
      `)
      .get(ts) as {
      pending: number | null;
      delayed: number | null;
      processing: number | null;
      completed: number | null;
    };

    const dlqRow = this.db
      .prepare("SELECT COUNT(*) AS total FROM dead_letter_jobs")
      .get() as { total: number };

    return {
      pending: jobCounts.pending ?? 0,
      delayed: jobCounts.delayed ?? 0,
      processing: jobCounts.processing ?? 0,
      completed: jobCounts.completed ?? 0,
      deadLetter: dlqRow.total,
    };
  }

  /**
   * Closes the SQLite database handle.
   */
  close(): void {
    if (!this.closed) {
      this.closed = true;
      this.db.close();
    }
  }
}
