# queueforge

[![CI](https://github.com/Monellll/queueforge/actions/workflows/ci.yml/badge.svg)](https://github.com/Monellll/queueforge/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Node.js 24+](https://img.shields.io/badge/Node.js-24%2B-339933.svg)](https://nodejs.org/)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen.svg)](#)

A persistent, zero-dependency background job queue built for **Node.js 24+ native TypeScript** and **`node:sqlite`**. Provides atomic job claiming via `BEGIN IMMEDIATE` transactions, priority scheduling, delayed execution, exponential backoff retries with bounded jitter, `AbortController`-backed timeouts, and a replayable Dead-Letter Queue (DLQ).

## Features

- **Atomic SQLite Persistence (`SqliteJobStore`)**:
  - Backed by `node:sqlite` (`DatabaseSync`) with WAL mode, `busy_timeout`, and covering claim indexes
  - `BEGIN IMMEDIATE` transactional claiming prevents duplicate processing across concurrent workers
  - Active job deduplication via partial unique `idempotency_key` index
  - Stale lock reclamation (`reclaimStaleProcessingJobs`) for crashed worker recovery
- **Priority & Delayed Scheduling**:
  - Orders ready jobs by `priority DESC`, `available_at_ms ASC`, and `created_at_ms ASC`
  - Supports `delayMs` and explicit `runAtMs` timestamps
- **Resilient Worker Pool (`QueueWorker`)**:
  - Configurable concurrency limits, per-job `AbortController` timeouts, and typed lifecycle events
  - Exponential backoff with cap and bounded jitter (`calculateBackoffMs`)
  - Dead-letter archival into `dead_letter_jobs` with one-call `replayDeadLetter`
  - Graceful `stop()` that halts new claims and awaits all active jobs to finish

## Job Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Pending: enqueue / replayDeadLetter
    Pending --> Processing: claimNext (BEGIN IMMEDIATE)
    Processing --> Completed: handler resolves
    Processing --> Pending: failure & attempts < maxAttempts (backoff)
    Processing --> DeadLetter: failure or timeout & attempts >= maxAttempts
    DeadLetter --> Pending: replayDeadLetter
    Completed --> [*]
```

## Storage Schema Overview

- **`jobs`**: Stores active and completed jobs (`id`, `type`, `payload_json`, `status`, `priority`, `attempts`, `max_attempts`, `timeout_ms`, `idempotency_key`, `available_at_ms`, `locked_by`, `last_error`), indexed by `(status, available_at_ms, priority DESC, created_at_ms ASC)`.
- **`dead_letter_jobs`**: Archives permanently exhausted jobs (`id`, `original_job_id`, `type`, `payload_json`, `priority`, `attempts`, `max_attempts`, `last_error`, `failed_at_ms`) for inspection and replay.

## Quick Start

Requires **Node.js 24.0.0+** (executes `.ts` directly with zero npm dependencies).

```bash
# Run the full test suite
npm test

# Run the end-to-end priority, retry, DLQ, and replay demo
npm run demo
```

## API Usage

```ts
import { SqliteJobStore, QueueWorker } from "./src/index.ts";

const store = new SqliteJobStore({ filename: "./queue.db" });
const worker = new QueueWorker({
  store,
  concurrency: 4,
  defaultTimeoutMs: 10_000,
  retryPolicy: {
    maxAttempts: 4,
    baseDelayMs: 250,
    maxDelayMs: 15_000,
    multiplier: 2,
    jitterRatio: 0.2,
  },
});

worker.register<{ email: string }>("welcome-email", async (job, ctx) => {
  if (ctx.signal.aborted) {
    return;
  }
  console.log(`Sending welcome email to ${job.payload.email} (attempt ${ctx.attempt})`);
});

worker.on("dead-lettered", ({ deadLetter, error }) => {
  console.error(`Job ${deadLetter.originalJobId} moved to DLQ: ${error.message}`);
});

store.enqueue("welcome-email", { email: "ada@example.com" }, {
  priority: 10,
  idempotencyKey: "welcome:ada@example.com",
});

worker.start();

// Later during shutdown:
await worker.stop();
store.close();
```

### Dead-Letter Queue Replay

```ts
const failedJobs = store.listDeadLetters({ limit: 50 });
for (const entry of failedJobs) {
  store.replayDeadLetter(entry.id, { priority: 25 });
}
```

## Project Layout

```text
queueforge/
├── .github/workflows/ci.yml
├── src/
│   ├── backoff.ts   # calculateBackoffMs with exponential growth, cap, and bounded jitter
│   ├── demo.ts      # Runnable priority, retry, DLQ capture, and replay demonstration
│   ├── index.ts     # Public exports
│   ├── storage.ts   # SqliteJobStore schema, transactions, claiming, and DLQ operations
│   ├── types.ts     # JobRecord, DeadLetterRecord, RetryPolicy, WorkerStats, JobHandler
│   └── worker.ts    # QueueWorker concurrency pool, timeouts, retries, and graceful shutdown
├── tests/
│   └── queue.test.ts
├── package.json
└── tsconfig.json
```

## Testing

```bash
npm test
```
