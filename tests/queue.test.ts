import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import {
  calculateBackoffMs,
  JOB_STATUSES,
  JobTimeoutError,
  QueueWorker,
  SqliteJobStore,
} from "../src/index.ts";

describe("calculateBackoffMs", () => {
  it("computes capped exponential delays with bounded jitter", () => {
    assert.equal(
      calculateBackoffMs(1, { baseDelayMs: 100, maxDelayMs: 1000, jitterRatio: 0 }),
      100,
    );
    assert.equal(
      calculateBackoffMs(2, { baseDelayMs: 100, maxDelayMs: 1000, jitterRatio: 0 }),
      200,
    );
    assert.equal(
      calculateBackoffMs(5, { baseDelayMs: 100, maxDelayMs: 1000, jitterRatio: 0 }),
      1000,
    );

    // Bounded jitter within [capped * (1 - jitterRatio), capped]
    assert.equal(
      calculateBackoffMs(1, { baseDelayMs: 100, maxDelayMs: 1000, jitterRatio: 0.25 }, () => 0),
      75,
    );
    assert.equal(
      calculateBackoffMs(1, { baseDelayMs: 100, maxDelayMs: 1000, jitterRatio: 0.25 }, () => 1),
      100,
    );

    assert.throws(
      () => calculateBackoffMs(0, { baseDelayMs: 100, maxDelayMs: 1000 }),
      RangeError,
    );
    assert.throws(
      () => calculateBackoffMs(1, { baseDelayMs: 100, maxDelayMs: 1000, jitterRatio: 1.5 }),
      RangeError,
    );
  });
});

describe("SqliteJobStore & QueueWorker", () => {
  it("executes jobs in strict priority order with FIFO tie-breaking", async () => {
    const store = new SqliteJobStore();
    const order: string[] = [];

    store.enqueue("task", { name: "low" }, { priority: 1 });
    store.enqueue("task", { name: "mid-1" }, { priority: 10 });
    store.enqueue("task", { name: "high" }, { priority: 100 });
    store.enqueue("task", { name: "mid-2" }, { priority: 10 });

    const worker = new QueueWorker({ store, concurrency: 1 });
    worker.register<{ name: string }>("task", (job) => {
      order.push(job.payload.name);
    });

    while (await worker.processOnce()) {
      // Drain sequentially
    }

    assert.deepEqual(order, ["high", "mid-1", "mid-2", "low"]);
    const stats = worker.getStats();
    assert.equal(stats.completed, 4);
    assert.equal(stats.pending, 0);
    store.close();
  });

  it("defers delayed jobs until their scheduled availableAtMs timestamp", async () => {
    let clockMs = 10_000;
    const store = new SqliteJobStore({ now: () => clockMs });

    const delayedJob = store.enqueue("report", { id: "r1" }, { delayMs: 5_000 });
    const immediateJob = store.enqueue("report", { id: "r2" });

    assert.equal(store.getStats(clockMs).delayed, 1);
    assert.equal(store.getStats(clockMs).pending, 2);

    const firstClaim = store.claimNext("w1", { nowMs: clockMs });
    assert.equal(firstClaim?.id, immediateJob.id);

    // Delayed job is still ineligible before t=15_000
    clockMs = 14_999;
    assert.equal(store.claimNext("w1", { nowMs: clockMs }), null);

    // Becomes eligible at t=15_000
    clockMs = 15_000;
    const secondClaim = store.claimNext("w1", { nowMs: clockMs });
    assert.equal(secondClaim?.id, delayedJob.id);
    store.close();
  });

  it("retries transient failures with exponential backoff before succeeding", async () => {
    let clockMs = 1_000;
    const store = new SqliteJobStore({ now: () => clockMs });
    const retryDelays: number[] = [];
    let attemptSeen = 0;

    const worker = new QueueWorker({
      store,
      now: () => clockMs,
      retryPolicy: {
        maxAttempts: 3,
        baseDelayMs: 100,
        maxDelayMs: 1_000,
        multiplier: 2,
        jitterRatio: 0,
      },
    });

    worker.on("retried", ({ delayMs }) => {
      retryDelays.push(delayMs);
    });

    worker.register("sync", (_job, ctx) => {
      attemptSeen = ctx.attempt;
      if (ctx.attempt < 3) {
        throw new Error(`boom #${ctx.attempt}`);
      }
      return "recovered";
    });

    const job = store.enqueue("sync", { item: 42 }, { maxAttempts: 3 });

    // Attempt 1 fails -> rescheduled +100ms (1100)
    assert.equal(await worker.processOnce(), true);
    assert.equal(attemptSeen, 1);
    assert.equal(await worker.processOnce(), false);

    // Attempt 2 at t=1100 fails -> rescheduled +200ms (1300)
    clockMs = 1_100;
    assert.equal(await worker.processOnce(), true);
    assert.equal(attemptSeen, 2);
    assert.equal(await worker.processOnce(), false);

    // Attempt 3 at t=1300 succeeds
    clockMs = 1_300;
    assert.equal(await worker.processOnce(), true);
    assert.equal(attemptSeen, 3);

    assert.deepEqual(retryDelays, [100, 200]);
    const finalJob = store.getJob(job.id);
    assert.equal(finalJob?.status, JOB_STATUSES.COMPLETED);
    assert.equal(finalJob?.attempts, 3);
    assert.equal(worker.getStats().retriedCount, 2);
    assert.equal(worker.getStats().succeededCount, 1);
    store.close();
  });

  it("enforces per-job timeouts via AbortController and routes exhausted jobs to DLQ", async () => {
    const store = new SqliteJobStore();
    let signalAborted = false;
    let timeoutReason: unknown = null;

    const worker = new QueueWorker({
      store,
      pollIntervalMs: 10,
      retryPolicy: {
        maxAttempts: 2,
        baseDelayMs: 10,
        maxDelayMs: 50,
        jitterRatio: 0,
      },
    });

    worker.register("slow-job", async (_job, ctx) => {
      ctx.signal.addEventListener("abort", () => {
        signalAborted = true;
        timeoutReason = ctx.signal.reason;
      });
      await new Promise((resolve) => setTimeout(resolve, 200));
    });

    const job = store.enqueue("slow-job", { url: "https://example.invalid" }, {
      maxAttempts: 2,
      timeoutMs: 25,
    });

    worker.start();
    await new Promise((resolve) => setTimeout(resolve, 160));
    await worker.waitForIdle();
    await worker.stop();

    assert.equal(signalAborted, true);
    assert.ok(timeoutReason instanceof JobTimeoutError);
    assert.equal(store.getJob(job.id), null);

    const deadLetters = store.listDeadLetters();
    assert.equal(deadLetters.length, 1);
    assert.equal(deadLetters[0]?.originalJobId, job.id);
    assert.equal(deadLetters[0]?.attempts, 2);
    assert.match(deadLetters[0]?.lastError ?? "", /timed out after 25ms/);
    store.close();
  });

  it("caps parallel execution at configured concurrency", async () => {
    const store = new SqliteJobStore();
    let active = 0;
    let maxConcurrent = 0;

    const worker = new QueueWorker({
      store,
      concurrency: 2,
      pollIntervalMs: 10,
    });

    worker.register("io", async () => {
      active += 1;
      maxConcurrent = Math.max(maxConcurrent, active);
      await new Promise((resolve) => setTimeout(resolve, 35));
      active -= 1;
    });

    for (let i = 0; i < 6; i += 1) {
      store.enqueue("io", { i });
    }

    worker.start();
    await worker.waitForIdle();
    await worker.stop();

    assert.equal(maxConcurrent, 2);
    assert.equal(worker.getStats().completed, 6);
    store.close();
  });

  it("moves exhausted jobs to DLQ and replays them back to completion", async () => {
    const store = new SqliteJobStore();
    let shouldFail = true;

    const worker = new QueueWorker({
      store,
      concurrency: 1,
      pollIntervalMs: 10,
      retryPolicy: {
        maxAttempts: 2,
        baseDelayMs: 5,
        maxDelayMs: 20,
        jitterRatio: 0,
      },
    });

    worker.register<{ invoiceId: string }>("charge", (job) => {
      if (shouldFail) {
        throw new Error(`Card processor down for ${job.payload.invoiceId}`);
      }
      return { charged: job.payload.invoiceId };
    });

    const original = store.enqueue("charge", { invoiceId: "inv_99" }, { maxAttempts: 2 });

    worker.start();
    await new Promise((resolve) => setTimeout(resolve, 100));
    await worker.waitForIdle();

    const dlqList = store.listDeadLetters({ type: "charge" });
    assert.equal(dlqList.length, 1);
    assert.equal(dlqList[0]?.originalJobId, original.id);

    // Fix upstream failure and replay from DLQ
    shouldFail = false;
    const replayed = store.replayDeadLetter(dlqList[0].id);
    assert.notEqual(replayed.id, original.id);
    assert.equal(replayed.attempts, 0);
    assert.deepEqual(replayed.payload, { invoiceId: "inv_99" });
    assert.equal(store.listDeadLetters().length, 0);

    await worker.waitForIdle();
    await worker.stop();

    const completedJob = store.getJob(replayed.id);
    assert.equal(completedJob?.status, JOB_STATUSES.COMPLETED);
    assert.equal(completedJob?.attempts, 1);
    store.close();
  });

  it("performs atomic claiming across multiple concurrent workers on disk SQLite", async () => {
    const tempDir = mkdtempSync(join(tmpdir(), "queueforge-multi-"));
    const dbPath = join(tempDir, "jobs.db");

    try {
      const producer = new SqliteJobStore({ filename: dbPath });
      const totalJobs = 20;
      for (let i = 0; i < totalJobs; i += 1) {
        producer.enqueue("work", { index: i });
      }

      const storeA = new SqliteJobStore({ filename: dbPath });
      const storeB = new SqliteJobStore({ filename: dbPath });
      const seenByJobId = new Map<string, number>();

      const makeHandler = () => async (job: { id: string }) => {
        seenByJobId.set(job.id, (seenByJobId.get(job.id) ?? 0) + 1);
        await new Promise((resolve) => setTimeout(resolve, 5));
      };

      const workerA = new QueueWorker({
        store: storeA,
        workerId: "worker-a",
        concurrency: 3,
        pollIntervalMs: 5,
      }).register("work", makeHandler());

      const workerB = new QueueWorker({
        store: storeB,
        workerId: "worker-b",
        concurrency: 3,
        pollIntervalMs: 5,
      }).register("work", makeHandler());

      workerA.start();
      workerB.start();

      await Promise.all([workerA.waitForIdle(), workerB.waitForIdle()]);
      await Promise.all([workerA.stop(), workerB.stop()]);

      assert.equal(seenByJobId.size, totalJobs);
      for (const count of seenByJobId.values()) {
        assert.equal(count, 1);
      }
      assert.equal(producer.getStats().completed, totalJobs);

      storeA.close();
      storeB.close();
      producer.close();
    } finally {
      rmSync(tempDir, { recursive: true, force: true });
    }
  });

  it("supports idempotency keys, stale lock reclamation, and graceful shutdown", async () => {
    let clockMs = 50_000;
    const store = new SqliteJobStore({ now: () => clockMs });

    // Idempotency deduplication for active jobs
    const first = store.enqueue("export", { id: 1 }, { idempotencyKey: "export-1" });
    const duplicate = store.enqueue("export", { id: 1 }, { idempotencyKey: "export-1" });
    assert.equal(duplicate.id, first.id);

    // Simulate crashed worker holding stale lock
    const claimed = store.claimNext("crashed-worker", { nowMs: clockMs });
    assert.equal(claimed?.id, first.id);
    clockMs += 60_000;
    const reclaimed = store.reclaimStaleProcessingJobs(30_000, clockMs);
    assert.equal(reclaimed, 1);
    assert.equal(store.getJob(first.id)?.status, JOB_STATUSES.PENDING);

    // Graceful shutdown waits for in-flight job while refusing queued ones
    const startedIds: string[] = [];
    const finishedIds: string[] = [];
    let releaseInFlight!: () => void;
    const inFlightGate = new Promise<void>((resolve) => {
      releaseInFlight = resolve;
    });

    store.enqueue("export", { id: 2 });

    const worker = new QueueWorker({
      store,
      concurrency: 1,
      pollIntervalMs: 10,
      now: () => clockMs,
    });
    worker.register("export", async (job) => {
      startedIds.push(job.id);
      await inFlightGate;
      finishedIds.push(job.id);
    });

    worker.start();
    // Wait until the first job is claimed and running
    while (startedIds.length === 0) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }

    const stopPromise = worker.stop();
    releaseInFlight();
    await stopPromise;

    assert.equal(startedIds.length, 1);
    assert.equal(finishedIds.length, 1);
    assert.equal(store.getStats(clockMs).pending, 1);
    assert.equal(store.getStats(clockMs).completed, 1);
    store.close();
  });
});
