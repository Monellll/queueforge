import { SqliteJobStore } from "./storage.ts";
import { QueueWorker } from "./worker.ts";

interface EmailPayload {
  to: string;
  subject: string;
  simulateTransientFailures?: number;
  simulateOutage?: boolean;
}

async function runDemo(): Promise<void> {
  const store = new SqliteJobStore({ filename: ":memory:" });
  const executionOrder: string[] = [];
  const transientCounts = new Map<string, number>();
  let downstreamHealthy = false;

  const worker = new QueueWorker({
    store,
    concurrency: 1, // Single concurrency makes priority execution order deterministic
    pollIntervalMs: 15,
    retryPolicy: {
      maxAttempts: 3,
      baseDelayMs: 40,
      maxDelayMs: 250,
      jitterRatio: 0,
    },
  });

  worker.on("completed", ({ job }) => {
    console.log(
      `[completed] id=${job.id.slice(0, 8)} type=${job.type} priority=${job.priority} attempt=${job.attempts}/${job.maxAttempts}`,
    );
  });

  worker.on("retried", ({ job, delayMs, error }) => {
    console.log(
      `[retried]   id=${job.id.slice(0, 8)} attempt=${job.attempts}/${job.maxAttempts} delay=${delayMs}ms reason="${error.message}"`,
    );
  });

  worker.on("dead-lettered", ({ deadLetter }) => {
    console.log(
      `[dlq]       dlqId=${deadLetter.id.slice(0, 8)} origJob=${deadLetter.originalJobId.slice(0, 8)} attempts=${deadLetter.attempts} error="${deadLetter.lastError}"`,
    );
  });

  worker.register<EmailPayload>("send-email", async (job) => {
    const label = `${job.payload.subject} (prio=${job.priority}, attempt=${job.attempts})`;
    executionOrder.push(label);

    if (job.payload.simulateOutage && !downstreamHealthy) {
      throw new Error("SMTP gateway unreachable (503)");
    }

    const neededFailures = job.payload.simulateTransientFailures ?? 0;
    const seen = transientCounts.get(job.id) ?? 0;
    if (seen < neededFailures) {
      transientCounts.set(job.id, seen + 1);
      throw new Error(`Transient socket reset (${seen + 1}/${neededFailures})`);
    }

    return { deliveredTo: job.payload.to };
  });

  console.log("queueforge demo: SQLite job queue lifecycle");
  console.log("=========================================\n");

  console.log("1. Enqueuing jobs with varied priorities, transient failure, and permanent outage:");
  store.enqueue<EmailPayload>(
    "send-email",
    { to: "digest@example.com", subject: "Weekly Digest" },
    { priority: 1 },
  );
  store.enqueue<EmailPayload>(
    "send-email",
    { to: "billing@example.com", subject: "Invoice Receipt", simulateTransientFailures: 2 },
    { priority: 5, maxAttempts: 3 },
  );
  store.enqueue<EmailPayload>(
    "send-email",
    { to: "ops@example.com", subject: "Security Alert" },
    { priority: 100 },
  );
  store.enqueue<EmailPayload>(
    "send-email",
    { to: "webhook@example.com", subject: "Outage Notification", simulateOutage: true },
    { priority: 10, maxAttempts: 2 },
  );

  worker.start();
  // Wait for all immediate, retry, and dead-letter cycles to settle
  await new Promise((resolve) => setTimeout(resolve, 350));
  await worker.waitForIdle();

  console.log("\nExecution sequence (priority + retries):");
  for (const step of executionOrder) {
    console.log(`  -> ${step}`);
  }

  console.log("\n2. Inspecting dead-letter queue and replaying after downstream recovery:");
  const dlqItems = store.listDeadLetters();
  console.log(`Dead-letter count: ${dlqItems.length}`);

  downstreamHealthy = true;
  for (const entry of dlqItems) {
    const replayed = store.replayDeadLetter(entry.id, { priority: 50 });
    console.log(
      `[replayed]  dlqId=${entry.id.slice(0, 8)} -> newJobId=${replayed.id.slice(0, 8)} status=${replayed.status}`,
    );
  }

  await worker.waitForIdle();
  await worker.stop();

  console.log("\n3. Final Queue & Worker Stats:");
  console.log(JSON.stringify(worker.getStats(), null, 2));
  store.close();
}

await runDemo();
