import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import pg from "pg";
import { claimNextJob, enqueue } from "../src/queue.js";
import { migrate } from "../src/schema.js";
import { processNextJob, runWorker } from "../src/worker.js";

const pool = new pg.Pool({ database: "bolt_test", max: 1 });
await migrate(pool);
const queues: string[] = [];
function testQueue() {
  const queue = `worker-test-${randomUUID()}`;
  queues.push(queue);
  return queue;
}

async function savedJob(id: string) {
  return (await pool.query("SELECT * FROM bolt.jobs WHERE id = $1", [id])).rows[0];
}

test("an empty queue does not invoke a handler", async () => {
  assert.equal(await processNextJob(pool, testQueue(), "worker-1", () => {
    assert.fail("handler should not run");
  }), null);
});

test("runs handler with payload, releases connection and records completion", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, { quoteId: 123 });
  const outcome = await processNextJob(pool, queue, "worker-1", async (payload, claimed) => {
    assert.deepEqual(payload, { quoteId: 123 });
    assert.equal(claimed.id, job.id);
    // Pool max is one: this can only run if the claim released its connection.
    const running = await savedJob(job.id);
    assert.equal(running.status, "running");
    assert.match(running.locked_by, /^worker-1#[0-9a-f-]{36}$/);
  });
  assert.deepEqual(outcome, { jobId: job.id, status: "completed" });
  const saved = await savedJob(job.id);
  assert.equal(saved.status, "completed");
  assert.equal(saved.attempts, 1);
  assert.equal(saved.locked_by, null);
  assert.equal(saved.locked_at, null);
  assert.equal(saved.last_error, null);
});

test("a failed attempt is rescheduled and can complete later", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {}, { maxAttempts: 2 });
  const outcome = await processNextJob(pool, queue, "worker-1", () => {
    throw new Error("PDF service unavailable");
  }, { retryDelayMs: 60000 });
  assert.deepEqual(outcome, { jobId: job.id, status: "retried" });
  const retry = await savedJob(job.id);
  assert.equal(retry.status, "pending");
  assert.equal(retry.attempts, 1);
  assert.equal(retry.last_error, "PDF service unavailable");
  assert.equal(retry.locked_by, null);
  assert.equal(retry.locked_at, null);
  assert.equal((await pool.query("SELECT run_at > now() AS future FROM bolt.jobs WHERE id = $1", [job.id])).rows[0].future, true);
  assert.equal(await claimNextJob(pool, queue, "worker-2"), null);
  await pool.query("UPDATE bolt.jobs SET run_at = now() WHERE id = $1", [job.id]);
  assert.deepEqual(await processNextJob(pool, queue, "worker-2", () => {}),
    { jobId: job.id, status: "completed" });
  const completed = await savedJob(job.id);
  assert.equal(completed.attempts, 2);
  assert.equal(completed.last_error, null);
});

test("the final failure becomes terminal", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {}, { maxAttempts: 1 });
  assert.deepEqual(await processNextJob(pool, queue, "worker-1", () => {
    throw "service unavailable";
  }), { jobId: job.id, status: "failed" });
  const saved = await savedJob(job.id);
  assert.equal(saved.status, "failed");
  assert.equal(saved.last_error, "service unavailable");
  assert.equal(saved.attempts, 1);
  assert.equal(saved.locked_by, null);
  assert.equal(saved.locked_at, null);
  assert.equal(await claimNextJob(pool, queue, "worker-2"), null);
});

test("a retry increments attempts until the configured limit", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {}, { maxAttempts: 2 });
  const handler = () => { throw new Error("still unavailable"); };
  assert.equal((await processNextJob(pool, queue, "w", handler, { retryDelayMs: 0 }))?.status, "retried");
  assert.equal((await processNextJob(pool, queue, "w", handler, { retryDelayMs: 0 }))?.status, "failed");
  assert.equal((await savedJob(job.id)).attempts, 2);
});

test("handler error with NUL can still be recorded", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {}, { maxAttempts: 1 });
  await processNextJob(pool, queue, "w", () => { throw new Error("bad\0data"); });
  assert.equal((await savedJob(job.id)).last_error, "bad\uFFFDdata");
});

test("unprintable thrown object can still be recorded", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {}, { maxAttempts: 1 });
  await processNextJob(pool, queue, "w", () => { throw { toString() { throw new Error("bad"); } }; });
  assert.equal((await savedJob(job.id)).last_error, "Job handler threw an unprintable error");
});

for (const reject of [false, true]) {
  test(`a stale ${reject ? "failed" : "successful"} handler cannot overwrite a newer claim`, async () => {
    const queue = testQueue();
    const job = await enqueue(pool, queue, {});
    await assert.rejects(processNextJob(pool, queue, "w", async () => {
      // Simulate recovery and a newer claim by the same worker ID.
      await pool.query("UPDATE bolt.jobs SET attempts = attempts + 1 WHERE id = $1", [job.id]);
      if (reject) throw new Error("old attempt");
    }), /Lost ownership/);
    const saved = await savedJob(job.id);
    assert.equal(saved.status, "running");
    assert.equal(saved.attempts, 2);
    assert.equal(saved.last_error, null);
  });
}

test("a database failure after successful handler execution is not treated as a handler failure", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {});
  const dbError = new Error("database connection lost during completion");
  // Keep the claim and other queries real; inject an error at the completion boundary.
  const unavailable = new Proxy(pool, {
    get(target, property) {
      if (property === "query") {
        return (sql: string, values: unknown[]) => {
          if (sql.includes("SET status = 'completed'")) return Promise.reject(dbError);
          return target.query(sql, values);
        };
      }
      return Reflect.get(target, property);
    }
  });
  await assert.rejects(processNextJob(unavailable, queue, "w", () => {}), dbError);
  const saved = await savedJob(job.id);
  assert.equal(saved.status, "running");
  assert.equal(saved.attempts, 1);
  assert.equal(saved.last_error, null);
});

test("two workers execute distinct jobs concurrently", { timeout: 5000 }, async () => {
  const queue = testQueue();
  await enqueue(pool, queue, { n: 1 });
  await enqueue(pool, queue, { n: 2 });
  const seen = new Set<string>();
  let release!: () => void;
  const bothStarted = new Promise<void>(resolve => { release = resolve; });
  const handler = async (_payload: unknown, job: { id: string }) => {
    assert.ok(!seen.has(job.id));
    seen.add(job.id);
    if (seen.size === 2) release();
    await bothStarted;
  };
  const results = await Promise.all([
    processNextJob(pool, queue, "w1", handler),
    processNextJob(pool, queue, "w2", handler)
  ]);
  assert.equal(seen.size, 2);
  assert.ok(results.every(result => result?.status === "completed"));
});

test("runWorker drains jobs and stops when requested", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const first = await enqueue(pool, queue, { n: 1 });
  const second = await enqueue(pool, queue, { n: 2 });
  const next = await enqueue(pool, queue, { n: 3 });
  const controller = new AbortController();
  const seen: unknown[] = [];
  await runWorker(pool, queue, "w", async (payload) => {
    seen.push(payload);
    if (seen.length === 2) controller.abort();
  }, { signal: controller.signal, pollIntervalMs: 60000 });
  assert.deepEqual(seen, [{ n: 1 }, { n: 2 }]);
  assert.equal((await savedJob(first.id)).status, "completed");
  assert.equal((await savedJob(second.id)).status, "completed");
  assert.equal((await savedJob(next.id)).status, "pending");
});

test("runWorker survives a handler failure and completes the retry", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {}, { maxAttempts: 2 });
  const controller = new AbortController();
  const attempts: number[] = [];
  await runWorker(pool, queue, "w", (_payload, claimed) => {
    attempts.push(claimed.attempts);
    if (claimed.attempts === 1) throw new Error("temporary failure");
    controller.abort();
  }, { retryDelayMs: 0, pollIntervalMs: 20, signal: controller.signal });
  assert.deepEqual(attempts, [1, 2]);
  const saved = await savedJob(job.id);
  assert.equal(saved.status, "completed");
  assert.equal(saved.attempts, 2);
  assert.equal(saved.last_error, null);
});

test("an already aborted worker leaves jobs pending", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {});
  const controller = new AbortController();
  controller.abort();
  await runWorker(pool, queue, "w", () => assert.fail("unexpected claim"), { signal: controller.signal });
  assert.equal((await savedJob(job.id)).status, "pending");
});

test("rejects an invalid polling or retry interval", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {});
  await assert.rejects(runWorker(pool, queue, "w", () => {}, { pollIntervalMs: 0 }), RangeError);
  await assert.rejects(processNextJob(pool, queue, "w", () => {}, { retryDelayMs: -1 }), RangeError);
  assert.equal((await savedJob(job.id)).status, "pending");
});

test("worker polls for a job added while idle", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const controller = new AbortController();
  const worker = runWorker(pool, queue, "w", () => controller.abort(),
    { pollIntervalMs: 20, signal: controller.signal });
  try {
    await new Promise(resolve => setTimeout(resolve, 50));
    const job = await enqueue(pool, queue, { n: 1 });
    await worker;
    assert.equal((await savedJob(job.id)).status, "completed");
  } finally {
    controller.abort();
    await worker;
  }
});

test("abort wakes an idle worker promptly", { timeout: 5000 }, async () => {
  const controller = new AbortController();
  const worker = runWorker(pool, testQueue(), "w", () => assert.fail("unexpected job"),
    { pollIntervalMs: 60000, signal: controller.signal });
  await new Promise(resolve => setTimeout(resolve, 50));
  controller.abort();
  await worker;
});

test.after(async () => {
  try {
    await pool.query("DELETE FROM bolt.jobs WHERE queue = ANY($1::text[])", [queues]);
  } finally {
    await pool.end();
  }
});
