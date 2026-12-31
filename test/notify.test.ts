import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { setTimeout as pause } from "node:timers/promises";
import { test } from "node:test";
import pg from "pg";
import { enqueue } from "../src/queue.js";
import { migrate } from "../src/schema.js";
import { runWorker } from "../src/worker.js";
import { JobWakeSignal } from "../src/wake.js";

const pool = new pg.Pool({ database: "bolt_test", max: 1 });
await migrate(pool);
const queues: string[] = [];
function testQueue() {
  const queue = `notify-test-${randomUUID()}`;
  queues.push(queue);
  return queue;
}
function listenerPool() {
  return new pg.Pool({ database: "bolt_test", max: 1, connectionTimeoutMillis: 1000 });
}
async function waitFor(condition: () => boolean | Promise<boolean>, ms = 2000) {
  const deadline = Date.now() + ms;
  while (!(await condition()) && Date.now() < deadline) await pause(10);
  assert.ok(await condition(), "condition did not become true");
}
async function savedJob(id: string) {
  return (await pool.query("SELECT * FROM bolt.jobs WHERE id = $1", [id])).rows[0];
}

test("migration is idempotent and preserves existing jobs", async () => {
  const added = await enqueue(pool, testQueue(), { quoteId: 1 });
  await migrate(pool);
  await migrate(pool);
  const version = await pool.query("SELECT version FROM bolt.schema_version");
  assert.equal(version.rows[0].version, 4);
  assert.equal((await savedJob(added.id)).status, "pending");
});

test("committed enqueue notifies; rollback does not", async () => {
  const listeners = listenerPool();
  const listener = await listeners.connect();
  const queue = testQueue();
  const key = createHash("sha256").update(queue).digest("hex");
  let count = 0;
  listener.on("notification", message => {
    if (message.channel === "bolt_jobs" && message.payload === key) count++;
  });
  try {
    await listener.query("LISTEN bolt_jobs");
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await enqueue(pool, queue, {}, { client });
      await pause(30);
      assert.equal(count, 0);
      await client.query("ROLLBACK");
      await pause(30);
      assert.equal(count, 0);

      await client.query("BEGIN");
      await enqueue(pool, queue, {}, { client });
      await enqueue(pool, queue, {}, { client });
      await pause(30);
      assert.equal(count, 0);
      await client.query("COMMIT");
      await waitFor(() => count === 1);
      await pause(30);
      assert.equal(count, 1, "same queue notifications coalesce in one transaction");
    } finally {
      await client.query("ROLLBACK");
      client.release();
    }
  } finally {
    listener.release(true);
    await listeners.end();
  }
});

test("large and non-ASCII queue names still notify without oversized payloads", async () => {
  const listeners = listenerPool();
  const listener = await listeners.connect();
  const queue = testQueue() + "é".repeat(5000);
  queues.push(queue);
  const key = createHash("sha256").update(queue).digest("hex");
  let notified = false;
  listener.on("notification", message => {
    if (message.channel === "bolt_jobs" && message.payload === key) notified = true;
  });
  try {
    await listener.query("LISTEN bolt_jobs");
    await enqueue(pool, queue, {});
    await waitFor(() => notified);
  } finally {
    listener.release(true);
    await listeners.end();
  }
});

test("notification latch remembers a signal before the worker waits", async () => {
  const wake = new JobWakeSignal();
  wake.notify();
  const timeout = AbortSignal.timeout(1000);
  await wake.wait(60000, timeout);
  assert.equal(timeout.aborted, false);
});

test("notification interrupts the idle timer", async () => {
  const wake = new JobWakeSignal();
  const timeout = AbortSignal.timeout(1000);
  const waiting = wake.wait(60000, timeout);
  wake.notify();
  await waiting;
  assert.equal(timeout.aborted, false);
});

test("listen wakes an idle worker long before its next poll with max-one query pool", { timeout: 7000 }, async () => {
  const listeners = listenerPool();
  const queue = testQueue();
  const controller = new AbortController();
  const timeout = AbortSignal.timeout(5000);
  let emptyClaims = 0;
  let handled = 0;
  const monitored = new Proxy(pool, {
    get(target, property) {
      if (property === "query") {
        return async (sql: string, values: unknown[]) => {
          const result = await target.query(sql, values);
          if (sql.includes("WITH next_job") && result.rows.length === 0) emptyClaims++;
          return result;
        };
      }
      return Reflect.get(target, property);
    },
  });
  const worker = runWorker(monitored, queue, "w", () => {
    handled++;
    controller.abort();
  }, {
    notificationPool: listeners,
    pollIntervalMs: 60000,
    signal: AbortSignal.any([controller.signal, timeout])
  });
  try {
    // There is one initial check and another after LISTEN is established.
    // This avoids passing merely because the initial subscription woke us.
    await waitFor(() => emptyClaims >= 2);
    const added = await enqueue(pool, queue, { quoteId: 1 });
    await worker;
    assert.equal(timeout.aborted, false);
    assert.equal(handled, 1);
    assert.equal((await savedJob(added.id)).status, "completed");
    await waitFor(() => listeners.totalCount === 0);
  } finally {
    controller.abort();
    await worker;
    await listeners.end();
  }
});

test("worker still polls if listener pool is unavailable", { timeout: 5000 }, async () => {
  const listeners = listenerPool();
  await listeners.end();
  const queue = testQueue();
  const controller = new AbortController();
  const timeout = AbortSignal.timeout(3000);
  let handled = 0;
  const worker = runWorker(pool, queue, "w", () => {
    handled++;
    controller.abort();
  }, { notificationPool: listeners, pollIntervalMs: 20,
    signal: AbortSignal.any([controller.signal, timeout]) });
  try {
    await pause(50);
    const added = await enqueue(pool, queue, {});
    await worker;
    assert.equal(handled, 1);
    assert.equal((await savedJob(added.id)).status, "completed");
  } finally {
    controller.abort();
    await worker;
  }
});

test("worker keeps polling after its dedicated listener disconnects", { timeout: 6000 }, async () => {
  const listeners = listenerPool();
  const queue = testQueue();
  let listenerPid: number | undefined;
  listeners.on("acquire", client => { listenerPid = client.processID; });
  const controller = new AbortController();
  const timeout = AbortSignal.timeout(4000);
  const worker = runWorker(pool, queue, "w", () => controller.abort(), {
    notificationPool: listeners,
    pollIntervalMs: 20,
    signal: AbortSignal.any([controller.signal, timeout])
  });
  try {
    await waitFor(() => listenerPid !== undefined);
    await waitFor(async () => {
      const result = await pool.query(
        "SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND query = 'LISTEN bolt_jobs' AND state = 'idle'",
        [listenerPid]
      );
      return result.rows.length === 1;
    });
    // Only terminate the backend just acquired from this test's listener pool.
    assert.equal((await pool.query("SELECT pg_terminate_backend($1) AS stopped", [listenerPid])).rows[0].stopped, true);
    await waitFor(() => listeners.totalCount === 0);
    const added = await enqueue(pool, queue, {});
    await worker;
    assert.equal(timeout.aborted, false);
    assert.equal((await savedJob(added.id)).status, "completed");
  } finally {
    controller.abort();
    await worker;
    await listeners.end();
  }
});

test("a pending listener checkout does not block polling or stop", { timeout: 5000 }, async () => {
  const listeners = listenerPool();
  const occupied = await listeners.connect();
  const queue = testQueue();
  const controller = new AbortController();
  const timeout = AbortSignal.timeout(3000);
  const worker = runWorker(pool, queue, "w", () => controller.abort(), {
    notificationPool: listeners,
    pollIntervalMs: 20,
    signal: AbortSignal.any([controller.signal, timeout])
  });
  try {
    const added = await enqueue(pool, queue, {});
    await worker;
    assert.equal(timeout.aborted, false);
    assert.equal((await savedJob(added.id)).status, "completed");
  } finally {
    controller.abort();
    await worker;
    occupied.release();
    await listeners.end();
  }
});

test("scheduled job is found by fallback polling when it becomes due", { timeout: 5000 }, async () => {
  const listeners = listenerPool();
  const queue = testQueue();
  const controller = new AbortController();
  const timeout = AbortSignal.timeout(3000);
  const added = await enqueue(pool, queue, {}, { runAt: new Date(Date.now() + 150) });
  const worker = runWorker(pool, queue, "w", () => controller.abort(), {
    notificationPool: listeners, pollIntervalMs: 20,
    signal: AbortSignal.any([controller.signal, timeout])
  });
  try {
    await worker;
    assert.equal(timeout.aborted, false);
    assert.equal((await savedJob(added.id)).status, "completed");
  } finally {
    controller.abort();
    await worker;
    await listeners.end();
  }
});

test("rejects sharing the same pool for listening and job queries", async () => {
  await assert.rejects(runWorker(pool, testQueue(), "w", () => {}, { notificationPool: pool }),
    /must be separate/);
});

test.after(async () => {
  try {
    await pool.query("DELETE FROM bolt.jobs WHERE queue = ANY($1::text[])", [queues]);
  } finally {
    await pool.end();
  }
});
