import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as pause } from "node:timers/promises";
import { test } from "node:test";
import pg from "pg";
import { enqueue, claimNextJob } from "../src/queue.js";
import { migrate } from "../src/schema.js";
import { recoverStalledJobs, renewJobLease } from "../src/lease.js";
import { processNextJob, runWorker, LostJobOwnershipError } from "../src/worker.js";

const pool = new pg.Pool({ database: "bolt_test", max: 5 });
await migrate(pool);
const queues: string[] = [];
function testQueue() {
  const queue = `recovery-test-${randomUUID()}`;
  queues.push(queue);
  return queue;
}
async function savedJob(id: string) {
  return (await pool.query("SELECT * FROM bolt.jobs WHERE id = $1", [id])).rows[0];
}
async function expire(id: string) {
  await pool.query("UPDATE bolt.jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", [id]);
}
async function waitFor(condition: () => boolean | Promise<boolean>, ms = 2000) {
  const deadline = Date.now() + ms;
  while (!(await condition()) && Date.now() < deadline) await pause(10);
  assert.ok(await condition(), "condition did not become true");
}

test("recovery requeues an expired claim without incrementing its attempts", async () => {
  const queue = testQueue();
  const added = await enqueue(pool, queue, { quoteId: 123 });
  const first = await claimNextJob(pool, queue, "worker-A");
  assert.ok(first.lease_expires_at instanceof Date);
  await expire(added.id);
  assert.deepEqual(await recoverStalledJobs(pool, queue), [{ id: added.id, status: "pending" }]);
  const pending = await savedJob(added.id);
  assert.equal(pending.attempts, 1);
  assert.equal(pending.status, "pending");
  assert.equal(pending.last_error, "Worker lease expired");
  assert.equal(pending.locked_by, null);
  assert.equal(pending.locked_at, null);
  assert.equal(pending.lease_expires_at, null);
  const second = await claimNextJob(pool, queue, "worker-B");
  assert.equal(second.id, added.id);
  assert.equal(second.attempts, 2);
  assert.equal(second.locked_by, "worker-B");
});

test("recovery fails an expired final attempt instead of leaving unclaimable pending work", async () => {
  const queue = testQueue();
  const added = await enqueue(pool, queue, {}, { maxAttempts: 1 });
  await claimNextJob(pool, queue, "worker-A");
  await expire(added.id);
  assert.deepEqual(await recoverStalledJobs(pool, queue), [{ id: added.id, status: "failed" }]);
  const failed = await savedJob(added.id);
  assert.equal(failed.attempts, 1);
  assert.equal(failed.lease_expires_at, null);
  assert.equal(failed.locked_by, null);
  assert.equal(await claimNextJob(pool, queue, "worker-B"), null);
});

test("recovery leaves live leases, pending jobs and other queues untouched", async () => {
  const queue = testQueue();
  const other = testQueue();
  const live = await enqueue(pool, queue, {});
  await claimNextJob(pool, queue, "worker-A");
  const pending = await enqueue(pool, queue, {});
  const foreign = await enqueue(pool, other, {});
  await claimNextJob(pool, other, "worker-B");
  await expire(foreign.id);
  assert.deepEqual(await recoverStalledJobs(pool, queue), []);
  assert.equal((await savedJob(live.id)).status, "running");
  assert.equal((await savedJob(pending.id)).status, "pending");
  assert.equal((await savedJob(foreign.id)).status, "running");
});

test("two concurrent recoverers cannot recover the same job", async () => {
  const queue = testQueue();
  for (let i = 0; i < 8; i++) {
    const added = await enqueue(pool, queue, { n: i });
    await claimNextJob(pool, queue, "worker-A");
    await expire(added.id);
  }
  const recovered = (await Promise.all([
    recoverStalledJobs(pool, queue, 4),
    recoverStalledJobs(pool, queue, 4)
  ])).flat();
  assert.equal(recovered.length, 8);
  assert.equal(new Set(recovered.map(row => row.id)).size, 8);
  assert.deepEqual(await recoverStalledJobs(pool, queue), []);
});

test("a locked expired row is skipped without delaying other recovery", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const first = await enqueue(pool, queue, {});
  await claimNextJob(pool, queue, "worker-A");
  const second = await enqueue(pool, queue, {});
  await claimNextJob(pool, queue, "worker-A");
  await expire(first.id);
  await expire(second.id);
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query("SELECT id FROM bolt.jobs WHERE id = $1 FOR UPDATE", [first.id]);
    assert.deepEqual(await recoverStalledJobs(pool, queue), [{ id: second.id, status: "pending" }]);
    await client.query("ROLLBACK");
    assert.deepEqual(await recoverStalledJobs(pool, queue), [{ id: first.id, status: "pending" }]);
  } finally {
    await client.query("ROLLBACK");
    client.release();
  }
});

for (const failed of [false, true]) {
  test(`an old ${failed ? "failed" : "successful"} handler cannot overwrite a recovered attempt`, async () => {
    const queue = testQueue();
    const added = await enqueue(pool, queue, {});
    await assert.rejects(processNextJob(pool, queue, "same-worker-id", async (_payload, claimed) => {
      await expire(added.id);
      await recoverStalledJobs(pool, queue);
      const newer = await claimNextJob(pool, queue, "same-worker-id");
      assert.equal(newer.attempts, 2);
      assert.equal(await renewJobLease(pool, added.id, "same-worker-id", claimed.attempts), false);
      if (failed) throw new Error("old handler failed");
    }), LostJobOwnershipError);
    const row = await savedJob(added.id);
    assert.equal(row.status, "running");
    assert.equal(row.attempts, 2);
    assert.equal(row.last_error, "Worker lease expired");
  });
}

test("expired but unrecovered job can still finish without duplicate work", async () => {
  const queue = testQueue();
  const added = await enqueue(pool, queue, {});
  assert.deepEqual(await processNextJob(pool, queue, "w", async () => {
    await expire(added.id);
  }), { jobId: added.id, status: "completed" });
  assert.equal((await savedJob(added.id)).lease_expires_at, null);
});

test("heartbeats keep a long-running handler's lease alive", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const added = await enqueue(pool, queue, {});
  await processNextJob(pool, queue, "w", async () => {
    const initial = (await savedJob(added.id)).lease_expires_at.getTime();
    await pause(650);
    const alive = await savedJob(added.id);
    assert.ok(alive.lease_expires_at.getTime() > initial + 300);
    assert.deepEqual(await recoverStalledJobs(pool, queue), []);
  }, { leaseDurationMs: 500, heartbeatIntervalMs: 20 });
  const completed = await savedJob(added.id);
  assert.equal(completed.status, "completed");
  assert.equal(completed.lease_expires_at, null);
});

test("a transient renewal failure is retried and lease ownership survives", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const added = await enqueue(pool, queue, {});
  let renewals = 0;
  const intermittent = new Proxy(pool, {
    get(target, property) {
      if (property === "query") {
        return (query: any, values: unknown[]) => {
          if (query?.text?.includes("SET lease_expires_at = clock_timestamp()")) {
            renewals++;
            if (renewals === 1) return Promise.reject(new Error("temporary heartbeat error"));
            return target.query(query);
          }
          return target.query(query, values);
        };
      }
      return Reflect.get(target, property);
    }
  });
  await processNextJob(intermittent, queue, "w", async () => {
    const initial = (await savedJob(added.id)).lease_expires_at.getTime();
    await waitFor(async () => (await savedJob(added.id)).lease_expires_at.getTime() > initial);
    assert.ok(renewals >= 2);
    assert.deepEqual(await recoverStalledJobs(pool, queue), []);
  }, { leaseDurationMs: 1000, heartbeatIntervalMs: 20 });
  assert.equal((await savedJob(added.id)).status, "completed");
});

test("a timed-out renewal leaves enough time for a second heartbeat before expiry", { timeout: 7000 }, async () => {
  const queue = testQueue();
  const added = await enqueue(pool, queue, {});
  let renewals = 0;
  const slow = new Proxy(pool, {
    get(target, property) {
      if (property === "query") {
        return async (query: any, values: unknown[]) => {
          if (query?.text?.includes("SET lease_expires_at = clock_timestamp()")) {
            renewals++;
            if (renewals === 1) {
              await pause(query.query_timeout);
              throw new Error("simulated renewal timeout");
            }
            return target.query(query);
          }
          return target.query(query, values);
        };
      }
      return Reflect.get(target, property);
    }
  });
  await processNextJob(slow, queue, "w", async () => {
    const original = (await savedJob(added.id)).lease_expires_at;
    await waitFor(async () => (await savedJob(added.id)).lease_expires_at.getTime() > original.getTime(), 4500);
    assert.ok(renewals >= 2);
    const result = await pool.query("SELECT now() < $1::timestamptz AS before_expiry", [original]);
    assert.equal(result.rows[0].before_expiry, true);
  }, { leaseDurationMs: 3000 });
  assert.equal((await savedJob(added.id)).status, "completed");
});

test("runWorker recovers a crashed worker's job on startup", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const added = await enqueue(pool, queue, {});
  await claimNextJob(pool, queue, "crashed");
  await expire(added.id);
  const controller = new AbortController();
  await runWorker(pool, queue, "replacement", (_payload, job) => {
    assert.equal(job.attempts, 2);
    controller.abort();
  }, { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(3000)]) });
  assert.equal((await savedJob(added.id)).status, "completed");
});

test("runWorker schedules recovery even during a long idle poll", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const added = await enqueue(pool, queue, {});
  await claimNextJob(pool, queue, "crashed");
  const controller = new AbortController();
  const worker = runWorker(pool, queue, "replacement", () => controller.abort(), {
    pollIntervalMs: 60000, recoveryIntervalMs: 30,
    signal: AbortSignal.any([controller.signal, AbortSignal.timeout(3000)])
  });
  try {
    await pause(60);
    await expire(added.id);
    await worker;
    assert.equal((await savedJob(added.id)).status, "completed");
  } finally {
    controller.abort();
    await worker;
  }
});

test("worker continues after an old handler loses its claim", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const added = await enqueue(pool, queue, {});
  const controller = new AbortController();
  let lost = 0;
  await runWorker(pool, queue, "w", async (_payload, job) => {
    if (job.attempts === 1) {
      await expire(added.id);
      await recoverStalledJobs(pool, queue);
    } else {
      controller.abort();
    }
  }, {
    signal: AbortSignal.any([controller.signal, AbortSignal.timeout(3000)]),
    onLostOwnership: () => { lost++; }
  });
  assert.equal(lost, 1);
  assert.equal((await savedJob(added.id)).status, "completed");
  assert.equal((await savedJob(added.id)).attempts, 2);
});

test("invalid lease and heartbeat options fail before claiming a job", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {});
  await assert.rejects(claimNextJob(pool, queue, "w", { leaseDurationMs: 0 }), RangeError);
  await assert.rejects(processNextJob(pool, queue, "w", () => {}, {
    leaseDurationMs: 100, heartbeatIntervalMs: 70
  }), RangeError);
  assert.equal((await savedJob(job.id)).status, "pending");
});

test.after(async () => {
  try {
    await pool.query("DELETE FROM bolt.jobs WHERE queue = ANY($1::text[])", [queues]);
  } finally {
    await pool.end();
  }
});
