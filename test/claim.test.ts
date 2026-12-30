import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import pg from "pg";
import { claimNextJob, enqueue } from "../src/queue.js";
import { migrate } from "../src/schema.js";

const pool = new pg.Pool({ database: "bolt_test", max: 5 });
await migrate(pool);
const queues: string[] = [];
function testQueue() {
  const queue = `claim-test-${randomUUID()}`;
  queues.push(queue);
  return queue;
}

test("returns null when there are no eligible jobs", async () => {
  assert.equal(await claimNextJob(pool, testQueue(), "worker-1"), null);
});

test("claims a job and records the worker and attempt", async () => {
  const queue = testQueue();
  const added = await enqueue(pool, queue, { quoteId: 42 });
  const claimed = await claimNextJob(pool, queue, "worker-1");
  assert.ok(claimed);
  assert.equal(claimed.id, added.id);
  assert.equal(claimed.status, "running");
  assert.equal(claimed.locked_by, "worker-1");
  assert.equal(claimed.attempts, 1);
  assert.ok(claimed.locked_at);
  assert.deepEqual(claimed.payload, { quoteId: 42 });
  assert.equal(await claimNextJob(pool, queue, "worker-2"), null);
});

test("does not claim a scheduled or exhausted job", async () => {
  const queue = testQueue();
  await enqueue(pool, queue, {}, { runAt: new Date(Date.now() + 60 * 60 * 1000) });
  const exhausted = await enqueue(pool, queue, {}, { maxAttempts: 1 });
  await pool.query("UPDATE bolt.jobs SET attempts = max_attempts WHERE id = $1", [exhausted.id]);
  assert.equal(await claimNextJob(pool, queue, "worker-1"), null);
});

test("only claims jobs in the requested queue", async () => {
  const requested = testQueue();
  const other = testQueue();
  await enqueue(pool, other, {});
  assert.equal(await claimNextJob(pool, requested, "worker-1"), null);
  assert.ok(await claimNextJob(pool, other, "worker-1"));
});

test("chooses highest priority, then earliest run time, then lowest ID", async () => {
  const queue = testQueue();
  const earlier = new Date(Date.now() - 60000);
  const later = new Date(Date.now() - 30000);
  await enqueue(pool, queue, {}, { priority: 1, runAt: earlier });
  await enqueue(pool, queue, {}, { priority: 2, runAt: later });
  const first = await enqueue(pool, queue, {}, { priority: 2, runAt: earlier });
  const second = await enqueue(pool, queue, {}, { priority: 2, runAt: earlier });
  assert.equal((await claimNextJob(pool, queue, "worker-1"))?.id, first.id);
  assert.equal((await claimNextJob(pool, queue, "worker-1"))?.id, second.id);
});

test("four concurrent workers cannot claim the same job", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {});
  const claims = await Promise.all(
    ["worker-1", "worker-2", "worker-3", "worker-4"].map((workerId) =>
      claimNextJob(pool, queue, workerId)
    )
  );
  const winners = claims.filter((claim) => claim !== null);
  assert.equal(winners.length, 1);
  assert.equal(winners[0].id, job.id);
  const saved = await pool.query("SELECT attempts FROM bolt.jobs WHERE id = $1", [job.id]);
  assert.equal(saved.rows[0].attempts, 1);
});

test("many workers claim many jobs exactly once", async () => {
  const queue = testQueue();
  for (let i = 0; i < 20; i++) {
    await enqueue(pool, queue, { jobNumber: i });
  }
  const claimedIds = new Set<string>();
  const workers = ["worker-1", "worker-2", "worker-3", "worker-4"];
  await Promise.all(
    workers.map(async (workerId) => {
      while (true) {
        const job = await claimNextJob(pool, queue, workerId);
        if (!job) break;
        assert.ok(!claimedIds.has(job.id), `Job ${job.id} was claimed twice`);
        claimedIds.add(job.id);
      }
    })
  );
  assert.equal(claimedIds.size, 20);
});

test.after(async () => {
  try {
    await pool.query("DELETE FROM bolt.jobs WHERE queue = ANY($1::text[])", [queues]);
  } finally {
    await pool.end();
  }
});
