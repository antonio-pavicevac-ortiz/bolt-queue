import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import pg from "pg";
import { enqueue } from "../src/queue.js";
import { recoverStalledJobs } from "../src/lease.js";
import { retryJob } from "../src/retry.js";
import { migrate } from "../src/schema.js";
import { LostJobOwnershipError, processNextJob } from "../src/worker.js";

const pool = new pg.Pool({ database: "bolt_test" });
await migrate(pool);

// A handler the test can hold open, then finish when it chooses.
function heldHandler() {
  let started!: () => void;
  let finish!: () => void;
  const hasStarted = new Promise<void>(resolve => { started = resolve; });
  const canFinish = new Promise<void>(resolve => { finish = resolve; });
  return { hasStarted, finish, handler: async () => { started(); await canFinish; } };
}

test("a stuck handler cannot overwrite a job that was retried", async () => {
  const queue = `retry-test-${randomUUID()}`;
  const old = heldHandler();
  const fresh = heldHandler();
  const running: Promise<unknown>[] = [];
  try {
    const { id } = await enqueue(pool, queue, {}, { maxAttempts: 1 });
    const status = async () =>
      (await pool.query("SELECT status FROM bolt.jobs WHERE id = $1", [id])).rows[0].status;

    // 1. worker-1 claims the job (attempt 1), then gets stuck.
    const oldRun = processNextJob(pool, queue, "worker-1", old.handler);
    running.push(oldRun);
    await old.hasStarted;

    // 2. Its lease expires. That was the last attempt, so recovery fails the job.
    await pool.query("UPDATE bolt.jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", [id]);
    await recoverStalledJobs(pool, queue);
    assert.equal(await status(), "failed");

    // 3. Someone retries it. A restarted worker-1 claims it, as attempt 1 again.
    assert.equal(await retryJob(pool, id), true);
    const freshRun = processNextJob(pool, queue, "worker-1", fresh.handler);
    running.push(freshRun);
    await fresh.hasStarted;

    // 4. The stuck handler finally finishes. It must not touch the new run.
    old.finish();
    await assert.rejects(oldRun, LostJobOwnershipError);
    assert.equal(await status(), "running");

    fresh.finish();
    assert.deepEqual(await freshRun, { jobId: id, status: "completed" });
  } finally {
    old.finish();
    fresh.finish();
    await Promise.allSettled(running);
    await pool.query("DELETE FROM bolt.jobs WHERE queue = $1", [queue]);
  }
});

test.after(() => pool.end());
