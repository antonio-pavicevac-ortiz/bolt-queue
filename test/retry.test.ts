import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { enqueue } from "../src/queue.js";
import { recoverStalledJobs } from "../src/lease.js";
import { retryJob } from "../src/retry.js";
import { migrate } from "../src/schema.js";
import { LostJobOwnershipError, processNextJob } from "../src/worker.js";

const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
const pool = new pg.Pool({ database: "bolt_test" });
await migrate(pool);

function runRetry(args: string[], databaseUrl = "postgresql://localhost/bolt_test") {
  const env = { ...process.env, DATABASE_URL: databaseUrl };
  const result = spawnSync(process.execPath, [cli, "retry", ...args], { env, encoding: "utf8", timeout: 15000 });
  assert.ifError(result.error);
  return result;
}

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
    await Promise.race([old.hasStarted, oldRun]);

    // 2. Its lease expires. That was the last attempt, so recovery fails the job.
    await pool.query("UPDATE bolt.jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", [id]);
    await recoverStalledJobs(pool, queue);
    assert.equal(await status(), "failed");

    // 3. Someone retries it. A restarted worker-1 claims it, as attempt 1 again.
    assert.equal(await retryJob(pool, id), true);
    const freshRun = processNextJob(pool, queue, "worker-1", fresh.handler);
    running.push(freshRun);
    // Also stop waiting if nothing was claimed, so a bug fails instead of hanging.
    await Promise.race([fresh.hasStarted, freshRun]);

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

test("retry gives a failed job a fresh start and it can then complete", async () => {
  const queue = `retry-test-${randomUUID()}`;
  try {
    const { id } = await enqueue(pool, queue, {}, { maxAttempts: 2 });
    const fail = () => { throw new Error("email service down"); };
    await processNextJob(pool, queue, "worker-1", fail, { retryDelayMs: 0 });
    assert.deepEqual(await processNextJob(pool, queue, "worker-1", fail, { retryDelayMs: 0 }),
      { jobId: id, status: "failed" });
    // A run time in the future proves that retry makes the job ready now.
    await pool.query("UPDATE bolt.jobs SET run_at = now() + interval '1 day' WHERE id = $1", [id]);

    const result = runRetry([id]);
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, new RegExp(`Job ${id} is back in line`));

    const saved = await pool.query(
      "SELECT status, attempts, max_attempts, last_error FROM bolt.jobs WHERE id = $1", [id]);
    assert.deepEqual(saved.rows[0],
      { status: "pending", attempts: 0, max_attempts: 2, last_error: "email service down" });
    assert.deepEqual(await processNextJob(pool, queue, "worker-1", () => {}), { jobId: id, status: "completed" });
  } finally {
    await pool.query("DELETE FROM bolt.jobs WHERE queue = $1", [queue]);
  }
});

test("retry leaves pending, running and completed jobs alone", async () => {
  const queue = `retry-test-${randomUUID()}`;
  const snapshot = async () =>
    (await pool.query("SELECT * FROM bolt.jobs WHERE queue = $1 ORDER BY id", [queue])).rows;
  try {
    await pool.query(
      `INSERT INTO bolt.jobs (queue, payload, status, attempts, lease_expires_at)
       SELECT $1, '{}', s, 1, CASE WHEN s = 'running' THEN now() + interval '1 hour' END
       FROM unnest(ARRAY['pending', 'running', 'completed']) AS s`, [queue]);
    const before = await snapshot();
    assert.equal(before.length, 3);
    for (const job of before) assert.equal(await retryJob(pool, job.id), false, job.status);

    const result = runRetry([before[0].id]);
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Only failed jobs can be retried/);
    assert.deepEqual(await snapshot(), before);
  } finally {
    await pool.query("DELETE FROM bolt.jobs WHERE queue = $1", [queue]);
  }
});

test("retry rejects bad job IDs before connecting", () => {
  const unreachable = "postgresql://localhost:1/bolt_test";
  for (const id of ["abc", "0", "-1", "1.5", "42abc", "", "9223372036854775808"]) {
    const result = runRetry([id], unreachable);
    assert.equal(result.status, 1);
    assert.match(result.stderr, /positive whole number/, `ID: ${id}`);
  }
  for (const args of [[], ["1", "2"]]) {
    const result = runRetry(args, unreachable);
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Unknown command or arguments/);
  }
});

test("retry explains a missing setup", async () => {
  const database = `bolt_retry_${randomUUID().replaceAll("-", "")}`;
  await pool.query(`CREATE DATABASE ${database}`);
  try {
    const result = runRetry(["1"], `postgresql://localhost/${database}`);
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Run bolt-queue init first/);
  } finally {
    await pool.query(`DROP DATABASE IF EXISTS ${database}`);
  }
});

test.after(() => pool.end());
