import assert from "node:assert/strict";
import { fork, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { setTimeout as pause } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import pg from "pg";
import { enqueue } from "../src/queue.js";
import { migrate } from "../src/schema.js";
import { recoverStalledJobs } from "../src/lease.js";
import { startWorker, runWorkerWithSignals } from "../src/shutdown.js";

const pool = new pg.Pool({ database: "bolt_test", max: 5 });
await migrate(pool);
const queues: string[] = [];
function testQueue() {
  const queue = `shutdown-test-${randomUUID()}`;
  queues.push(queue);
  return queue;
}
function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>(r => { resolve = r; });
  return { promise, resolve };
}
async function savedJob(id: string) {
  return (await pool.query("SELECT * FROM bolt.jobs WHERE id = $1", [id])).rows[0];
}

test("stop drains active work and leaves the next job pending", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const first = await enqueue(pool, queue, {});
  const next = await enqueue(pool, queue, {});
  const started = deferred(), release = deferred();
  const worker = startWorker(pool, queue, "w", async () => {
    started.resolve();
    await release.promise;
  });
  try {
    await started.promise;
    assert.equal(worker.stop(), worker.done);
    assert.equal(worker.stop(), worker.done);
    assert.equal(await worker.waitForStop(20), "timed_out");
    assert.equal((await savedJob(first.id)).status, "running");
    assert.equal((await savedJob(next.id)).status, "pending");
    release.resolve();
    assert.equal(await worker.waitForStop(2000), "drained");
    assert.equal((await savedJob(first.id)).status, "completed");
    assert.equal((await savedJob(next.id)).status, "pending");
  } finally {
    release.resolve();
    await worker.stop();
  }
});

test("a failure during draining records its normal retry outcome", async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {}, { maxAttempts: 2 });
  const started = deferred(), release = deferred();
  const worker = startWorker(pool, queue, "w", async () => {
    started.resolve();
    await release.promise;
    throw new Error("transient PDF error");
  }, { retryDelayMs: 10000 });
  try {
    await started.promise;
    const stopping = worker.stop();
    release.resolve();
    await stopping;
    const saved = await savedJob(job.id);
    assert.equal(saved.status, "pending");
    assert.equal(saved.attempts, 1);
    assert.equal(saved.last_error, "transient PDF error");
    assert.equal(saved.lease_expires_at, null);
  } finally {
    release.resolve();
    await worker.stop();
  }
});

test("shutdown while a claim is in flight still drains the claimed job", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const first = await enqueue(pool, queue, {});
  const next = await enqueue(pool, queue, {});
  const claimed = deferred(), release = deferred();
  const paused = new Proxy(pool, {
    get(target, property) {
      if (property === "query") {
        return async (sql: string, values: unknown[]) => {
          const result = await target.query(sql, values);
          if (typeof sql === "string" && sql.includes("WITH next_job")) {
            claimed.resolve();
            await release.promise;
          }
          return result;
        };
      }
      return Reflect.get(target, property);
    }
  });
  let handled = 0;
  const worker = startWorker(paused, queue, "w", () => { handled++; });
  try {
    await claimed.promise;
    const stopping = worker.stop();
    release.resolve();
    await stopping;
    assert.equal(handled, 1);
    assert.equal((await savedJob(first.id)).status, "completed");
    assert.equal((await savedJob(next.id)).status, "pending");
  } finally {
    release.resolve();
    await worker.stop();
  }
});

test("shutdown during recovery prevents a subsequent claim", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {});
  const recovering = deferred(), release = deferred();
  const paused = new Proxy(pool, {
    get(target, property) {
      if (property === "query") {
        return async (sql: string, values: unknown[]) => {
          const result = await target.query(sql, values);
          if (typeof sql === "string" && sql.includes("WITH expired")) {
            recovering.resolve();
            await release.promise;
          }
          return result;
        };
      }
      return Reflect.get(target, property);
    }
  });
  const worker = startWorker(paused, queue, "w", () => assert.fail("unexpected claim"));
  try {
    await recovering.promise;
    const stopping = worker.stop();
    release.resolve();
    await stopping;
    assert.equal((await savedJob(job.id)).status, "pending");
  } finally {
    release.resolve();
    await worker.stop();
  }
});

test("caller signal also stops and releases the dedicated listener; pools remain usable", { timeout: 5000 }, async () => {
  const notificationPool = new pg.Pool({ database: "bolt_test", max: 1 });
  const controller = new AbortController();
  const acquired = once(notificationPool, "acquire");
  const worker = startWorker(pool, testQueue(), "w", () => assert.fail("unexpected job"), {
    notificationPool, signal: controller.signal, pollIntervalMs: 60000
  });
  try {
    await acquired;
    controller.abort();
    assert.equal(await worker.waitForStop(2000), "drained");
    assert.equal((await pool.query("SELECT 1 AS ok")).rows[0].ok, 1);
    assert.equal((await notificationPool.query("SELECT 1 AS ok")).rows[0].ok, 1);
  } finally {
    await worker.stop();
    await notificationPool.end();
  }
});

test("heartbeat continues to protect a job while draining", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {});
  const started = deferred(), release = deferred();
  const worker = startWorker(pool, queue, "w", async () => {
    started.resolve();
    await release.promise;
  }, { leaseDurationMs: 500, heartbeatIntervalMs: 20 });
  try {
    await started.promise;
    const initial = (await savedJob(job.id)).lease_expires_at.getTime();
    const stopping = worker.stop();
    await pause(650);
    assert.ok((await savedJob(job.id)).lease_expires_at.getTime() > initial + 300);
    assert.deepEqual(await recoverStalledJobs(pool, queue), []);
    release.resolve();
    await stopping;
    assert.equal((await savedJob(job.id)).status, "completed");
  } finally {
    release.resolve();
    await worker.stop();
  }
});

test("heartbeats continue during a slow final status write", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {});
  const writing = deferred(), release = deferred();
  const paused = new Proxy(pool, {
    get(target, property) {
      if (property === "query") {
        return async (sql: any, values: unknown[]) => {
          if (typeof sql === "string" && sql.includes("SET status = 'completed'")) {
            writing.resolve();
            await release.promise;
          }
          return typeof sql === "string" ? target.query(sql, values) : target.query(sql);
        };
      }
      return Reflect.get(target, property);
    }
  });
  const worker = startWorker(paused, queue, "w", () => {},
    { leaseDurationMs: 500, heartbeatIntervalMs: 20 });
  try {
    await writing.promise;
    const initial = (await savedJob(job.id)).lease_expires_at.getTime();
    const stopping = worker.stop();
    await pause(650);
    assert.ok((await savedJob(job.id)).lease_expires_at.getTime() > initial + 300);
    assert.deepEqual(await recoverStalledJobs(pool, queue), []);
    release.resolve();
    await stopping;
    assert.equal((await savedJob(job.id)).status, "completed");
  } finally {
    release.resolve();
    await worker.stop();
  }
});

test("a heartbeat racing a completed status write is benign", { timeout: 5000 }, async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {});
  const renewalStarted = deferred(), releaseRenewal = deferred(), finalized = deferred();
  const paused = new Proxy(pool, {
    get(target, property) {
      if (property === "query") {
        return async (query: any, values: unknown[]) => {
          if (query?.text?.includes("SET lease_expires_at = clock_timestamp()")) {
            renewalStarted.resolve();
            await releaseRenewal.promise;
            return target.query(query);
          }
          const result = await target.query(query, values);
          if (typeof query === "string" && query.includes("SET status = 'completed'")) {
            finalized.resolve();
          }
          return result;
        };
      }
      return Reflect.get(target, property);
    }
  });
  const worker = startWorker(paused, queue, "w", async () => {
    await renewalStarted.promise;
    void worker.stop();
  }, { leaseDurationMs: 500, heartbeatIntervalMs: 20 });
  try {
    await finalized.promise;
    assert.equal((await savedJob(job.id)).status, "completed");
    releaseRenewal.resolve();
    await worker.done;
    assert.equal((await savedJob(job.id)).lease_expires_at, null);
  } finally {
    releaseRenewal.resolve();
    await worker.stop();
  }
});

test("signal handlers are removed when an invalid worker fails at startup", async () => {
  const beforeInt = process.listenerCount("SIGINT");
  const beforeTerm = process.listenerCount("SIGTERM");
  await assert.rejects(runWorkerWithSignals(pool, testQueue(), "w", () => {},
    { pollIntervalMs: 0 }), RangeError);
  assert.equal(process.listenerCount("SIGINT"), beforeInt);
  assert.equal(process.listenerCount("SIGTERM"), beforeTerm);
});

function waitMessage(child: ChildProcess, type: string): Promise<any> {
  return new Promise((resolve, reject) => {
    function cleanup() {
      child.off("message", onMessage);
      child.off("exit", onExit);
      child.off("error", onError);
    }
    function onMessage(message: any) {
      if (message?.type === type) { cleanup(); resolve(message); }
    }
    function onExit(code: number | null, signal: NodeJS.Signals | null) {
      cleanup();
      reject(new Error(`Child exited before ${type}: ${code} ${signal}`));
    }
    function onError(error: Error) { cleanup(); reject(error); }
    child.on("message", onMessage);
    child.once("exit", onExit);
    child.once("error", onError);
  });
}

for (const signal of ["SIGTERM", "SIGINT"] as const) {
  test(`actual ${signal} drains a child worker with no leaked signal handler`, { timeout: 8000 }, async () => {
    const queue = testQueue();
    const first = await enqueue(pool, queue, {});
    const next = await enqueue(pool, queue, {});
    const child = fork(fileURLToPath(new URL("./fixtures/shutdown-child.ts", import.meta.url)),
      [queue, signal], { execArgv: ["--import", "tsx"], stdio: ["ignore", "ignore", "inherit", "ipc"] });
    const exited = once(child, "exit");
    try {
      await waitMessage(child, "started");
      const observed = waitMessage(child, "signal");
      assert.equal(child.kill(signal), true);
      await observed;
      const repeat = waitMessage(child, "signal");
      assert.equal(child.kill(signal), true);
      await repeat;
      const drained = waitMessage(child, "drained");
      child.send("release");
      const result = await drained;
      assert.equal(result.signal, signal);
      assert.equal(result.listenersCleaned, true);
      const [code, exitSignal] = await exited;
      assert.equal(code, 0);
      assert.equal(exitSignal, null);
      assert.equal((await savedJob(first.id)).status, "completed");
      assert.equal((await savedJob(next.id)).status, "pending");
    } finally {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      await exited;
    }
  });
}

test("a forcibly killed test worker leaves a claim that recovery can rescue", { timeout: 8000 }, async () => {
  const queue = testQueue();
  const job = await enqueue(pool, queue, {});
  const child = fork(fileURLToPath(new URL("./fixtures/shutdown-child.ts", import.meta.url)),
    [queue, "SIGTERM", "500"], { execArgv: ["--import", "tsx"], stdio: ["ignore", "ignore", "inherit", "ipc"] });
  const exited = once(child, "exit");
  try {
    await waitMessage(child, "started");
    assert.equal(child.kill("SIGKILL"), true);
    const [, exitSignal] = await exited;
    assert.equal(exitSignal, "SIGKILL");
    assert.equal((await savedJob(job.id)).status, "running");
    await pause(650);
    assert.deepEqual(await recoverStalledJobs(pool, queue), [{ id: job.id, status: "pending" }]);
    const replacement = startWorker(pool, queue, "replacement", (_payload, claimed) => {
      assert.equal(claimed.attempts, 2);
      // Request shutdown without waiting here: a handler cannot await itself.
      void replacement.stop();
    });
    await replacement.done;
    assert.equal((await savedJob(job.id)).status, "completed");
  } finally {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await exited;
  }
});

test.after(async () => {
  try {
    await pool.query("DELETE FROM bolt.jobs WHERE queue = ANY($1::text[])", [queues]);
  } finally {
    await pool.end();
  }
});
