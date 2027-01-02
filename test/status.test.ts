import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { renderStatusTable } from "../src/cli-format.js";
import { migrate } from "../src/schema.js";
import { getQueueStatus } from "../src/status.js";

const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
const pool = new pg.Pool({ database: "bolt_test" });
await migrate(pool);

function runStatus(database: string) {
  const env = { ...process.env, DATABASE_URL: `postgresql://localhost/${database}` };
  const result = spawnSync(process.execPath, [cli, "status"], { env, encoding: "utf8", timeout: 15000 });
  assert.ifError(result.error);
  return result;
}

test("status counts each queue's jobs by status", async () => {
  const queue = `status-test-${randomUUID()}`;
  const other = `${queue}-other`;
  try {
    // A different count for each status, so swapped columns cannot pass.
    await pool.query(
      `INSERT INTO bolt.jobs (queue, payload, status, lease_expires_at)
       SELECT $1, '{}', s, CASE WHEN s = 'running' THEN now() + interval '1 hour' END
       FROM unnest(ARRAY['pending', 'running', 'running', 'completed', 'completed', 'completed',
                         'failed', 'failed', 'failed', 'failed']) AS s`, [queue]);
    await pool.query("INSERT INTO bolt.jobs (queue, payload) VALUES ($1, '{}')", [other]);

    const rows = (await getQueueStatus(pool)).filter(row => row.queue.startsWith(queue));
    assert.deepEqual(rows, [
      { queue, pending: 1, running: 2, completed: 3, failed: 4 },
      { queue: other, pending: 1, running: 0, completed: 0, failed: 0 }
    ]);

    const result = runStatus("bolt_test");
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, new RegExp(`^${queue} +1 +2 +3 +4$`, "m"));
  } finally {
    await pool.query("DELETE FROM bolt.jobs WHERE queue = ANY($1::text[])", [[queue, other]]);
  }
});

test("status table lines up and removes terminal control characters", () => {
  const table = renderStatusTable([
    { queue: "a\u001b[31m\nb", pending: 1, running: 0, completed: 12345, failed: 0 },
    { queue: "a-much-longer-queue-name", pending: 0, running: 7, completed: 0, failed: 2 }
  ]);
  const lines = table.split("\n");
  assert.equal(lines.length, 3);
  assert.equal(new Set(lines.map(line => line.length)).size, 1);
  assert.ok(table.includes("a?[31m?b"));
  assert.ok(!table.includes("\u001b"));
});

test("status table says so when there are no jobs", () => {
  assert.equal(renderStatusTable([]), "No jobs yet.");
});

test("status explains a missing setup and never creates the schema", async () => {
  const database = `bolt_status_${randomUUID().replaceAll("-", "")}`;
  await pool.query(`CREATE DATABASE ${database}`);
  try {
    const result = runStatus(database);
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Run bolt-queue init first/);
    assert.equal(result.stdout, "");

    const empty = new pg.Client({ database });
    await empty.connect();
    try {
      const schema = await empty.query("SELECT 1 FROM pg_namespace WHERE nspname = 'bolt'");
      assert.equal(schema.rowCount, 0);
    } finally {
      await empty.end();
    }
  } finally {
    await pool.query(`DROP DATABASE IF EXISTS ${database}`);
  }
});

test.after(() => pool.end());
