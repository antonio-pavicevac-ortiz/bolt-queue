import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { renderFailedJobs } from "../src/cli-format.js";
import { migrate } from "../src/schema.js";

const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
const admin = new pg.Pool({ database: "bolt_test" });

// A separate database, so failed jobs from other tests cannot appear in the list.
test("failed lists the newest failed jobs without payloads, and only failed ones", async () => {
  const database = `bolt_failed_${randomUUID().replaceAll("-", "")}`;
  const run = () => {
    const env = { ...process.env, DATABASE_URL: `postgresql://localhost/${database}` };
    const result = spawnSync(process.execPath, [cli, "failed"], { env, encoding: "utf8", timeout: 15000 });
    assert.ifError(result.error);
    return result;
  };
  await admin.query(`CREATE DATABASE ${database}`);
  const pool = new pg.Pool({ database });
  try {
    const missing = run();
    assert.equal(missing.status, 1);
    assert.match(missing.stderr, /Run bolt-queue init first/);

    await migrate(pool);
    await pool.query(
      `INSERT INTO bolt.jobs (queue, payload, status, lease_expires_at)
       SELECT 'not-failed', '{}', s, CASE WHEN s = 'running' THEN now() + interval '1 hour' END
       FROM unnest(ARRAY['pending', 'running', 'completed']) AS s`);
    assert.equal(run().stdout, "No failed jobs.\n");

    const addFailed = (count: number) => pool.query(
      `INSERT INTO bolt.jobs (queue, payload, status, attempts, last_error)
       SELECT 'emails', '{"secret":"payload-not-for-terminal"}', 'failed', 5, 'email service down'
       FROM generate_series(1, $1)`, [count]);
    await addFailed(20);
    assert.doesNotMatch(run().stdout, /older failed jobs/);

    await addFailed(1);
    const result = run();
    assert.equal(result.status, 0, result.stderr);
    const shown = [...result.stdout.matchAll(/^ *(\d+)  emails +5\/5  email service down$/gm)].map(match => match[1]);
    const newest = await pool.query("SELECT id FROM bolt.jobs WHERE status = 'failed' ORDER BY id DESC LIMIT 20");
    assert.deepEqual(shown, newest.rows.map(row => row.id));
    assert.match(result.stdout, /Showing the newest 20\. There are older failed jobs too\./);
    assert.match(result.stdout, /bolt-queue retry <id>/);
    assert.doesNotMatch(result.stdout, /payload-not-for-terminal|not-failed/);
  } finally {
    await pool.end();
    await admin.query(`DROP DATABASE IF EXISTS ${database}`);
  }
});

test("failed job list keeps each job on one short, safe line", () => {
  const job = { id: "7", queue: "emails", attempts: 5, max_attempts: 5 };
  const lines = renderFailedJobs([
    { ...job, last_error: "first line\nsecond \u001b[31mline" },
    { ...job, id: "1234", queue: "q".repeat(100), last_error: "x".repeat(200) },
    { ...job, last_error: null }
  ], false).split("\n");
  assert.equal(lines.length, 6); // heading, three jobs, a blank line and the hint
  assert.ok(lines[1]!.startsWith("   7  emails "));
  assert.ok(lines[1]!.endsWith("first line second ?[31mline"));
  assert.ok(lines[2]!.includes(`${"q".repeat(27)}...`));
  assert.ok(lines[2]!.endsWith(`  ${"x".repeat(57)}...`));
  assert.ok(lines[3]!.endsWith("(no error recorded)"));
});

test.after(() => admin.end());
