import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { validateDatabaseUrl, renderSchemaTree } from "../src/cli-format.js";
import { migrate, SCHEMA_VERSION } from "../src/schema.js";
import { enqueue } from "../src/queue.js";

const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
const pool = new pg.Pool({ database: "bolt_test" });
await migrate(pool);

function cliRun(args: string[], databaseUrl?: string) {
  const env = { ...process.env };
  delete env.DATABASE_URL;
  if (databaseUrl !== undefined) env.DATABASE_URL = databaseUrl;
  const result = spawnSync(process.execPath, [cli, ...args], { env, encoding: "utf8", timeout: 15000 });
  assert.ifError(result.error);
  return result;
}

test("requires an explicit PostgreSQL host and database without leaking credentials", () => {
  const unsafe = [
    undefined, "", "postgres://localhost", "postgresql:///bolt_test",
    "postgresql://localhost/", "https://localhost/bolt_test",
    "invalid://secret-sentinel@localhost",
    "postgresql://localhost/bolt_test?host=", "postgresql://localhost/bolt_test?database="
  ];
  for (const value of unsafe) {
    assert.throws(() => validateDatabaseUrl(value), error => {
      assert.ok(error instanceof Error);
      assert.ok(!error.message.includes("secret-sentinel"));
      return true;
    });
  }
  assert.equal(validateDatabaseUrl("postgresql://localhost/bolt_test"), "postgresql://localhost/bolt_test");
});

test("help and unknown commands never connect", () => {
  const unreachable = "postgresql://localhost:1/bolt_test";
  assert.equal(cliRun(["--help"], unreachable).status, 0);
  assert.equal(cliRun(["init", "--help"], unreachable).status, 0);
  const unknown = cliRun(["unknown"], unreachable);
  assert.equal(unknown.status, 1);
  assert.match(unknown.stderr, /Unknown command/);
});

test("init refuses a missing DATABASE_URL instead of falling back to PG defaults", () => {
  const result = cliRun(["init"]);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /Set DATABASE_URL/);
  assert.doesNotMatch(result.stdout, /Ready to enqueue/);
});

test("malformed connection URL does not expose credentials", () => {
  const result = cliRun(["init"], "postgresql://user:secret-sentinel@");
  assert.equal(result.status, 1);
  assert.match(result.stderr, /explicit host and database/);
  assert.doesNotMatch(result.stdout + result.stderr, /secret-sentinel|Ready to enqueue/);
});

test("connection failure is nonzero and does not print URL or success", () => {
  const result = cliRun(["init"], "postgresql://user:secret-sentinel@127.0.0.1:1/bolt_test");
  assert.equal(result.status, 1);
  assert.match(result.stderr, /initialization failed/);
  assert.doesNotMatch(result.stdout + result.stderr, /secret-sentinel|Ready to enqueue/);
});

test("init prints the real schema and remains idempotent", async () => {
  const queue = `cli-test-${randomUUID()}`;
  const added = await enqueue(pool, queue, { secret: "payload-not-for-terminal" });
  try {
    const url = "postgresql://localhost/bolt_test";
    const first = cliRun(["init"], url);
    const second = cliRun(["init"], url);
    assert.equal(first.status, 0, first.stderr);
    assert.equal(second.status, 0, second.stderr);
    assert.equal(first.stdout, second.stdout);
    assert.match(first.stdout, /B O L T/);
    assert.match(first.stdout, /\+-- bolt \(schema\)/);
    assert.match(first.stdout, /id\s+\[bigint\]/);
    assert.match(first.stdout, /payload\s+\[jsonb\]/);
    assert.match(first.stdout, /lease_expires_at\s+\[timestamp with time zone\]/);
    assert.match(first.stdout, new RegExp(`Schema version: ${SCHEMA_VERSION}`));
    assert.match(first.stdout, /Ready to enqueue/);
    assert.doesNotMatch(first.stdout, /payload-not-for-terminal/);
    const saved = await pool.query("SELECT payload, status FROM bolt.jobs WHERE id = $1", [added.id]);
    assert.deepEqual(saved.rows[0], { payload: { secret: "payload-not-for-terminal" }, status: "pending" });
  } finally {
    await pool.query("DELETE FROM bolt.jobs WHERE id = $1", [added.id]);
  }
});

test("tree renderer uses supplied metadata and removes terminal control characters", () => {
  const tree = renderSchemaTree([
    { table_name: "jobs", column_name: "custom\u001b[31m_column", data_type: "text" },
    { table_name: "schema_version", column_name: "version", data_type: "integer" }
  ], SCHEMA_VERSION);
  assert.ok(tree.includes("custom?[31m_column"));
  assert.ok(!tree.includes("\u001b"));
  assert.ok(!tree.includes("lease_expires_at"));
});

test("the public ESM entry point exposes the core library without CLI side effects", () => {
  const result = spawnSync(process.execPath, ["--input-type=module", "-e",
    "import { migrate, enqueue, runWorker, startWorker, recoverStalledJobs } from 'bolt-queue'; if ([migrate,enqueue,runWorker,startWorker,recoverStalledJobs].some(f=>typeof f !== 'function')) process.exitCode=1;"],
    { cwd: fileURLToPath(new URL("..", import.meta.url)), encoding: "utf8", timeout: 5000 });
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout, "");
});

test.after(() => pool.end());
