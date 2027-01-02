#!/usr/bin/env node
import pg from "pg";
import { migrate, SCHEMA_VERSION, UnsupportedSchemaVersionError } from "./schema.js";
import { banner, renderFailedJobs, renderSchemaTree, renderStatusTable, validateDatabaseUrl, type SchemaColumn } from "./cli-format.js";
import { getFailedJobs } from "./failed.js";
import { getQueueStatus } from "./status.js";
import { retryJob } from "./retry.js";

const usage = `Usage: bolt-queue <command>

Commands:
  init        Initialize the Bolt Queue schema in an existing PostgreSQL database.
  status      Show how many jobs are in each queue, by status. Read-only.
  failed      List the newest failed jobs, with their IDs and errors. Read-only.
  retry <id>  Put a failed job back in line with a fresh set of attempts.

Set DATABASE_URL to a PostgreSQL connection URL with an explicit host and database.
The CLI does not create a database or start workers.`;

const expected: Record<string, string[]> = {
  jobs: ["id", "queue", "payload", "status", "priority", "run_at", "attempts",
    "max_attempts", "last_error", "locked_at", "locked_by", "created_at", "lease_expires_at"],
  schema_version: ["version"]
};

function safeErrorCode(error: unknown): string {
  if (typeof error === "object" && error !== null && "code" in error &&
      typeof error.code === "string" && /^(?:[0-9A-Z]{5}|ECONNREFUSED|ENOTFOUND|ETIMEDOUT|ECONNRESET|EHOSTUNREACH|EAI_AGAIN)$/.test(error.code)) {
    return ` (${error.code})`;
  }
  return "";
}

// Shared by commands that need an existing schema. Never migrates.
async function withDatabase(
  connectionString: string,
  failure: string,
  run: (pool: pg.Pool) => Promise<number>
): Promise<number> {
  try {
    const pool = new pg.Pool({
      connectionString, max: 1, connectionTimeoutMillis: 5000,
      statement_timeout: 10000, query_timeout: 15000
    });
    pool.on("error", () => console.error("PostgreSQL connection interrupted."));
    try {
      return await run(pool);
    } finally {
      await pool.end();
    }
  } catch (error) {
    const code = safeErrorCode(error);
    // 42P01: the bolt.jobs table does not exist.
    if (code === " (42P01)") console.error("Bolt Queue is not set up in this database. Run bolt-queue init first.");
    else console.error(`${failure}${code}. Check the connection, database and privileges.`);
    return 1;
  }
}

function showStatus(connectionString: string): Promise<number> {
  return withDatabase(connectionString, "Could not read queue status", async pool => {
    console.log(renderStatusTable(await getQueueStatus(pool)));
    return 0;
  });
}

const FAILED_LIMIT = 20;

function showFailed(connectionString: string): Promise<number> {
  return withDatabase(connectionString, "Could not read failed jobs", async pool => {
    // Ask for one extra job to find out whether there are more.
    const jobs = await getFailedJobs(pool, FAILED_LIMIT + 1);
    console.log(renderFailedJobs(jobs.slice(0, FAILED_LIMIT), jobs.length > FAILED_LIMIT));
    return 0;
  });
}

function retry(connectionString: string, jobId: string): Promise<number> {
  return withDatabase(connectionString, `Could not retry job ${jobId}`, async pool => {
    if (await retryJob(pool, jobId)) {
      console.log(`[OK] Job ${jobId} is back in line and will run when a worker is free.`);
      return 0;
    }
    console.error(`No failed job with ID ${jobId}. Only failed jobs can be retried.`);
    return 1;
  });
}

// Job IDs are positive PostgreSQL bigints.
function isJobId(value: string | undefined): value is string {
  return value !== undefined && /^[1-9][0-9]{0,18}$/.test(value) && BigInt(value) <= 9223372036854775807n;
}

async function main(args: string[]): Promise<number> {
  const command = args[0];
  const known = command !== undefined && ["init", "status", "failed", "retry"].includes(command);
  if (args.length === 0 || (args.length === 1 && ["--help", "-h", "help"].includes(args[0]!)) ||
      (args.length === 2 && known && ["--help", "-h"].includes(args[1]!))) {
    console.log(usage);
    return 0;
  }
  if (!known || args.length !== (command === "retry" ? 2 : 1)) {
    console.error("Unknown command or arguments.\n" + usage);
    return 1;
  }

  const jobId = args[1];
  if (command === "retry" && !isJobId(jobId)) {
    console.error("The job ID must be a positive whole number, for example: bolt-queue retry 42");
    return 1;
  }

  let connectionString: string;
  try {
    connectionString = validateDatabaseUrl(process.env.DATABASE_URL);
  } catch (error) {
    // validateDatabaseUrl throws only fixed, credential-free messages.
    console.error((error as Error).message);
    return 1;
  }

  if (command === "status") return showStatus(connectionString);
  if (command === "failed") return showFailed(connectionString);
  if (command === "retry") return retry(connectionString, jobId!);

  let pool: pg.Pool | undefined;
  let migrated = false;
  let tree: string;
  try {
    pool = new pg.Pool({
      connectionString, max: 1, connectionTimeoutMillis: 5000,
      lock_timeout: 10000, statement_timeout: 60000, query_timeout: 65000
    });
    // pg emits idle-client errors on the pool, not via a query rejection.
    // Keep output credential-free even if a socket drops between queries.
    pool.on("error", () => console.error("PostgreSQL connection interrupted."));
    try {
      await migrate(pool);
      migrated = true;
      const result = await pool.query<SchemaColumn>(`
        SELECT c.relname AS table_name, a.attname AS column_name,
               pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type
        FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'bolt' AND c.relname IN ('jobs', 'schema_version')
          AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY c.relname, a.attnum
      `);
      const version = await pool.query<{ version: number }>("SELECT version FROM bolt.schema_version");
      if (version.rows.length !== 1 || version.rows[0]?.version !== SCHEMA_VERSION ||
          Object.entries(expected).some(([table, required]) =>
            required.some(column => !result.rows.some(row => row.table_name === table && row.column_name === column)))) {
        throw new Error("Unexpected schema");
      }
      tree = renderSchemaTree(result.rows, version.rows[0].version);
    } finally {
      await pool.end();
    }
  } catch (error) {
    const code = safeErrorCode(error);
    if (error instanceof UnsupportedSchemaVersionError) {
      console.error("This database uses a newer Bolt Queue schema. Upgrade Bolt Queue before initializing.");
    } else if (migrated) console.error(`Migration finished, but schema verification or cleanup failed${code}.`);
    else console.error(`Bolt Queue initialization failed${code}. Check the connection, database and migration privileges.`);
    return 1;
  }

  console.log(banner);
  console.log("[OK] PostgreSQL migration and schema inspection completed.\n");
  console.log(tree);
  console.log("\n[OK] Ready to enqueue! Start a worker to process jobs.");
  return 0;
}

process.exitCode = await main(process.argv.slice(2));
