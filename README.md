# bolt-queue

A background job queue for Node.js, built on Postgres.

> 🚧 Early release. The API may still change before 1.0.

## Why

If your app already uses Postgres, you can run background jobs
(emails, image resizing, reports) without adding Redis or another service.

## Status

- [x] Milestone 0: Project setup
- [x] Milestone 1: `bolt.jobs` table, `migrate()`, schema versioning
- [x] Milestone 2: `enqueue()` with `runAt`, `priority`, `maxAttempts`, and transactional `client`
- [x] Milestone 3: Atomic job claiming (`claimNextJob()`)
- [x] Milestone 4: Worker loop and retries
- [x] Milestone 5: Events (LISTEN/NOTIFY)
- [x] Milestone 6: Stalled-job recovery
- [x] Milestone 7: Graceful shutdown and signal handling
- [x] Milestone 8: CLI
- [x] Milestone 9: npm release

## Quick setup with the CLI

Install Bolt Queue and `pg` in your Node.js project:

```sh
npm install bolt-queue pg
npx bolt-queue init
```

Before running init, set `DATABASE_URL` in the shell's environment to the
PostgreSQL connection URL for your existing database, including its host
and database name (for example, `postgresql://localhost/my_app`).
The role must be allowed to create or migrate the `bolt` schema. Do not
commit passwords, pass them in command-line arguments, or run migrations
against the wrong database. Stop older workers before upgrading.

The CLI connects, calls `migrate()`, then reads the actual table metadata
and installed schema version from PostgreSQL. It prints a compact tree with
the columns and their types; no business tables, job payloads or credentials.
It exits nonzero if migration or verification fails. The CLI uses a 10-second
lock timeout and 60-second statement timeout; for large upgrades use the
programmatic migration with appropriate database timeouts. It is safe to re-run
against the same supported schema. It does not create the database itself
or start workers.

```text
+--------------------------------------+
|  B O L T   / /   Q U E U E           |
|  PostgreSQL background job queue     |
+--------------------------------------+
[OK] PostgreSQL migration and schema inspection completed.

PostgreSQL
+-- bolt (schema)
    +-- jobs
    |   +-- id  [bigint]
    |   +-- queue  [text]
    |   +-- payload  [jsonb]
    |   ...
    \-- schema_version
        \-- version  [integer]

Schema version: 4

[OK] Ready to enqueue! Start a worker to process jobs.
```

### Check your queues

With `DATABASE_URL` set, see how many jobs are in each queue:

```sh
npx bolt-queue status
```

```text
Queue      Pending    Running  Completed     Failed
demo             1          1          1          0
emails           5          0          0          0
```

This command is read-only: it never creates or migrates the schema. If Bolt
Queue is not set up in the database yet, it asks you to run `init` first.

### Find and retry failed jobs

A job that uses up all its attempts is marked `failed`. List the newest ones
(up to 20, by when they were added) with their IDs and errors:

```sh
npx bolt-queue failed
```

```text
ID  Queue    Attempts  Error
 2  reports       3/3  Worker lease expired
 1  emails        5/5  email service down

To retry one: bolt-queue retry <id>
```

Once you have fixed the cause, put a job back in line:

```sh
npx bolt-queue retry 1
```

The job becomes `pending` right away and gets all its attempts again. Only
failed jobs can be retried. `failed` is read-only and never prints job
payloads, but it does print error messages.

### Running from source

To run the CLI from a clone of this repo, use
`npm run build` and `node dist/cli.js init` instead of npx.
The built ESM package also exposes its public methods from the root:

```ts
import { migrate, enqueue, runWorkerWithSignals } from "bolt-queue";
```

## Worker example

The application calls `migrate(pool)` during setup and queues a job:

```ts
const job = await enqueue(pool, "documents", { quoteId: 123 });
```

A separately running worker uses the same PostgreSQL database. It listens to
one named queue and receives the application's handler.

```ts
import { runWorker } from "bolt-queue";

await runWorker(
  pool,
  "documents",
  "worker-1",
  async (payload) => {
    // Application-specific code: validate payload and generate the document.
    await generatePDF(payload);
  },
  { pollIntervalMs: 1000, retryDelayMs: 1000 }
);
```

Every worker claims one job at a time, runs the handler without holding a
database connection, and saves the outcome. Parallelism comes from multiple
workers. The worker sleeps when its queue is empty. A handler failure
reschedules the job if attempts remain; otherwise the job becomes failed.
Retries use exponential backoff with jitter: the delay starts at
`retryDelayMs`, doubles after each failed attempt, is capped at 1 hour, and
is then randomly reduced to 50–100% so failed jobs don't all retry at once. Success clears the last error. Errors should not contain
secrets, because their messages are stored in the jobs table.

`processNextJob()` performs one iteration; it returns null when idle or an
outcome with the job ID and status (completed, retried or failed).
`runWorker()` optionally accepts an AbortSignal: on abort it stops taking new
jobs after the one already claimed finishes, without closing the caller's
pool. A hung handler can prevent it from stopping. See graceful shutdown
below for programmatic and process-signal integration.

A database error while claiming or persisting a result rejects the worker
promise instead of silently retrying a possibly completed handler. The caller
or process supervisor should handle this rejection. If a handler loses its
claim to recovery, `processNextJob()` rejects with LostJobOwnershipError;
`runWorker()` reports it through the optional onLostOwnership callback and
continues. Handlers should be idempotent: executing external side effects
exactly once is not guaranteed.

## Optional immediate worker wake-ups

Schema version 3 adds a trigger to notify listeners when a job insert commits.
If the caller rolls back its transaction, no notification is delivered. Each
notification contains a fixed-length hash of the queue name, never the job data.
Workers use the signal only as a hint to check PostgreSQL; the jobs table
remains the source of truth.

To opt in, create a separate pool using the same database configuration, with
enough connections for one long-lived listener per participating worker:

```ts
import pg from "pg";

const notificationPool = new pg.Pool({
  ...databaseConfig,
  max: 1, // One LISTEN session for one worker.
  connectionTimeoutMillis: 1000,
});
notificationPool.on("error", console.error);

await runWorker(pool, "documents", "worker-1", generatePDF, {
  notificationPool,
  pollIntervalMs: 1000,
});
```

Use direct PostgreSQL connections or session pooling for the listener; transaction
pooling does not preserve LISTEN subscriptions. The notification pool must be
separate from the job query pool so a listener cannot monopolize a connection
needed to claim or complete a job. The caller owns both pools and closes them
after its workers finish.

The idle timer remains a fallback, including when the listening connection
cannot be obtained, disconnects, or a scheduled job or retry becomes due.
M5 does not reconnect lost listeners; restarting the worker re-establishes
the subscription. NOTIFY is not durable, and adding a notification trigger
introduces a little commit overhead. Transactions that send NOTIFY cannot use
PostgreSQL's two-phase PREPARE TRANSACTION. At very high enqueue rates, consider
these database tradeoffs.

## Stalled-job recovery

Every claim now has a lease (`lease_expires_at`), a deadline stored in
PostgreSQL. The worker periodically renews that lease while the application
handler is running. Healthy long-running jobs remain claimed, even when the
handler takes longer than the original lease.

```ts
await runWorker(pool, "documents", "worker-1", generatePDF, {
  leaseDurationMs: 60_000,
  heartbeatIntervalMs: 15_000,
  recoveryIntervalMs: 5_000,
  onLostOwnership: (error) => console.warn(error.message),
});
```

These are the defaults for the three intervals. Each worker checks its own
queue on startup and periodically between jobs, including while idle. If a
worker crashes and its lease expires, recovery returns its job to pending
(or failed if all attempts were used), clears the claim and records
"Worker lease expired". Attempts are incremented only on the next claim.
Recovery uses row locking and is safe with concurrent workers. Polling
discovers recovered work even without a fresh notification.

The old worker cannot overwrite a newer attempt, including when a worker ID
is reused. Expiry merely makes a job eligible for recovery; an original
handler can still save its result if no other worker has recovered the job.

Each claim made by a worker gets its own unique owner, stored in `locked_by`
as the worker ID plus a random part (`worker-1#...`). This also protects a job
that was retried after failing, when its attempt numbers start again. To renew
a lease yourself inside a handler, pass `job.locked_by` to `renewJobLease()`,
not the worker ID. If you call `claimNextJob()` directly, use a different
worker ID for each claim, and renew its lease as needed.

`recoverStalledJobs(pool, queue)` can also be called
by a separate process to recover a bounded batch of expired jobs.

A lease is not a handler timeout. A handler with external side effects can
run more than once, so design for idempotence. CPU-bound handlers blocking
the Node event loop, insufficient pool connections, and database outages
can prevent heartbeats. Use a generous lease, a heartbeat interval at most
one third of the lease, and finite connection and query timeouts for the pools (a renewal query
timeout does not cover waiting for a free connection);
worker processes should have unique IDs and no code should reset attempts
on an existing claim.

**Upgrading from schema v3:** stop old workers before running the v4 migration
and start updated workers afterward. Existing running rows receive a 60-second
grace period. Older worker code cannot create or complete claims under the
new lease constraint.

## Graceful shutdown

For an independently running worker, opt into SIGINT and SIGTERM handling:

```ts
import { runWorkerWithSignals } from "bolt-queue";

try {
  await runWorkerWithSignals(pool, "documents", "worker-1", generatePDF, {
    notificationPool,
  });
} finally {
  // Close only the pools this entry point owns, after all workers drain.
  await notificationPool.end();
  await pool.end();
}
```

On either signal the worker stops claiming jobs, finishes any already
claimed job, keeps its lease alive until its final database update settles,
then releases the listener and removes its own process signal handlers.
Repeated signals do not cut off the active job. The result identifies the
first received process signal, or null if stopped through a supplied signal.
The library does not call process.exit or close pools it does not own.

For an app that manages its own lifecycle, use `startWorker()` instead:

```ts
import { startWorker } from "bolt-queue";

const worker = startWorker(pool, "documents", "worker-1", generatePDF);
void worker.stop(); // Request a stop; the same completion promise is worker.done.
const result = await worker.waitForStop(30_000);
if (result === "timed_out") {
  console.warn("Worker is still draining");
}
await worker.done; // Do not close the pool before the worker actually finishes.
```

Await or otherwise handle rejection of `worker.done` (infrastructure errors
still propagate). Call stop() first; waitForStop() only observes. The timeout is not a job cancellation.
A handler must not await its own worker's stop promise, which would wait for
itself to finish. A forcibly terminated process may leave a running job;
recovery picks it up after the lease expires. Configure your process supervisor
with a shutdown grace period long enough for normal jobs, and run the Node entry
point directly in a container so it receives termination signals.

## Requirements

- Node.js 20.3+
- PostgreSQL 11+

Run `npm run build` for TypeScript compilation and `npm test` for integration
tests against the local `bolt_test` database.
