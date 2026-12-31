# bolt-queue

A background job queue for Node.js, built on Postgres.

> 🚧 Early work in progress. Not ready for production or published to npm yet.

## Why

If your app already uses Postgres, you can run background jobs
(emails, image resizing, reports) without adding Redis or another service.

## Status

- [x] Milestone 0: Project setup
- [x] Milestone 1: `bolt.jobs` table, `migrate()`, schema versioning
- [x] Milestone 2: `enqueue()` with `runAt`, `priority`, `maxAttempts`, and transactional `client`
- [x] Milestone 3: Atomic job claiming (`claimNextJob()`)
- [x] Milestone 4: Worker loop and retries
- [ ] Milestone 5: Events (LISTEN/NOTIFY)
- [ ] Milestone 6: Stalled-job recovery
- [ ] Milestone 7: Graceful shutdown and signal handling
- [ ] Milestone 8: CLI
- [ ] Milestone 9: npm release

## Worker example

The application calls `migrate(pool)` during setup and queues a job:

```ts
const job = await enqueue(pool, "documents", { quoteId: 123 });
```

A separately running worker uses the same PostgreSQL database. It listens to
one named queue and receives the application's handler. (These are source
modules for now, not published package exports.)

```ts
import { runWorker } from "./src/worker.js";

await runWorker(pool, "documents", "worker-1", async (payload) => {
  // Application-specific code: validate payload and generate the document.
  await generatePDF(payload);
}, { pollIntervalMs: 1000, retryDelayMs: 1000 });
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
pool. A hung handler can prevent it from stopping. OS signal handling,
timeouts and full graceful shutdown are future work.

A database error or lost claim ownership rejects the worker promise instead
of silently retrying a possibly completed handler. The caller or process
supervisor should handle this rejection. A crash or a database
failure after a claim can leave a job running until stalled-job recovery is
implemented. Handlers should be idempotent: executing external side effects
exactly once is not guaranteed.

## Requirements

- Node.js
- PostgreSQL

Run `npm run build` for TypeScript compilation and `npm test` for integration
tests against the local `bolt_test` database.
