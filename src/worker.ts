import type { Pool } from "pg";
import { claimNextJob } from "./queue.js";
import { JobWakeSignal, startJobListener } from "./wake.js";

export interface Job {
  id: string;
  queue: string;
  payload: unknown;
  status: "pending" | "running" | "completed" | "failed";
  priority: number;
  run_at: Date;
  attempts: number;
  max_attempts: number;
  last_error: string | null;
  locked_at: Date | null;
  locked_by: string | null;
  created_at: Date;
}

export type JobHandler = (payload: unknown, job: Readonly<Job>) => void | Promise<void>;
export type JobOutcome = { jobId: string; status: "completed" | "retried" | "failed" };
export interface WorkerOptions {
  retryDelayMs?: number;
  pollIntervalMs?: number;
  signal?: AbortSignal;
  // Optional separate pool for long-lived LISTEN sessions.
  notificationPool?: Pool;
}

const MAX_DELAY_MS = 2_147_483_647;

function validateDelay(name: string, value: number, minimum: number) {
  if (!Number.isInteger(value) || value < minimum || value > MAX_DELAY_MS) {
    throw new RangeError(`${name} must be an integer between ${minimum} and ${MAX_DELAY_MS}`);
  }
}

function errorMessage(error: unknown): string {
  try {
    // PostgreSQL text cannot store NUL characters.
    return String(error instanceof Error ? error.message : error).replace(/\0/g, "\uFFFD");
  } catch {
    return "Job handler threw an unprintable error";
  }
}

// Claim one eligible job, call the application handler, then persist its outcome.
// The claim's database connection is returned before calling the handler.
export async function processNextJob(
  pool: Pool,
  queue: string,
  workerId: string,
  handler: JobHandler,
  options: Pick<WorkerOptions, "retryDelayMs"> = {}
): Promise<JobOutcome | null> {
  const retryDelayMs = options.retryDelayMs ?? 1000;
  validateDelay("retryDelayMs", retryDelayMs, 0);
  if (typeof handler !== "function") throw new TypeError("handler must be a function");

  const job: Job | null = await claimNextJob(pool, queue, workerId);
  if (!job) return null;
  // Capture the claim identity before passing the job to application code.
  const { id, attempts } = job;
  let failure: string | undefined;
  try {
    await handler(job.payload, job);
  } catch (error) {
    failure = errorMessage(error);
  }

  // Only this particular claim may change its status. A later attempt, even
  // with the same worker ID, cannot be overwritten by a stale handler.
  const owned = [id, workerId, attempts];
  if (failure === undefined) {
    const result = await pool.query(
      `UPDATE bolt.jobs SET status = 'completed', last_error = NULL,
         locked_at = NULL, locked_by = NULL
       WHERE id = $1 AND status = 'running' AND locked_by = $2 AND attempts = $3`,
      owned
    );
    if (result.rowCount !== 1) throw new Error(`Lost ownership of job ${id}`);
    return { jobId: id, status: "completed" };
  }

  const result = await pool.query<{ status: "pending" | "failed" }>(
    `UPDATE bolt.jobs
     SET status = CASE WHEN attempts < max_attempts THEN 'pending' ELSE 'failed' END,
         run_at = CASE WHEN attempts < max_attempts
                       THEN now() + LEAST($4::bigint * power(2, attempts - 1), 3600000) * (0.5 + random() * 0.5) * interval '1 millisecond'
                       ELSE run_at END,
         last_error = $5, locked_at = NULL, locked_by = NULL
     WHERE id = $1 AND status = 'running' AND locked_by = $2 AND attempts = $3
     RETURNING status`,
    [...owned, retryDelayMs, failure]
  );
  const updated = result.rows[0];
  if (!updated) throw new Error(`Lost ownership of job ${id}`);
  return { jobId: id, status: updated.status === "pending" ? "retried" : "failed" };
}

// A sequential worker. Run multiple workers for parallel job execution.
// LISTEN/NOTIFY can interrupt idle polling; the timer remains a safety net.
// Abort stops new claims; an already claimed job is allowed to finish.
export async function runWorker(
  pool: Pool,
  queue: string,
  workerId: string,
  handler: JobHandler,
  options: WorkerOptions = {}
): Promise<void> {
  const { signal, pollIntervalMs = 1000, retryDelayMs = 1000, notificationPool } = options;
  validateDelay("pollIntervalMs", pollIntervalMs, 1);
  validateDelay("retryDelayMs", retryDelayMs, 0);
  if (notificationPool === pool) {
    throw new Error("notificationPool must be separate from the job query pool");
  }
  if (signal?.aborted) return;

  const wake = new JobWakeSignal();
  const closeListener = notificationPool
    ? startJobListener(notificationPool, queue, () => wake.notify())
    : () => {};
  try {
    while (!signal?.aborted) {
      const outcome = await processNextJob(pool, queue, workerId, handler, { retryDelayMs });
      if (!outcome && !signal?.aborted) {
        await wake.wait(pollIntervalMs, signal);
      }
    }
  } finally {
    closeListener();
  }
}
