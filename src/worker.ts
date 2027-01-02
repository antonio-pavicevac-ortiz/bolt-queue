import { randomUUID } from "node:crypto";
import type { Pool } from "pg";
import { claimNextJob } from "./queue.js";
import { JobWakeSignal, startJobListener } from "./wake.js";
import { DEFAULT_LEASE_MS, validateDelay, recoverStalledJobs, startHeartbeat } from "./lease.js";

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
  lease_expires_at: Date | null;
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
  leaseDurationMs?: number;
  heartbeatIntervalMs?: number;
  recoveryIntervalMs?: number;
  // Optional observer for a recovered/replaced claim whose handler finishes late.
  onLostOwnership?: (error: LostJobOwnershipError) => void;
}

export class LostJobOwnershipError extends Error {
  constructor(readonly jobId: string, cause?: unknown) {
    super(`Lost ownership of job ${jobId}`, { cause });
    this.name = "LostJobOwnershipError";
  }
}

function leaseOptions(options: Pick<WorkerOptions, "leaseDurationMs" | "heartbeatIntervalMs">) {
  const leaseDurationMs = options.leaseDurationMs ?? DEFAULT_LEASE_MS;
  const heartbeatIntervalMs = options.heartbeatIntervalMs ?? Math.max(1, Math.floor(leaseDurationMs / 4));
  validateDelay("leaseDurationMs", leaseDurationMs, 3);
  validateDelay("heartbeatIntervalMs", heartbeatIntervalMs, 1);
  if (heartbeatIntervalMs > Math.floor(leaseDurationMs / 3)) {
    throw new RangeError("heartbeatIntervalMs must be at most one third of leaseDurationMs");
  }
  return { leaseDurationMs, heartbeatIntervalMs };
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
  options: Pick<WorkerOptions, "retryDelayMs" | "leaseDurationMs" | "heartbeatIntervalMs"> = {}
): Promise<JobOutcome | null> {
  const retryDelayMs = options.retryDelayMs ?? 1000;
  const { leaseDurationMs, heartbeatIntervalMs } = leaseOptions(options);
  validateDelay("retryDelayMs", retryDelayMs, 0);
  if (typeof handler !== "function") throw new TypeError("handler must be a function");

  if (typeof workerId !== "string" || workerId.trim() === "") {
    throw new Error("processNextJob(): worker ID must be a non-empty string");
  }

  // Worker names and attempt numbers can both repeat (a restarted worker, a
  // retried job), so each claim gets its own unique owner.
  const claimOwner = `${workerId}#${randomUUID()}`;
  const job: Job | null = await claimNextJob(pool, queue, claimOwner, { leaseDurationMs });
  if (!job) return null;
  // Capture the claim identity before passing the job to application code.
  const { id, attempts } = job;
  let failure: string | undefined;
  let handlerError: unknown;
  const stopHeartbeat = startHeartbeat(pool, id, claimOwner, attempts, leaseDurationMs, heartbeatIntervalMs);
  try {
    try {
      await handler(job.payload, job);
    } catch (error) {
      handlerError = error;
      failure = errorMessage(error);
    }

    // Only this particular claim may change its status. A later attempt, even
    // with the same worker ID, cannot be overwritten by a stale handler.
    const owned = [id, claimOwner, attempts];
    if (failure === undefined) {
      const result = await pool.query(
        `UPDATE bolt.jobs SET status = 'completed', last_error = NULL,
           locked_at = NULL, locked_by = NULL, lease_expires_at = NULL
         WHERE id = $1 AND status = 'running' AND locked_by = $2 AND attempts = $3`,
        owned
      );
      if (result.rowCount !== 1) throw new LostJobOwnershipError(id);
      return { jobId: id, status: "completed" };
    }

    const result = await pool.query<{ status: "pending" | "failed" }>(
      `UPDATE bolt.jobs
       SET status = CASE WHEN attempts < max_attempts THEN 'pending' ELSE 'failed' END,
           run_at = CASE WHEN attempts < max_attempts
                         THEN now() + LEAST($4::bigint * power(2, attempts - 1), 3600000) * (0.5 + random() * 0.5) * interval '1 millisecond'
                         ELSE run_at END,
           last_error = $5, locked_at = NULL, locked_by = NULL, lease_expires_at = NULL
       WHERE id = $1 AND status = 'running' AND locked_by = $2 AND attempts = $3
       RETURNING status`,
      [...owned, retryDelayMs, failure]
    );
    const updated = result.rows[0];
    if (!updated) throw new LostJobOwnershipError(id, handlerError);
    return { jobId: id, status: updated.status === "pending" ? "retried" : "failed" };
  } finally {
    await stopHeartbeat();
  }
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
  const { signal, pollIntervalMs = 1000, retryDelayMs = 1000, notificationPool,
    recoveryIntervalMs = 5000 } = options;
  const leases = leaseOptions(options);
  validateDelay("recoveryIntervalMs", recoveryIntervalMs, 1);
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
  let nextRecovery = 0;
  try {
    while (!signal?.aborted) {
      if (performance.now() >= nextRecovery) {
        await recoverStalledJobs(pool, queue);
        nextRecovery = performance.now() + recoveryIntervalMs;
      }
      if (signal?.aborted) break;
      let outcome: JobOutcome | null;
      try {
        outcome = await processNextJob(pool, queue, workerId, handler, { retryDelayMs, ...leases });
      } catch (error) {
        if (error instanceof LostJobOwnershipError) {
          options.onLostOwnership?.(error);
          continue;
        }
        throw error;
      }
      if (!outcome && !signal?.aborted) {
        const untilRecovery = Math.max(1, Math.ceil(nextRecovery - performance.now()));
        await wake.wait(Math.min(pollIntervalMs, untilRecovery), signal);
      }
    }
  } finally {
    closeListener();
  }
}
