import type { Pool } from "pg";

export const DEFAULT_LEASE_MS = 60_000;
export const MAX_DELAY_MS = 2_147_483_647;

export function validateDelay(name: string, value: number, minimum: number) {
  if (!Number.isInteger(value) || value < minimum || value > MAX_DELAY_MS) {
    throw new RangeError(`${name} must be an integer between ${minimum} and ${MAX_DELAY_MS}`);
  }
}

// Extend only a still-owned claim. Recovery and renewal race atomically;
// a lease that has been recovered or replaced cannot be revived.
export async function renewJobLease(
  pool: Pool,
  jobId: string,
  workerId: string,
  attempts: number,
  leaseDurationMs = DEFAULT_LEASE_MS
): Promise<boolean> {
  validateDelay("leaseDurationMs", leaseDurationMs, 3);
  const query = {
    text: `UPDATE bolt.jobs
     SET lease_expires_at = clock_timestamp() + $4::bigint * interval '1 millisecond'
     WHERE id = $1 AND status = 'running' AND locked_by = $2 AND attempts = $3`,
    values: [jobId, workerId, attempts, leaseDurationMs],
    // Keep room for another heartbeat after a timed-out renewal.
    query_timeout: Math.max(1, Math.floor(leaseDurationMs / 8))
  };
  const result = await pool.query(query);
  return result.rowCount === 1;
}

export interface RecoveredJob {
  id: string;
  status: "pending" | "failed";
}

// The lease expiry is stored on each claim, so recovery does not depend on
// the recovering worker having the same timeout as the original worker.
export async function recoverStalledJobs(
  pool: Pool,
  queue: string,
  limit = 100
): Promise<RecoveredJob[]> {
  if (typeof queue !== "string" || queue.trim() === "") {
    throw new Error("recoverStalledJobs(): queue name must be a non-empty string");
  }
  if (!Number.isInteger(limit) || limit < 1 || limit > 10000) {
    throw new RangeError("recovery limit must be an integer between 1 and 10000");
  }
  const result = await pool.query<RecoveredJob>(
    `WITH expired AS (
       SELECT id FROM bolt.jobs
       WHERE queue = $1 AND status = 'running' AND lease_expires_at <= now()
       ORDER BY lease_expires_at, id
       LIMIT $2 FOR UPDATE SKIP LOCKED
     )
     UPDATE bolt.jobs AS job
     SET status = CASE WHEN attempts < max_attempts THEN 'pending' ELSE 'failed' END,
         run_at = CASE WHEN attempts < max_attempts THEN now() ELSE run_at END,
         last_error = 'Worker lease expired',
         locked_by = NULL, locked_at = NULL, lease_expires_at = NULL
     FROM expired WHERE job.id = expired.id
     RETURNING job.id, job.status`,
    [queue, limit]
  );
  return result.rows;
}

// Heartbeats use short, separate queries, never a connection held across the
// handler. No overlapping heartbeat queries; stop waits for an in-flight one.
export function startHeartbeat(
  pool: Pool,
  jobId: string,
  workerId: string,
  attempts: number,
  leaseDurationMs: number,
  heartbeatIntervalMs: number
): () => Promise<void> {
  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let inFlight: Promise<void> | undefined;

  const schedule = () => {
    if (!stopped) timer = setTimeout(() => { inFlight = beat(); }, heartbeatIntervalMs);
  };
  async function beat() {
    try {
      const owned = await renewJobLease(pool, jobId, workerId, attempts, leaseDurationMs);
      if (!owned) stopped = true;
    } catch {
      // A transient query failure can be retried before the lease expires.
      // If renewal ultimately fails, another worker can recover the job.
    } finally {
      schedule();
    }
  }
  schedule();

  return async () => {
    stopped = true;
    if (timer) clearTimeout(timer);
    await inFlight;
  };
}
