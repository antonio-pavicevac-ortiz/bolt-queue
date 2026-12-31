import type { Pool, PoolClient } from "pg";
import { DEFAULT_LEASE_MS, validateDelay } from "./lease.js";

export async function enqueue(
  pool: Pool,
  queue: string,
  payload: object,
  options: { runAt?: Date; priority?: number; maxAttempts?: number; client?: PoolClient } = {}
) {
  if (typeof queue !== "string" || queue.trim() === "") {
    throw new Error("enqueue(): queue name must be a non-empty string");
  }
  const db = options.client ?? pool;
  const result = await db.query(
    `INSERT INTO bolt.jobs (queue, payload, run_at, priority, max_attempts)
     VALUES ($1, $2, COALESCE($3, now()), COALESCE($4, 0), COALESCE($5, 5))
     RETURNING *`,
    [queue, payload, options.runAt ?? null, options.priority ?? null, options.maxAttempts ?? null]
  );
  return result.rows[0];
}

// Atomically reserve one eligible job for a worker.
export async function claimNextJob(
  pool: Pool,
  queue: string,
  workerId: string,
  options: { leaseDurationMs?: number } = {}
) {
  const leaseDurationMs = options.leaseDurationMs ?? DEFAULT_LEASE_MS;
  validateDelay("leaseDurationMs", leaseDurationMs, 3);
  if (typeof queue !== "string" || queue.trim() === "") {
    throw new Error("claimNextJob(): queue name must be a non-empty string");
  }
  if (typeof workerId !== "string" || workerId.trim() === "") {
    throw new Error("claimNextJob(): worker ID must be a non-empty string");
  }

  const result = await pool.query(
    `WITH next_job AS (
       SELECT id FROM bolt.jobs
       WHERE queue = $1 AND status = 'pending'
         AND run_at <= now() AND attempts < max_attempts
       ORDER BY priority DESC, run_at ASC, id ASC
       LIMIT 1
       FOR UPDATE SKIP LOCKED
     )
     UPDATE bolt.jobs AS job
     SET status = 'running',
         attempts = job.attempts + 1,
         locked_at = now(),
         locked_by = $2,
         lease_expires_at = clock_timestamp() + $3::bigint * interval '1 millisecond'
     FROM next_job
     WHERE job.id = next_job.id
     RETURNING job.*`,
    [queue, workerId, leaseDurationMs]
  );

  return result.rows[0] ?? null;
}
