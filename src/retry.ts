import type { Pool } from "pg";

// Put a failed job back in line with a fresh set of attempts.
// Returns false if there is no failed job with this ID.
export async function retryJob(pool: Pool, jobId: string): Promise<boolean> {
  const result = await pool.query(
    `UPDATE bolt.jobs
     SET status = 'pending', attempts = 0, run_at = now()
     WHERE id = $1 AND status = 'failed'`,
    [jobId]
  );
  return result.rowCount === 1;
}
