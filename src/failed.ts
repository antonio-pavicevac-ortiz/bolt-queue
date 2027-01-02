import type { Pool } from "pg";

export interface FailedJob {
  id: string;
  queue: string;
  attempts: number;
  max_attempts: number;
  last_error: string | null;
}

// Read-only: the most recently added failed jobs. Never selects the payload,
// which may hold private data. Errors can be huge, so only their start is read.
export async function getFailedJobs(pool: Pool, limit: number): Promise<FailedJob[]> {
  const result = await pool.query<FailedJob>(
    `SELECT id, queue, attempts, max_attempts, left(last_error, 200) AS last_error
     FROM bolt.jobs
     WHERE status = 'failed'
     ORDER BY id DESC
     LIMIT $1`,
    [limit]
  );
  return result.rows;
}
