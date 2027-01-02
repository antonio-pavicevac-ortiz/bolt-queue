import type { Pool } from "pg";

export interface QueueStatus {
  queue: string;
  pending: number;
  running: number;
  completed: number;
  failed: number;
}

// Read-only: count each queue's jobs by status.
export async function getQueueStatus(pool: Pool): Promise<QueueStatus[]> {
  // count(*) is a bigint, which pg returns as a string; ::int makes it a number.
  const result = await pool.query<QueueStatus>(`
    SELECT queue,
      (count(*) FILTER (WHERE status = 'pending'))::int AS pending,
      (count(*) FILTER (WHERE status = 'running'))::int AS running,
      (count(*) FILTER (WHERE status = 'completed'))::int AS completed,
      (count(*) FILTER (WHERE status = 'failed'))::int AS failed
    FROM bolt.jobs
    GROUP BY queue
    ORDER BY queue
  `);
  return result.rows;
}
