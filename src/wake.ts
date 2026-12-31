import { createHash } from "node:crypto";
import type { Notification, Pool, PoolClient } from "pg";

// Notifications are only hints. Remember a notification even if it arrives
// between the worker's empty claim query and its next wait.
export class JobWakeSignal {
  private pending = false;
  private finishWait: (() => void) | undefined;

  notify(): void {
    this.pending = true;
    this.finishWait?.();
  }

  async wait(intervalMs: number, signal?: AbortSignal): Promise<void> {
    if (this.pending || signal?.aborted) {
      this.pending = false;
      return;
    }
    await new Promise<void>(resolve => {
      const finish = () => {
        clearTimeout(timer);
        signal?.removeEventListener("abort", finish);
        this.finishWait = undefined;
        this.pending = false;
        resolve();
      };
      const timer = setTimeout(finish, intervalMs);
      this.finishWait = finish;
      signal?.addEventListener("abort", finish, { once: true });
      if (signal?.aborted) finish();
    });
  }
}

// Reserve a session only from a separate notification pool. LISTEN is scoped
// to that PostgreSQL session, not to a single query. Start asynchronously so
// an unavailable listener never prevents the worker's normal polling.
export function startJobListener(pool: Pool, queue: string, notify: () => void): () => void {
  const queueKey = createHash("sha256").update(queue, "utf8").digest("hex");
  let client: PoolClient | undefined;
  let closed = false;

  function onNotification(message: Notification) {
    if (message.channel === "bolt_jobs" && message.payload === queueKey) notify();
  }

  function disconnect() {
    const current = client;
    client = undefined;
    if (!current) return;
    current.removeListener("notification", onNotification);
    current.removeListener("error", disconnect);
    current.removeListener("end", disconnect);
    // A dying checked-out socket can emit one more error during disposal.
    current.on("error", () => {});
    // Destroy this dedicated session so no LISTEN subscription is left in
    // the pool. A broken session must also not be reused.
    current.release(true);
  }

  async function connect() {
    let acquired: PoolClient;
    try {
      acquired = await pool.connect();
    } catch {
      return; // Polling remains active if no listener connection is available.
    }
    if (closed) {
      acquired.release(true);
      return;
    }
    client = acquired;
    acquired.on("notification", onNotification);
    acquired.on("error", disconnect);
    acquired.on("end", disconnect);
    try {
      await acquired.query("LISTEN bolt_jobs");
      // Check once after LISTEN is committed, covering any inserts while
      // establishing the subscription.
      if (client === acquired) notify();
    } catch {
      disconnect();
    }
  }

  void connect();
  return () => {
    closed = true;
    disconnect();
  };
}
