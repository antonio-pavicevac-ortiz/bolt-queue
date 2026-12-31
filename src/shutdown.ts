import type { Pool } from "pg";
import { validateDelay } from "./lease.js";
import { runWorker, type JobHandler, type WorkerOptions } from "./worker.js";

export type StopResult = "drained" | "timed_out";

export interface WorkerHandle {
  // Resolves after the active claim has been finalized and listeners released;
  // rejects if the worker encounters an infrastructure error.
  readonly done: Promise<void>;
  stop(): Promise<void>;
  // Observe whether a requested stop has drained within the caller's budget.
  // A timeout does not cancel the active job.
  waitForStop(timeoutMs: number): Promise<StopResult>;
}

// Start a worker with an explicit, idempotent stop handle. It never closes
// pools supplied by the caller, and never terminates the host process.
export function startWorker(
  pool: Pool,
  queue: string,
  workerId: string,
  handler: JobHandler,
  options: WorkerOptions = {}
): WorkerHandle {
  const controller = new AbortController();
  const signal = options.signal
    ? AbortSignal.any([controller.signal, options.signal])
    : controller.signal;
  const done = runWorker(pool, queue, workerId, handler, { ...options, signal });

  function stop(): Promise<void> {
    controller.abort();
    return done;
  }

  async function waitForStop(timeoutMs: number): Promise<StopResult> {
    validateDelay("timeoutMs", timeoutMs, 0);
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        done.then(() => "drained" as const),
        new Promise<StopResult>(resolve => {
          timer = setTimeout(() => resolve("timed_out"), timeoutMs);
        })
      ]);
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  return { done, stop, waitForStop };
}

// Opt in only from a standalone worker entry point. Applications that manage
// their own signals can use startWorker() or runWorker() with an AbortSignal.
export type ShutdownSignal = "SIGINT" | "SIGTERM";

export async function runWorkerWithSignals(
  pool: Pool,
  queue: string,
  workerId: string,
  handler: JobHandler,
  options: WorkerOptions = {}
): Promise<{ signal: ShutdownSignal | null }> {
  const controller = new AbortController();
  const signal = options.signal
    ? AbortSignal.any([controller.signal, options.signal])
    : controller.signal;
  let received: ShutdownSignal | null = null;
  const requestStop = (reason: ShutdownSignal) => {
    if (!controller.signal.aborted) {
      received = reason;
      controller.abort(reason);
    }
  };
  const onInt = () => requestStop("SIGINT");
  const onTerm = () => requestStop("SIGTERM");

  try {
    process.on("SIGINT", onInt);
    process.on("SIGTERM", onTerm);
    await runWorker(pool, queue, workerId, handler, { ...options, signal });
    return { signal: received };
  } finally {
    process.off("SIGINT", onInt);
    process.off("SIGTERM", onTerm);
  }
}
