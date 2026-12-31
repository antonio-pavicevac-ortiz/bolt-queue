import pg from "pg";
import { runWorkerWithSignals, type ShutdownSignal } from "../../src/shutdown.js";

const [queue, expected, lease] = process.argv.slice(2) as [string, ShutdownSignal, string?];
const pool = new pg.Pool({ database: "bolt_test" });
const originalCount = process.listenerCount(expected);
const worker = runWorkerWithSignals(pool, queue, "child-worker", async () => {
  process.send?.({ type: "started" });
  await new Promise<void>(resolve => process.once("message", () => resolve()));
}, lease ? { leaseDurationMs: Number(lease), heartbeatIntervalMs: 50 } : {});
// Installed after Bolt Queue's handler: receipt proves shutdown was requested.
const observed = () => process.send?.({ type: "signal" });
process.on(expected, observed);

try {
  const result = await worker;
  process.off(expected, observed);
  process.send?.({ type: "drained", signal: result.signal,
    listenersCleaned: process.listenerCount(expected) === originalCount });
} finally {
  process.off(expected, observed);
  await pool.end();
  process.disconnect?.();
}
