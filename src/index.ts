// Public ESM entry point. Internal notification and heartbeat machinery remains private.
export { migrate, SCHEMA_VERSION, UnsupportedSchemaVersionError } from "./schema.js";
export { enqueue, claimNextJob } from "./queue.js";
export { recoverStalledJobs, renewJobLease, type RecoveredJob } from "./lease.js";
export {
  processNextJob, runWorker, LostJobOwnershipError,
  type Job, type JobHandler, type JobOutcome, type WorkerOptions
} from "./worker.js";
export {
  startWorker, runWorkerWithSignals,
  type WorkerHandle, type StopResult, type ShutdownSignal
} from "./shutdown.js";
