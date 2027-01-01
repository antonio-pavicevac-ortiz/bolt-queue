import type { Pool } from "pg";

const SCHEMA_SQL = `
  CREATE SCHEMA IF NOT EXISTS bolt;

  CREATE TABLE IF NOT EXISTS bolt.jobs (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue        text        NOT NULL,
    payload      jsonb       NOT NULL DEFAULT '{}',
    status       text        NOT NULL DEFAULT 'pending'
                 CHECK (status IN ('pending', 'running', 'completed', 'failed')),
    priority     integer     NOT NULL DEFAULT 0,
    run_at       timestamptz NOT NULL DEFAULT now(),
    attempts     integer     NOT NULL DEFAULT 0,
    max_attempts integer     NOT NULL DEFAULT 5,
    last_error   text,
    locked_at    timestamptz,
    locked_by    text,
    created_at   timestamptz NOT NULL DEFAULT now()
  );

  CREATE INDEX IF NOT EXISTS jobs_pending_idx
    ON bolt.jobs (queue, priority, run_at)
    WHERE status = 'pending';

  CREATE TABLE IF NOT EXISTS bolt.schema_version (
    version integer NOT NULL
  );
`;

// Any fixed number works; it just has to be the same everywhere migrate() runs
const MIGRATION_LOCK_ID = 727_274_001;
export const SCHEMA_VERSION = 4;

export class UnsupportedSchemaVersionError extends Error {
  constructor() {
    super("Database schema is newer than this Bolt Queue version");
    this.name = "UnsupportedSchemaVersionError";
  }
}

export async function migrate(pool: Pool): Promise<void> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query("SELECT pg_advisory_xact_lock($1)", [MIGRATION_LOCK_ID]);
    // Refuse future schemas before executing any version-specific DDL.
    const table = await client.query("SELECT to_regclass('bolt.schema_version') IS NOT NULL AS exists");
    let currentVersion = 0;
    if (table.rows[0]?.exists) {
      const result = await client.query("SELECT version FROM bolt.schema_version");
      if (result.rows.length > 1) throw new Error("Bolt Queue schema_version contains multiple records");
      if (result.rows.length === 1) {
        const version = result.rows[0]?.version;
        if (!Number.isInteger(version) || version < 1) {
          throw new Error("Invalid Bolt Queue schema version");
        }
        currentVersion = version;
      }
      if (currentVersion > SCHEMA_VERSION) {
        throw new UnsupportedSchemaVersionError();
      }
    }
    await client.query(SCHEMA_SQL);
    if (currentVersion < 1) {
      await client.query("INSERT INTO bolt.schema_version (version) VALUES (1)");
    }
    if (currentVersion < 2) {
      await client.query("DROP INDEX IF EXISTS bolt.jobs_pending_idx");
      await client.query(
        "CREATE INDEX jobs_pending_idx ON bolt.jobs (queue, priority DESC, run_at, id) WHERE status = 'pending'"
      );
      await client.query("UPDATE bolt.schema_version SET version = 2");
    }

    if (currentVersion < 3) {
      await client.query(`
        CREATE OR REPLACE FUNCTION bolt.notify_job_added() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
          -- A bounded queue identifier, never the job's payload.
          PERFORM pg_notify('bolt_jobs', encode(sha256(convert_to(NEW.queue, 'UTF8')), 'hex'));
          RETURN NEW;
        END;
        $$;
        CREATE TRIGGER jobs_notify_insert
          AFTER INSERT ON bolt.jobs
          FOR EACH ROW EXECUTE FUNCTION bolt.notify_job_added();
      `);
      await client.query("UPDATE bolt.schema_version SET version = 3");
    }

    if (currentVersion < 4) {
      await client.query(`
        ALTER TABLE bolt.jobs ADD COLUMN lease_expires_at timestamptz;
        UPDATE bolt.jobs
        SET lease_expires_at = now() + interval '60 seconds'
        WHERE status = 'running';
        ALTER TABLE bolt.jobs ADD CONSTRAINT jobs_running_lease_check
          CHECK ((status = 'running') = (lease_expires_at IS NOT NULL));
        CREATE INDEX jobs_running_lease_idx
          ON bolt.jobs (queue, lease_expires_at, id)
          WHERE status = 'running';
      `);
      await client.query("UPDATE bolt.schema_version SET version = 4");
    }

    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
}
