import type { FailedJob } from "./failed.js";
import type { QueueStatus } from "./status.js";

// Database text can contain control characters. Never print terminal escape
// codes or newlines from it.
const safe = (value: string) => value.replace(/[\u0000-\u001f\u007f-\u009f]/g, "?");

export const banner = [
  "+--------------------------------------+",
  "|  B O L T   / /   Q U E U E           |",
  "|  PostgreSQL background job queue     |",
  "+--------------------------------------+"
].join("\n");

export interface SchemaColumn {
  table_name: string;
  column_name: string;
  data_type: string;
}

export function validateDatabaseUrl(value: string | undefined): string {
  if (!value?.trim()) throw new Error("Set DATABASE_URL to your PostgreSQL connection URL.");
  const url = value.trim();
  try {
    const parsed = new URL(url);
    if ((parsed.protocol !== "postgres:" && parsed.protocol !== "postgresql:") ||
        !parsed.hostname || !parsed.pathname.slice(1) || parsed.hash ||
        ["host", "database", "dbname"].some(key => parsed.searchParams.has(key))) throw new Error();
  } catch {
    // Never include the supplied URL in an error; it may contain credentials.
    throw new Error("DATABASE_URL must be a PostgreSQL URL with an explicit host and database in the URL itself.");
  }
  return url;
}

// Render live metadata, not example columns. Only the two Bolt Queue tables
// are included; no application tables or job payloads are inspected.
export function renderSchemaTree(columns: SchemaColumn[], version: number): string {
  const lines = ["PostgreSQL", "+-- bolt (schema)"];
  const tables = ["jobs", "schema_version"];
  for (const [tableIndex, table] of tables.entries()) {
    const lastTable = tableIndex === tables.length - 1;
    lines.push(`    ${lastTable ? "\\--" : "+--"} ${table}`);
    const rows = columns.filter(column => column.table_name === table);
    for (const [columnIndex, row] of rows.entries()) {
      const lastColumn = columnIndex === rows.length - 1;
      lines.push(`    ${lastTable ? "   " : "|  "} ${lastColumn ? "\\--" : "+--"} ${safe(row.column_name)}  [${safe(row.data_type)}]`);
    }
  }
  lines.push("", `Schema version: ${version}`);
  return lines.join("\n");
}

export function renderStatusTable(rows: QueueStatus[]): string {
  if (rows.length === 0) return "No jobs yet.";

  const width = Math.max("Queue".length, ...rows.map(row => safe(row.queue).length));

  const line = (queue: string, counts: (string | number)[]) =>
    queue.padEnd(width) + counts.map(count => String(count).padStart(11)).join("");

  return [
    line("Queue", ["Pending", "Running", "Completed", "Failed"]),
    ...rows.map(row => line(safe(row.queue), [row.pending, row.running, row.completed, row.failed]))
  ].join("\n");
}

function shorten(value: string, max: number): string {
  const characters = [...safe(value.replace(/\s+/g, " ").trim())];
  return characters.length <= max ? characters.join("") : characters.slice(0, max - 3).join("") + "...";
}

// `more` means there are older failed jobs that are not in the list.
export function renderFailedJobs(jobs: FailedJob[], more: boolean): string {
  if (jobs.length === 0) return "No failed jobs.";

  const rows = jobs.map(job => ({
    id: job.id,
    queue: shorten(job.queue, 30),
    attempts: `${job.attempts}/${job.max_attempts}`,
    error: shorten(job.last_error ?? "", 60) || "(no error recorded)"
  }));
  const header = { id: "ID", queue: "Queue", attempts: "Attempts", error: "Error" };
  const width = (key: "id" | "queue" | "attempts") => Math.max(...[header, ...rows].map(row => row[key].length));
  const [id, queue, attempts] = [width("id"), width("queue"), width("attempts")];

  const lines = [header, ...rows].map(row =>
    `${row.id.padStart(id)}  ${row.queue.padEnd(queue)}  ${row.attempts.padStart(attempts)}  ${row.error}`);
  if (more) lines.push("", `Showing the newest ${jobs.length}. There are older failed jobs too.`);
  lines.push("", "To retry one: bolt-queue retry <id>");
  return lines.join("\n");
}
