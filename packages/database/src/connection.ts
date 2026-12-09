// pg is the installed Node PostgreSQL driver. Destructuring reads its Client
// property, whose constructor configures one database connection.
import pg from "pg";

const { Client } = pg;

// The CLI can display this fixed message without echoing the submitted value.
const setupHint = "Set DATABASE_URL in the root .env to the direct PostgreSQL URL from Neon.";

// Connection setup and waiting for a query response have separate deadlines.
// Numeric separators make 15,000 and 5,000 milliseconds easier to read.
const connectTimeoutMs = 15_000;
const queryTimeoutMs = 5_000;

// Extending Error keeps the familiar message and gives check.ts a distinct
// error type to recognize with instanceof. Only validation uses this type.
export class DatabaseConfigurationError extends Error {}

/**
 * Prepare a PostgreSQL URL before contacting a server. This checks the URL's
 * shape. The live connection will check the hostname and credentials.
 *
 * @param value Text from process.env.DATABASE_URL, or undefined when unset.
 * @returns The serialized connection string with sslmode=verify-full.
 * @throws DatabaseConfigurationError if required parts or the TLS mode are invalid.
 */
export function getDatabaseConnectionString(value: string | undefined): string {
  // Optional chaining skips trim() if the value is missing. The ! then catches
  // undefined or empty text, including text that becomes empty after trimming.
  if (!value?.trim()) {
    throw new DatabaseConfigurationError(setupHint);
  }

  // URL.parse returns a URL object or null. The || tests stop at the first true
  // condition, so checking for null first protects the remaining property reads.
  // For example, postgresql://role:example@db.example.invalid/development has a
  // PostgreSQL scheme, login, hostname and database path. A bare slash names
  // no database. A #fragment is outside the accepted connection format.
  const url = URL.parse(value);
  if (
    !url ||
    (url.protocol !== "postgres:" && url.protocol !== "postgresql:") ||
    !url.hostname ||
    !url.username ||
    !url.password ||
    url.pathname.length <= 1 ||
    url.hash
  ) {
    // A template string inserts setupHint using the dollar sign and braces.
    throw new DatabaseConfigurationError(`DATABASE_URL is incomplete or invalid. ${setupHint}`);
  }

  // searchParams reads the options after the question mark. An absent setting
  // returns null. The copied Neon URL typically uses require. This validator
  // accepts it, verify-full, or an omitted mode, then uses one verified mode.
  const sslMode = url.searchParams.get("sslmode");
  if (sslMode !== null && sslMode !== "require" && sslMode !== "verify-full") {
    throw new DatabaseConfigurationError("DATABASE_URL must use sslmode=require or sslmode=verify-full.");
  }

  // verify-full asks the driver to verify the certificate and the hostname.
  // Changing one option preserves others, such as channel_binding. toString()
  // gives the driver the updated text without writing back to .env.
  url.searchParams.set("sslmode", "verify-full");
  return url.toString();
}

/**
 * Open one connection, execute a read-only query, verify the row, and close it.
 *
 * @param value The original environment value to validate before client creation.
 * @returns A Promise that resolves with no value after successful cleanup.
 * It rejects if validation, connection, the query, result checking, or cleanup fails.
 */
export async function checkDatabase(value: string | undefined): Promise<void> {
  // The object passed to Client describes its settings. JavaScript evaluates
  // the URL validation before creating the client. The query timeout limits
  // the client's wait for a result. Channel binding support lets the driver tie
  // authentication to the TLS connection when the server offers it.
  const client = new Client({
    connectionString: getDatabaseConnectionString(value),
    connectionTimeoutMillis: connectTimeoutMs,
    query_timeout: queryTimeoutMs,
    enableChannelBinding: true,
  });

  try {
    // await waits for the driver's promise. A promise represents an outcome
    // that can succeed or fail later. If connecting fails, finally still runs.
    await client.connect();

    // SELECT 1 evaluates a constant, so it needs no tables. AS names the
    // returned column. The type argument in angle brackets tells the compiler
    // the expected row shape, such as { reachable: 1 }. We check it at runtime too.
    const result = await client.query<{ reachable: number }>("SELECT 1 AS reachable");

    // Index 0 is the first row. ?. yields undefined if the row is absent, and
    // strict comparison rejects a string "1" as well as an unexpected number.
    if (result.rows[0]?.reachable !== 1) {
      throw new Error("PostgreSQL returned an unexpected response.");
    }
  } finally {
    // finally runs when leaving the try block, including after an error.
    // Await closing the client so the caller learns the outcome of cleanup.
    await client.end();
  }
}
