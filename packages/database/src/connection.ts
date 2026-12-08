import pg from "pg";

const { Client } = pg;

const setupHint = "Set DATABASE_URL in the root .env to the direct PostgreSQL URL from Neon.";
const connectTimeoutMs = 15_000;
const queryTimeoutMs = 5_000;

export class DatabaseConfigurationError extends Error {}

export function getDatabaseConnectionString(value: string | undefined): string {
  if (!value?.trim()) {
    throw new DatabaseConfigurationError(setupHint);
  }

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
    throw new DatabaseConfigurationError(`DATABASE_URL is incomplete or invalid. ${setupHint}`);
  }

  const sslMode = url.searchParams.get("sslmode");
  if (sslMode !== null && sslMode !== "require" && sslMode !== "verify-full") {
    throw new DatabaseConfigurationError("DATABASE_URL must use sslmode=require or sslmode=verify-full.");
  }

  // Verify the server certificate and hostname regardless of the driver's require-mode defaults.
  url.searchParams.set("sslmode", "verify-full");
  return url.toString();
}

export async function checkDatabase(value: string | undefined): Promise<void> {
  const client = new Client({
    connectionString: getDatabaseConnectionString(value),
    connectionTimeoutMillis: connectTimeoutMs,
    query_timeout: queryTimeoutMs,
    enableChannelBinding: true,
  });

  try {
    await client.connect();
    const result = await client.query<{ reachable: number }>("SELECT 1 AS reachable");
    if (result.rows[0]?.reachable !== 1) {
      throw new Error("PostgreSQL returned an unexpected response.");
    }
  } finally {
    await client.end();
  }
}
