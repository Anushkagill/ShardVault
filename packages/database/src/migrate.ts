// Migration means a versioned database change. Is command ko explicitly run karo, so starting the
// Coordinator does not create tables on its own.
import { resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import pg from "pg";
import { runner } from "node-pg-migrate";
import { getDatabaseConnectionString } from "./connection.js";

// This command is explicit. Service startup par tables automatically change nahi hote.
export async function applyStorageMigration(value: string | undefined, preflight?: (client: pg.Client) => Promise<void>): Promise<void> {
  // Use a single verified connection for this operation, with connection and SQL statement
  // deadlines.
  const client = new pg.Client({
    connectionString: getDatabaseConnectionString(value),
    enableChannelBinding: true,
    connectionTimeoutMillis: 10_000,
    statement_timeout: 20_000,
  });
  try {
    await client.connect();
    // Integration tests check the identity on the same connection before any write.
    // Integration tests pass an optional identity check here. It runs on the same connection before
    // any migration write.
    await preflight?.(client);
    // Read the SQL files from a path relative to this module. The history table tracks what ran, and
    // a transaction groups the migration work.
    await runner({
      dbClient: client,
      dir: fileURLToPath(new URL("../migrations/", import.meta.url)),
      direction: "up",
      migrationsTable: "shardvault_migrations",
      singleTransaction: true,
      log: () => {},
    });
  } finally {
    await client.end();
  }
}

// Run the CLI body only when Node started this module directly. Importing the function in a test
// has no automatic database side effects.
if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  try {
    await applyStorageMigration(process.env.DATABASE_URL);
    console.log("ShardVault storage migrations are up to date.");
  } catch {
    // Do not print SQL driver output here. It can include connection details.
    console.error("Migration failed. Check the direct DATABASE_URL and database permissions.");
    process.exitCode = 1;
  }
}
