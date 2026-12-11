// This guard protects development and production databases. Pehle test target confirm karo, phir
// migration ya fixture writes.
import type pg from "pg";
import { applyStorageMigration } from "../src/migrate.js";
import { getDatabaseConnectionString } from "../src/connection.js";

// A wrong test URL should stop before a migration or teardown writes anything.
// DB ka naam, login, aur alag se banaya hua marker teeno check hote hain.
const testDatabase = "shardvault_test";
const testRole = "shardvault_test_runner";
const markerPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// Compare host, port and database independently of credentials. Treat the pooled and direct forms
// of a Neon hostname as the same target.
function target(url: URL): string {
  // A pooled Neon hostname can name the same database as the direct hostname.
  const host = url.hostname.toLowerCase().replace(/-pooler(?=\.)/, "").replace(/\.$/, "");
  return host + ":" + (url.port || "5432") + "/" + decodeURIComponent(url.pathname.slice(1));
}

// This first check only reads settings. It rejects missing values, unexpected database or role
// names, driver overrides and known protected targets.
export function testDatabaseSettings(env: NodeJS.ProcessEnv): { url: string; marker: string } {
  const marker = env.TEST_DATABASE_ID;
  if (!env.TEST_DATABASE_URL || !marker || !markerPattern.test(marker)) {
    throw new Error("Integration tests require explicit TEST_DATABASE_URL and TEST_DATABASE_ID.");
  }
  const url = new URL(getDatabaseConnectionString(env.TEST_DATABASE_URL));
  if (url.pathname !== "/" + testDatabase || url.username !== testRole || /-pooler(?=\.)/.test(url.hostname)) {
    throw new Error("Use the direct endpoint for the dedicated test database and login.");
  }
  // pg can read URL options as overrides. Permit only the TLS settings here so
  // the connection actually uses the host, database, and user we checked.
  for (const name of url.searchParams.keys()) {
    if (name !== "sslmode" && name !== "channel_binding") {
      throw new Error("Unexpected option in the integration database URL.");
    }
  }
  for (const protectedUrl of [env.DATABASE_URL, env.PRODUCTION_DATABASE_URL]) {
    if (protectedUrl && target(url) === target(new URL(protectedUrl))) {
      throw new Error("The test target matches a protected database.");
    }
  }
  return { url: url.href, marker };
}

// The actual server must report the expected database, role, and owner-set marker before writes
// are allowed. Return only the URL that passed.
export async function prepareTestDatabase(env = process.env): Promise<string> {
  const { url, marker } = testDatabaseSettings(env);
  await applyStorageMigration(url, async (client: pg.Client) => {
    // This read-only check runs before the migrator writes even its history table.
    const result = await client.query<{ database: string; role: string; marker: string | null }>(
      "SELECT current_database() AS database, current_user AS role, " +
        "pg_catalog.shobj_description(oid, 'pg_database') AS marker " +
        "FROM pg_catalog.pg_database WHERE datname = current_database()",
    );
    const actual = result.rows[0];
    if (actual?.database !== testDatabase || actual.role !== testRole || actual.marker !== "shardvault:test:" + marker) {
      throw new Error("Test database identity check failed. No migrations or test writes were attempted.");
    }
  });
  return url;
}
