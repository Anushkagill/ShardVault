import pg from "pg";
import { getDatabaseConnectionString } from "./connection.js";

// A pool reuses connections. Har HTTP request ke liye naya DB login nahi chahiye.
// The Phase 0 helper checks the supplied URL and sets verified TLS before pg can connect. URL aur
// password ko logs se door rakho.
export function createMetadataPool(value: string | undefined): pg.Pool {
  const pool = new pg.Pool({
    connectionString: getDatabaseConnectionString(value),
    enableChannelBinding: true,
    // Reuse up to four connections. The timeouts bound connecting, waiting for a lock, running SQL,
    // and keeping an idle transaction open.
    max: 4,
    connectionTimeoutMillis: 5_000,
    statement_timeout: 4_000,
    lock_timeout: 3_000,
    query_timeout: 5_000,
    idle_in_transaction_session_timeout: 5_000,
  });
  // An idle connection can drop. Log a fixed message and let the pool replace it.
  pool.on("error", () => console.error(JSON.stringify({
    timestamp: new Date().toISOString(), level: "warn", service: "database", event: "idle_connection_lost",
  })));
  return pool;
}
