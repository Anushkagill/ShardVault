// This entry point wires the pieces together. It starts the Coordinator process after checking
// configuration, metadata tables, and the temporary directory.
import { log } from "@shardvault/contracts";
import { createMetadataPool, StorageMetadata } from "@shardvault/database";
import { createCoordinatorApp } from "./app.js";
import { coordinatorConfig } from "./config.js";
import { DownloadTemps } from "./download-temp.js";
import { StorageNodeClient } from "./storage-node-client.js";
import { TransferLimits } from "./transfer-limits.js";

// Keep cleanup available after we create the pool, including when later startup work fails.
let closePool: (() => Promise<void>) | undefined;
try {
  const config = coordinatorConfig(process.env);
  const pool = createMetadataPool(process.env.DATABASE_URL);
  closePool = () => pool.end();
  // Check that migrations ran; startup never creates tables on its own.
  // The queries verify that tables exist. They do not read file rows or run a migration.
  await pool.query("SELECT 1 FROM files LIMIT 0");
  await pool.query("SELECT 1 FROM chunks LIMIT 0");
  // Initialize the temporary directory and remove recognized stale downloads before accepting
  // requests.
  const temps = await DownloadTemps.create(config.tempRoot);
  await temps.sweep();
  const limits = new TransferLimits();
  // Pass the database helper, HTTP node client, temp helper and shared limit into the app. Routes
  // can now use them without building services themselves.
  const app = createCoordinatorApp(config, new StorageMetadata(pool), new StorageNodeClient(config), temps, limits);
  const server = app.listen(config.port, "127.0.0.1", () => {
    const address = server.address();
    if (address && typeof address !== "string") log("coordinator", "listening", { port: address.port });
  });
  server.on("error", () => {
    log("coordinator", "listen_failed", {}, "error");
    process.exitCode = 1;
    void pool.end();
  });
  // Stop new work, signal active transfers, and close database connections when the server closes.
  const stop = () => {
    // Signal active streams first, so temporary files get a chance to close and clean up.
    limits.shutdown();
    server.close(() => { void pool.end(); });
    setTimeout(() => server.closeAllConnections(), 10_000).unref();
  };
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
} catch (error) {
  console.error(error instanceof Error && error.message.startsWith("Set ") ? error.message : "Coordinator startup failed. Check DATABASE_URL and run the migration.");
  await closePool?.();
  process.exitCode = 1;
}
