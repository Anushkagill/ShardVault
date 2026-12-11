// This is the node process entry point. It loads settings, opens its own disk root, and gives the
// store to the HTTP app.
import { log } from "@shardvault/contracts";
import { createStorageApp } from "./app.js";
import { ChunkStore } from "./chunk-store.js";
import { nodeConfig } from "./config.js";

try {
  const config = nodeConfig(process.env);
  // Wait for the private storage directory to be usable before announcing that the service is
  // listening.
  const store = await ChunkStore.create(config.root);
  // Loopback keeps the internal node on this machine. Token bhi required rahega.
  const server = createStorageApp(config, store).listen(config.port, "127.0.0.1", () => {
    // Report the actual bound port. Tests request port zero, so reading it here tells the test where
    // to connect.
    const address = server.address();
    if (address && typeof address !== "string") log("storage-node", "listening", { port: address.port, nodeId: config.nodeId });
  });
  server.on("error", () => {
    log("storage-node", "listen_failed", {}, "error");
    process.exitCode = 1;
  });
  // On shutdown, stop accepting new connections. Old requests have a limited window to finish
  // before connections are closed.
  const stop = () => {
    server.close();
    setTimeout(() => server.closeAllConnections(), 11_000).unref();
  };
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
} catch (error) {
  console.error(error instanceof Error && error.message.startsWith("Set ") ? error.message : "Storage Node startup failed.");
  process.exitCode = 1;
}
