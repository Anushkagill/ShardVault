// Turn .env strings into settings before the Coordinator or cleanup CLI calls another service.
import { isAbsolute, parse, resolve } from "node:path";
import { integerSetting, isNodeId, isNodeToken, MAX_CHUNK_BYTES, MIN_CHUNK_BYTES } from "@shardvault/contracts";

// Store the allowed HTTP origin, expected node ID, and shared secret together. Both the
// Coordinator and maintenance CLI need these values.
export interface NodeConnection {
  origin: URL;
  nodeId: string;
  token: string;
}
// The web process also needs its listen port, chosen chunk size, and directory for temporary
// copies.
export interface CoordinatorConfig extends NodeConnection {
  port: number;
  chunkSizeBytes: number;
  tempRoot: string;
}

// Require one loopback origin, such as http://127.0.0.1:3001. Reject paths, credentials and extra
// URL options so calls stay at the configured service.
export function nodeConnection(env: NodeJS.ProcessEnv): NodeConnection {
  // A fixed loopback origin keeps the internal token off arbitrary network requests.
  const origin = URL.parse(env.STORAGE_NODE_URL ?? "http://127.0.0.1:3001");
  const { STORAGE_NODE_ID, STORAGE_NODE_TOKEN } = env;
  if (!origin || origin.protocol !== "http:" || origin.hostname !== "127.0.0.1" ||
      origin.pathname !== "/" || origin.username || origin.password || origin.search || origin.hash) {
    throw new Error("Set STORAGE_NODE_URL to a loopback HTTP origin.");
  }
  if (!STORAGE_NODE_ID || !isNodeId(STORAGE_NODE_ID)) throw new Error("Set a valid STORAGE_NODE_ID.");
  if (!STORAGE_NODE_TOKEN || !isNodeToken(STORAGE_NODE_TOKEN)) throw new Error("Set STORAGE_NODE_TOKEN to 64 lowercase hex characters.");
  return { origin, nodeId: STORAGE_NODE_ID, token: STORAGE_NODE_TOKEN };
}

// A private absolute temp path keeps files separate from the node's permanent storage. The size
// setting stays between 64 KiB and 4 MiB.
export function coordinatorConfig(env: NodeJS.ProcessEnv): CoordinatorConfig {
  const temp = env.COORDINATOR_TEMP_ROOT;
  // Temporary copies belong in a private directory. Disk ka top-level root reject karo.
  if (!temp || !isAbsolute(temp)) throw new Error("Set COORDINATOR_TEMP_ROOT to a private absolute directory.");
  const tempRoot = resolve(temp);
  if (tempRoot === parse(tempRoot).root) throw new Error("Set COORDINATOR_TEMP_ROOT to a dedicated subdirectory.");
  return {
    ...nodeConnection(env),
    port: integerSetting(env.COORDINATOR_PORT, "COORDINATOR_PORT", 0, 65535, 3000),
    chunkSizeBytes: integerSetting(env.CHUNK_SIZE_BYTES, "CHUNK_SIZE_BYTES", MIN_CHUNK_BYTES, MAX_CHUNK_BYTES, MAX_CHUNK_BYTES),
    tempRoot,
  };
}
