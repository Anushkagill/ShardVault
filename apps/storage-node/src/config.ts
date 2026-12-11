// Startup turns text from .env into settings the Storage Node can safely use. Galat setting ho to
// port kholne se pehle stop karo.
import { isAbsolute, parse, resolve } from "node:path";
import { integerSetting, isNodeId, isNodeToken } from "@shardvault/contracts";

// Keep the listening port, public node label, private secret, and private disk directory as
// separate values.
export interface NodeConfig {
  port: number;
  nodeId: string;
  token: string;
  root: string;
}

export function nodeConfig(env: NodeJS.ProcessEnv): NodeConfig {
  // Fail before listening if the shared secret or disk location is wrong.
  // Galat settings ke saath node ko start nahi karna hai.
  const { STORAGE_NODE_ID, STORAGE_NODE_TOKEN, STORAGE_ROOT } = env;
  if (!STORAGE_NODE_ID || !isNodeId(STORAGE_NODE_ID)) throw new Error("Set a valid STORAGE_NODE_ID.");
  if (!STORAGE_NODE_TOKEN || !isNodeToken(STORAGE_NODE_TOKEN)) throw new Error("Set STORAGE_NODE_TOKEN to 64 lowercase hex characters.");
  if (!STORAGE_ROOT || !isAbsolute(STORAGE_ROOT)) throw new Error("Set STORAGE_ROOT to a private absolute directory.");
  // Resolve a full path and reject the drive root. The node should own a small, dedicated
  // directory.
  const root = resolve(STORAGE_ROOT);
  if (root === parse(root).root) throw new Error("STORAGE_ROOT must be a dedicated subdirectory.");
  // Normally use port 3001. Port 0 lets tests ask the operating system for an unused port.
  return { port: integerSetting(env.STORAGE_NODE_PORT, "STORAGE_NODE_PORT", 0, 65535, 3001), nodeId: STORAGE_NODE_ID, token: STORAGE_NODE_TOKEN, root };
}
