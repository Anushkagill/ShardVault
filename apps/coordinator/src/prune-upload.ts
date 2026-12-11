// This CLI talks to PostgreSQL and the Storage Node directly. Coordinator server ko chalane ki
// zarurat nahi hai.
import { randomUUID } from "node:crypto";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { isUuid, NODE_TIMEOUT_MS } from "@shardvault/contracts";
import { createMetadataPool, StorageMetadata } from "@shardvault/database";
import { nodeConnection } from "./config.js";
import { StorageNodeClient } from "./storage-node-client.js";

// The inputs identify one failed upload and its configured node. An active upload needs explicit
// abandoned mode and the operator's quiescence steps.
export async function pruneUpload(
  db: Pick<StorageMetadata, "preparePrune" | "finishPrune">, node: Pick<StorageNodeClient, "prune">,
  fileId: string, nodeId: string, abandoned: boolean,
): Promise<void> {
  if (!isUuid(fileId)) throw new Error("Provide a valid upload UUID.");
  const state = await db.preparePrune(fileId, nodeId, abandoned);
  // A prior confirmed cleanup can return immediately. Other non-pending states have no deletion
  // permission.
  if (state === "clean") return;
  if (state !== "pending") throw new Error("The upload is not eligible for cleanup.");
  // First transaction is committed here. HTTP ke dauran koi PostgreSQL row lock nahi hai.
  // No database lock is open here. The node confirms that this upload directory is absent,
  // including when a previous cleanup already deleted it.
  await node.prune(fileId, randomUUID(), AbortSignal.timeout(NODE_TIMEOUT_MS));
  // Clear the flag only after a verified delete acknowledgement. Retry is safe if this fails.
  // Record the confirmed deletion in a second short database transaction. If that update fails, the
  // operator can repeat the same command.
  await db.finishPrune(fileId, nodeId);
}

// Run the command-line entry only when invoked directly. The exported operation is safe to import
// without starting the CLI.
if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  try {
    const [fileId, mode, ...extra] = process.argv.slice(2);
    if (!fileId || !isUuid(fileId) || (mode !== undefined && mode !== "--abandoned") || extra.length) {
      throw new Error("Usage");
    }
    const config = nodeConnection(process.env);
    const pool = createMetadataPool(process.env.DATABASE_URL);
    try { await pruneUpload(new StorageMetadata(pool), new StorageNodeClient(config), fileId, config.nodeId, mode === "--abandoned"); }
    finally { await pool.end(); }
    console.log("Storage cleanup confirmed.");
  } catch {
    console.error("Storage cleanup failed. Check the upload ID, node configuration, and maintenance procedure.");
    process.exitCode = 1;
  }
}
