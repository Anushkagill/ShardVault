// All Coordinator and maintenance calls to the Storage Node pass through here. The fixed origin
// keeps credentials on this local connection.
import { request } from "node:http";
import type { IncomingMessage, OutgoingHttpHeaders } from "node:http";
import { header, HttpError, NODE_TIMEOUT_MS } from "@shardvault/contracts";
import type { ChunkAcknowledgement } from "@shardvault/contracts";
import type { ChunkRecord } from "@shardvault/database";
import type { NodeConnection } from "./config.js";

// Copy response bytes into one bounded buffer. Reject responses larger than the size the caller
// expects.
async function receive(response: IncomingMessage, limit: number): Promise<Buffer> {
  // We allocate once, with a known cap. Node ka response arbitrary size ka nahi padhte.
  const data = Buffer.alloc(limit);
  let size = 0;
  for await (const part of response) {
    if (size + part.length > limit) throw new HttpError(502, "INVALID_NODE_RESPONSE", "Storage Node response was too large.");
    data.set(part, size);
    size += part.length;
  }
  return data.subarray(0, size);
}

export class StorageNodeClient {
  constructor(private readonly config: NodeConnection) {}

  // Attach the caller token, expected node ID and request ID. Combine the transfer signal with a
  // fresh ten-second timeout that also covers reading the body.
  private async call<T>(
    method: string, path: string, requestId: string, signal: AbortSignal,
    consume: (response: IncomingMessage) => Promise<T>, headers: OutgoingHttpHeaders = {}, payload?: Buffer,
  ): Promise<T> {
    const timeout = AbortSignal.timeout(NODE_TIMEOUT_MS);
    const bounded = AbortSignal.any([signal, timeout]);
    let response: IncomingMessage | undefined;
    try {
      response = await new Promise<IncomingMessage>((resolve, reject) => {
        // Native HTTP reads the exact binary body and does not follow redirects.
        const outgoing = request(new URL(path, this.config.origin), {
          method, signal: bounded,
          headers: {
            ...headers,
            Authorization: "Bearer " + this.config.token,
            "X-Expected-Node-Id": this.config.nodeId,
            "X-Request-Id": requestId,
          },
        }, resolve);
        outgoing.once("error", reject);
        outgoing.end(payload);
      });
      if (response.statusCode === 503) throw new HttpError(503, "STORAGE_NODE_UNAVAILABLE", "Storage Node is temporarily unavailable.");
      // Before accepting a successful reply, check that its node ID header matches the configured node.
      // Yeh routing check hai; the bearer token does authentication.
      if (response.statusCode !== undefined && response.statusCode >= 200 && response.statusCode < 300 &&
          header(response, "x-storage-node-id") !== this.config.nodeId) {
        throw new HttpError(502, "NODE_ID_MISMATCH", "Unexpected Storage Node identity.");
      }
      return await consume(response);
    } catch (error) {
      if (error instanceof HttpError) throw error;
      throw new HttpError(503, timeout.aborted ? "STORAGE_NODE_TIMEOUT" : "STORAGE_NODE_UNAVAILABLE", "Storage Node request did not complete.");
    } finally {
      // Close a response whose body was not fully read. Otherwise a bad acknowledgement could leave
      // idle socket work around.
      if (response && !response.readableEnded) response.destroy();
    }
  }

  // Build the internal chunk route from the already validated file ID and index, not the display
  // filename.
  private path(chunk: Pick<ChunkRecord, "fileId" | "index">): string {
    return "/internal/v1/files/" + chunk.fileId + "/chunks/" + chunk.index;
  }

  // Send exact bytes and verify the returned receipt, including the node ID inside its JSON. The 4
  // KiB receipt cap avoids a large unexpected body.
  async put(chunk: Omit<ChunkRecord, "status">, bytes: Buffer, requestId: string, signal: AbortSignal): Promise<void> {
    const send = () => this.call("PUT", this.path(chunk), requestId, signal, async (res) => {
      if (res.statusCode !== 200 && res.statusCode !== 201) {
        throw new HttpError(502, "STORAGE_WRITE_FAILED", "Storage Node did not accept the chunk.");
      }
      let ack: Partial<ChunkAcknowledgement> | null;
      try { ack = JSON.parse((await receive(res, 4096)).toString("utf8")) as Partial<ChunkAcknowledgement> | null; }
      catch (error) {
        if (error instanceof HttpError) throw error;
        if (!res.complete) throw error;
        throw new HttpError(502, "INVALID_NODE_RESPONSE", "Storage Node returned an invalid acknowledgement.");
      }
      // Har acknowledgement checks identity and the exact chunk. Only then can SQL mark it stored.
      if (ack?.nodeId !== this.config.nodeId) throw new HttpError(502, "NODE_ID_MISMATCH", "Unexpected Storage Node identity.");
      if (ack.fileId !== chunk.fileId || ack.index !== chunk.index ||
          ack.sizeBytes !== chunk.sizeBytes || ack.sha256 !== chunk.sha256) {
        throw new HttpError(502, "INVALID_NODE_RESPONSE", "Storage Node acknowledged a different chunk.");
      }
    }, { "Content-Type": "application/octet-stream", "Content-Length": bytes.length, "X-Chunk-SHA256": chunk.sha256 }, bytes);

    try { await send(); }
    catch (error) {
      // Retry once only for a temporary 503 while the whole transfer is still active. A bad identity or
      // mismatched receipt is not a successful write.
      if (!(error instanceof HttpError) || error.status !== 503 || signal.aborted) throw error;
      // Same ID and bytes make a retry safe if the first acknowledgement was lost.
      await send();
    }
  }

  // Read at most the recorded number of bytes. The download workflow separately computes the actual
  // SHA-256 before using them.
  async get(chunk: ChunkRecord, requestId: string, signal: AbortSignal): Promise<Buffer> {
    return this.call("GET", this.path(chunk), requestId, signal, async (res) => {
      if (res.statusCode !== 200 || header(res, "content-length") !== String(chunk.sizeBytes)) {
        throw new HttpError(502, "STORED_CHUNK_INVALID", "A required chunk is missing or invalid.");
      }
      const bytes = await receive(res, chunk.sizeBytes);
      if (bytes.length !== chunk.sizeBytes) throw new HttpError(502, "STORED_CHUNK_INVALID", "Stored chunk length did not match.");
      return bytes;
    });
  }

  // The caller needs a confirmed 204 from the configured node and an empty body before recording
  // cleanup in the database.
  async prune(fileId: string, requestId: string, signal: AbortSignal): Promise<void> {
    await this.call("DELETE", "/internal/v1/uploads/" + fileId + "/chunks", requestId, signal, async (res) => {
      if (res.statusCode !== 204) throw new HttpError(502, "PRUNE_FAILED", "Storage Node did not confirm deletion.");
      await receive(res, 0);
    });
  }
}
