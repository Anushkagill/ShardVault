// This file is the node's HTTP doorway. It validates a request and delegates disk work to
// ChunkStore.
import express from "express";
import type { ErrorRequestHandler, Request, Response } from "express";
import { pipeline } from "node:stream/promises";
import {
  errorResponse, header, HttpError, invalid, isDigest, isUuid, lengthHeader, log, MAX_CHUNK_BYTES,
  MAX_CHUNKS, MAX_TRANSFERS, NODE_TIMEOUT_MS, requestId, requireBinary,
} from "@shardvault/contracts";
import type { ChunkStore } from "./chunk-store.js";
import type { NodeConfig } from "./config.js";
import { authorizeInternal } from "./internal-auth.js";

const chunkRoute = "/internal/v1/files/:fileId/chunks/:index";

// Express extracts route parameters as text. Check the UUID and decimal index before turning that
// index into a number.
function coordinates(req: Request): { fileId: string; index: number } {
  const { fileId, index } = req.params;
  if (typeof fileId !== "string" || !isUuid(fileId) || typeof index !== "string" ||
      !/^(0|[1-9][0-9]{0,3})$/.test(index) || Number(index) >= MAX_CHUNKS) {
    throw invalid("Invalid file ID or chunk index.");
  }
  return { fileId, index: Number(index) };
}

// The caller supplies checked settings and a real store. Tests can start the same app under a
// fresh temporary root.
export function createStorageApp(config: NodeConfig, store: ChunkStore) {
  const app = express();
  app.disable("x-powered-by");
  let active = 0;

  // I/O slots bound work even if an upstream request times out and retries.
  // Count active reads, writes, and prunes. Combine a timeout with a disconnect signal so
  // unfinished disk work can stop and the slot is released.
  async function limited(req: Request, res: Response, work: (signal: AbortSignal) => Promise<void>): Promise<void> {
    if (active >= MAX_TRANSFERS) throw new HttpError(503, "NODE_BUSY", "Storage Node is busy.");
    active++;
    const disconnected = new AbortController();
    const onClose = () => { if (!res.writableFinished) disconnected.abort(); };
    const signal = AbortSignal.any([disconnected.signal, AbortSignal.timeout(NODE_TIMEOUT_MS)]);
    const onAbort = () => { if (!req.complete) req.destroy(); };
    res.once("close", onClose);
    signal.addEventListener("abort", onAbort, { once: true });
    try {
      await work(signal);
    } catch (error) {
      if (signal.aborted) throw new HttpError(503, "NODE_TIMEOUT", "Storage Node request ended.");
      throw error;
    } finally {
      signal.removeEventListener("abort", onAbort);
      res.removeListener("close", onClose);
      active--;
    }
  }

  app.use((req, res, next) => {
    res.setHeader("X-Request-Id", requestId(req));
    next();
  });
  // This middleware runs before internal routes. Check the authorization header, then add the known
  // node ID to accepted responses, including bodyless 204 replies.
  app.use("/internal/v1", (req, res, next) => {
    // Auth before validation or disk I/O. The response header also works for 204.
    authorizeInternal(req, config);
    res.setHeader("X-Storage-Node-Id", config.nodeId);
    next();
  });

  // Read the raw chunk stream with its declared length and digest. A newly published chunk gets
  // 201, and an identical verified retry gets 200.
  app.put(chunkRoute, async (req, res) => {
    const { fileId, index } = coordinates(req);
    requireBinary(req);
    const sizeBytes = lengthHeader(req, MAX_CHUNK_BYTES);
    const sha256 = header(req, "x-chunk-sha256");
    if (!sizeBytes || !sha256 || !isDigest(sha256)) throw invalid("A nonempty chunk and SHA-256 are required.");
    await limited(req, res, async (signal) => {
      const created = await store.put(fileId, index, sizeBytes, sha256, req.iterator({ destroyOnReturn: false }), signal);
      // A timed-out caller can retry the same write. A late acknowledgement is unnecessary.
      signal.throwIfAborted();
      res.status(created ? 201 : 200).json({ nodeId: config.nodeId, fileId, index, sizeBytes, sha256 });
    });
  });

  // Give pipeline the disk stream, HTTP response, and cancel signal. Close the file handle even if
  // the caller disconnects.
  app.get(chunkRoute, async (req, res) => {
    if (req.method !== "GET") throw new HttpError(405, "METHOD_NOT_ALLOWED", "Use GET to read a chunk.");
    const { fileId, index } = coordinates(req);
    await limited(req, res, async (signal) => {
      const { file, size } = await store.read(fileId, index);
      try {
        res.setHeader("Content-Type", "application/octet-stream");
        res.setHeader("Content-Length", size);
        await pipeline(file.createReadStream(), res, { signal });
      } finally { await file.close(); }
    });
  });

  // Only a validated file ID reaches the prune method. Return 204 after the upload directory is
  // absent; a repeat can confirm the same result.
  app.delete("/internal/v1/uploads/:fileId/chunks", async (req, res) => {
    const { fileId } = req.params;
    if (!isUuid(fileId)) throw invalid("Invalid file ID.");
    await limited(req, res, async (signal) => {
      await store.prune(fileId, signal);
      signal.throwIfAborted();
      res.status(204).end();
    });
  });

  app.use((_req, _res, next) => next(new HttpError(404, "NOT_FOUND", "Route not found.")));
  // Send safe, consistent errors and log the request ID. Unread input can close the connection so
  // it does not keep using resources after rejection.
  const errors: ErrorRequestHandler = (error: unknown, req, res, next) => {
    // Express needs four parameters to identify an error handler.
    void next;
    const id = String(res.getHeader("X-Request-Id"));
    if (!req.complete && !res.headersSent) res.setHeader("Connection", "close");
    log("storage-node", "request_failed", { requestId: id, nodeId: config.nodeId, code: error instanceof HttpError ? error.code : "DISK_OR_INTERNAL_ERROR" }, "warn");
    errorResponse(res, error instanceof URIError ? invalid("Invalid route parameter.") : error, id);
  };
  app.use(errors);
  return app;
}
