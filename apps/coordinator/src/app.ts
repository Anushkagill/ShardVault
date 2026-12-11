// This file connects Express routes to upload and download workflows. Route ka kaam request ko
// sahi function ke paas bhejna hai.
import express from "express";
import type { ErrorRequestHandler } from "express";
import { errorResponse, HttpError, invalid, isUuid, log, requestId } from "@shardvault/contracts";
import type { CoordinatorConfig } from "./config.js";
import { download } from "./download.js";
import type { DownloadTemps } from "./download-temp.js";
import type { StorageNodeClient } from "./storage-node-client.js";
import type { TransferLimits } from "./transfer-limits.js";
import { upload, uploadHeaders } from "./upload.js";
import type { UploadMetadata } from "./upload.js";
import type { StorageMetadata } from "@shardvault/database";

// This factory receives the required features. Pick narrows TypeScript types to just the database
// and node methods these routes use.
export function createCoordinatorApp(
  config: CoordinatorConfig, metadata: UploadMetadata & Pick<StorageMetadata, "loadDownload">,
  node: Pick<StorageNodeClient, "put" | "get">, temps: DownloadTemps, limits: TransferLimits,
) {
  const app = express();
  app.disable("x-powered-by");
  // Give each request a correlation ID before handling a route. Middleware calls next to pass
  // control to the next step.
  app.use((req, res, next) => { res.setHeader("X-Request-Id", requestId(req)); next(); });

  // Validate metadata before taking an active transfer slot. Then pass the raw request iterator,
  // headers and cancel signal into upload.ts.
  app.post("/v1/files", async (req, res) => {
    const fields = uploadHeaders(req);
    const id = String(res.getHeader("X-Request-Id"));
    // No whole-body parser. Request ke bytes stream se seedhe chunker ko jaate hain.
    await limits.run(req, res, async (signal) => {
      const result = await upload(metadata, node, config, req.iterator({ destroyOnReturn: false }), fields, id, signal);
      signal.throwIfAborted();
      res.status(result.status).json(result.body);
    });
  });

  // Validate the file ID and use the same transfer gate for downloads. download.ts will only serve
  // a committed manifest.
  app.get("/v1/files/:fileId", async (req, res) => {
    if (req.method !== "GET") throw new HttpError(405, "METHOD_NOT_ALLOWED", "Use GET to download a file.");
    const { fileId } = req.params;
    if (!isUuid(fileId)) throw invalid("Invalid file ID.");
    const id = String(res.getHeader("X-Request-Id"));
    await limits.run(req, res, (signal) => download(metadata, node, config.nodeId, temps, fileId, res, id, signal));
  });

  app.use((_req, _res, next) => next(new HttpError(404, "NOT_FOUND", "Route not found.")));
  // Express calls this after a rejected route. Log a request ID and safe error code, then let the
  // common helper handle JSON or a broken stream.
  const errors: ErrorRequestHandler = (error: unknown, req, res, next) => {
    void next;
    const id = String(res.getHeader("X-Request-Id"));
    if (!req.complete && !res.headersSent) res.setHeader("Connection", "close");
    log("coordinator", "request_failed", { requestId: id, code: error instanceof HttpError ? error.code : "INTERNAL_ERROR" }, "warn");
    errorResponse(res, error instanceof URIError ? invalid("Invalid route parameter.") : error, id);
  };
  app.use(errors);
  return app;
}
