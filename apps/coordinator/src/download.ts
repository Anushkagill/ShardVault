// Rebuild the complete file before sending a success response. Aakhri chunk bhi corrupt ho sakta
// hai, so we check it before the client gets bytes.
import { createHash } from "node:crypto";
import { open } from "node:fs/promises";
import { pipeline } from "node:stream/promises";
import type { Response } from "express";
import { HttpError, MAX_FILE_BYTES } from "@shardvault/contracts";
import { completeManifest } from "@shardvault/database";
import type { StorageMetadata } from "@shardvault/database";
import type { DownloadTemps } from "./download-temp.js";
import type { StorageNodeClient } from "./storage-node-client.js";

// Serve known safe content types from the metadata. Unknown or active types use generic binary
// and an attachment header.
const servedTypes = new Set(["text/plain", "image/png", "image/jpeg", "image/gif", "application/octet-stream"]);

// The workflow needs the committed file ID, metadata and node readers, a temp helper, an HTTP
// response and a stop signal.
export async function download(
  metadata: Pick<StorageMetadata, "loadDownload">, node: Pick<StorageNodeClient, "get">, expectedNodeId: string, temps: DownloadTemps,
  fileId: string, response: Response, requestId: string, signal: AbortSignal,
): Promise<void> {
  let manifest: Awaited<ReturnType<StorageMetadata["loadDownload"]>>;
  try { manifest = await metadata.loadDownload(fileId); }
  catch { throw new HttpError(503, "DATABASE_UNAVAILABLE", "File metadata is temporarily unavailable."); }
  if (!manifest) throw new HttpError(404, "FILE_NOT_FOUND", "File could not be found.");
  const { file, chunks } = manifest;
  // Check that PostgreSQL describes a complete, allowed file before contacting the node. The
  // configured node ID must also match this record.
  if (!completeManifest(file, chunks) || file.sizeBytes > MAX_FILE_BYTES) {
    throw new HttpError(502, "INVALID_MANIFEST", "Committed file metadata is incomplete.");
  }
  if (file.nodeId !== expectedNodeId) throw new HttpError(503, "STORAGE_NODE_UNAVAILABLE", "The file belongs to another configured node.");
  signal.throwIfAborted();
  // The helper owns the temporary directory. This callback writes a private file, closes it, then
  // opens the checked copy for reading.
  await temps.withFile(requestId, async (path) => {
    const output = await open(path, "wx", 0o600);
    const whole = createHash("sha256");
    let total = 0;
    try {
      for (const chunk of chunks) {
        signal.throwIfAborted();
        // Verify the actual bytes against this chunk's stored size and SHA-256. A correct HTTP status
        // alone cannot prove the disk bytes are unchanged.
        const data = await node.get(chunk, requestId, signal);
        if (data.length !== chunk.sizeBytes || createHash("sha256").update(data).digest("hex") !== chunk.sha256) {
          throw new HttpError(502, "STORED_CHUNK_INVALID", "A required chunk failed verification.");
        }
        total += data.length;
        whole.update(data);
        let written = 0;
        // A write may accept only part of the buffer. Keep writing the remaining bytes so the temporary
        // copy stays exact.
        while (written < data.length) {
          signal.throwIfAborted();
          const part = await output.write(data, written, data.length - written);
          if (!part.bytesWritten) throw new Error("Temporary file write made no progress.");
          written += part.bytesWritten;
        }
      }
    } finally { await output.close(); }
    // Verify the whole-file byte count and digest after the ordered chunks are joined, including the
    // empty-file case.
    if (total !== file.sizeBytes || whole.digest("hex") !== file.sha256) {
      throw new HttpError(502, "STORED_FILE_INVALID", "The reconstructed file failed verification.");
    }
    signal.throwIfAborted();
    // Open the verified copy before sending headers. If opening fails, JSON is still possible.
    const verified = await open(path, "r");
    try {
      signal.throwIfAborted();
      // Puri file verify hone ke baad 200 bhejo. A corrupt last chunk can still return JSON.
      // Use the stored name as a download name and set the expected length. If the stream breaks after
      // this point, the client can notice missing bytes.
      response.attachment(file.name);
      response.setHeader("Content-Type", servedTypes.has(file.contentType) ? file.contentType : "application/octet-stream");
      response.setHeader("Content-Length", file.sizeBytes);
      response.setHeader("X-Content-Type-Options", "nosniff");
      await pipeline(verified.createReadStream(), response, { signal });
    } finally { await verified.close(); }
  });
}
