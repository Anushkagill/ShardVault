// The upload workflow coordinates the database and Storage Node. The ordering here keeps
// incomplete data out of downloads.
import { createHash, randomUUID } from "node:crypto";
import type { IncomingMessage } from "node:http";
import { header, HttpError, invalid, isUuid, lengthHeader, MAX_FILE_BYTES, requireBinary } from "@shardvault/contracts";
import type { FileRecord, StorageMetadata } from "@shardvault/database";
import { chunksFrom } from "./chunking.js";
import type { CoordinatorConfig } from "./config.js";
import type { StorageNodeClient } from "./storage-node-client.js";

// Pick describes only the five record operations this workflow needs. A test can substitute these
// functions without running a database.
export type UploadMetadata = Pick<StorageMetadata, "claimUpload" | "recordIntent" | "markStored" | "commitUpload" | "failUpload">;

// Check headers before reading file bytes. A percent-encoded display name travels safely as a
// header, and the original name stays out of storage paths.
export function uploadHeaders(request: IncomingMessage) {
  requireBinary(request);
  const sizeBytes = lengthHeader(request, MAX_FILE_BYTES);
  const key = header(request, "idempotency-key");
  const encodedName = header(request, "x-file-name");
  if (!key || !isUuid(key) || !encodedName || encodedName.length > 765) throw invalid("A UUID upload key and filename are required.");
  let name: string;
  try { name = decodeURIComponent(encodedName); }
  catch { throw invalid("The filename is not valid UTF-8."); }
  if (!name.trim() || Buffer.byteLength(name) > 255 || /[\p{Cc}/\\]/u.test(name) || name === "." || name === "..") {
    throw invalid("Invalid filename.");
  }
  // The file's declared media type is metadata. Normalize it for comparison on retries; actual
  // upload bytes still use application/octet-stream.
  const contentType = (header(request, "x-file-content-type") ?? "application/octet-stream").toLowerCase();
  if (contentType.length > 127 || !/^[a-z0-9][a-z0-9!#$&^_.+-]*\/[a-z0-9][a-z0-9!#$&^_.+-]*$/.test(contentType)) {
    throw invalid("Invalid file content type.");
  }
  return { key, name, contentType, sizeBytes };
}

// The file ID identifies the committed file. Calculate the number of chunks with round-up
// division so a partial last chunk counts once.
function receipt(file: FileRecord) {
  return { fileId: file.id, sizeBytes: file.sizeBytes, chunkCount: Math.ceil(file.sizeBytes / file.chunkSizeBytes) };
}

// 503 with the same-key instruction tells a caller that the database outcome is uncertain. Nayi
// key se galti se ek aur upload ban sakta hai.
function databaseProblem(): HttpError {
  return new HttpError(503, "UPLOAD_OUTCOME_UNKNOWN", "The upload outcome could not be confirmed. Retry with the same key.");
}

// Read from an async stream, use checked fields, and honor the cancellation signal. Successful
// results contain a status and a small receipt.
export async function upload(
  metadata: UploadMetadata, node: Pick<StorageNodeClient, "put">, config: CoordinatorConfig,
  input: AsyncIterable<Uint8Array>, fields: ReturnType<typeof uploadHeaders>, requestId: string, signal: AbortSignal,
) {
  signal.throwIfAborted();
  let reservation: Awaited<ReturnType<UploadMetadata["claimUpload"]>>;
  try {
    reservation = await metadata.claimUpload({ ...fields, id: randomUUID(), chunkSizeBytes: config.chunkSizeBytes, nodeId: config.nodeId });
  } catch { throw databaseProblem(); }
  const { file, created } = reservation;
  // An existing key is a retry lookup. Check its state and recorded details, then hash the replay
  // bytes to make sure the client meant the same upload.
  if (!created) {
    // Same key ka matlab same upload. Compare metadata and the actual replay bytes.
    if (file.status === "UPLOADING") throw new HttpError(409, "UPLOAD_IN_PROGRESS", "This key already has an active upload.");
    if (file.status === "FAILED") throw new HttpError(409, "UPLOAD_FAILED", "Use a new key for a new upload attempt.");
    if (file.name !== fields.name || file.contentType !== fields.contentType || file.sizeBytes !== fields.sizeBytes) {
      throw new HttpError(409, "IDEMPOTENCY_CONFLICT", "The upload key was used with different file details.");
    }
    const replay = createHash("sha256");
    for await (const chunk of chunksFrom(input, file.chunkSizeBytes, fields.sizeBytes, signal)) replay.update(chunk);
    if (replay.digest("hex") !== file.sha256) throw new HttpError(409, "IDEMPOTENCY_CONFLICT", "The upload key was used with different bytes.");
    return { status: 200, body: receipt(file) };
  }

  let digest: string | undefined;
  try {
    const whole = createHash("sha256");
    let index = 0;
    for await (const bytes of chunksFrom(input, file.chunkSizeBytes, file.sizeBytes, signal)) {
      whole.update(bytes);
      const chunk = { fileId: file.id, index, sizeBytes: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex") };
      // Record the planned chunk before asking the node to write it. If acknowledgement or metadata
      // later fails, the chunk can still be found for cleanup.
      await metadata.recordIntent(chunk);
      signal.throwIfAborted();
      await node.put(chunk, bytes, requestId, signal);
      signal.throwIfAborted();
      // A verified acknowledgement has returned. Only now tell PostgreSQL that this index is stored.
      await metadata.markStored(file.id, index);
      index++;
    }
    digest = whole.digest("hex");
    signal.throwIfAborted();
    // Wait until all chunks have completed and PostgreSQL commits the whole file before returning
    // 201.
    const committed = await metadata.commitUpload(file.id, digest);
    signal.throwIfAborted();
    return { status: 201, body: receipt(committed) };
  } catch (error) {
    const problem = error instanceof HttpError ? error : new HttpError(503, "UPLOAD_FAILED", "The upload did not finish.");
    let outcome: FileRecord | undefined;
    // If COMMIT landed but its response was lost, the durable state wins.
    try { outcome = await metadata.failUpload(file.id, signal.aborted ? "UPLOAD_INTERRUPTED" : problem.code); }
    catch { throw databaseProblem(); }
    signal.throwIfAborted();
    // If a commit reply was lost, the committed row and matching digest prove the file succeeded.
    // Otherwise report a confirmed failure or uncertain outcome.
    if (outcome?.status === "COMMITTED" && digest && outcome.sha256 === digest) {
      return { status: 201, body: receipt(outcome) };
    }
    if (outcome?.status !== "FAILED") throw databaseProblem();
    throw problem;
  }
}
