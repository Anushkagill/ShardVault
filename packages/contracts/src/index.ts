// Both services use these shared rules. Ek jagah values define karo, taaki dono apps agree on
// limits and message shapes.
import { randomUUID } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";

// Both processes must agree on these limits. Ek jagah values hain, so they match.
export const MAX_CHUNK_BYTES = 4 * 1024 * 1024;
export const MIN_CHUNK_BYTES = 64 * 1024;
export const MAX_FILE_BYTES = 64 * 1024 * 1024;
// Divide the largest file size by the smallest chunk size to get the maximum possible chunk
// count, 1,024.
export const MAX_CHUNKS = MAX_FILE_BYTES / MIN_CHUNK_BYTES;
// The short timeout covers a node call. The longer one covers a whole client transfer. Each
// service keeps its own count of active work.
export const MAX_TRANSFERS = 4;
export const NODE_TIMEOUT_MS = 10_000;
export const TRANSFER_TIMEOUT_MS = 120_000;

// Use a fixed lowercase ID shape before adding an ID to a URL or disk path. Filenames need
// separate rules because they are user-facing text.
export const isUuid = (value: string): boolean =>
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(value);
// A digest is a fingerprint made from the bytes. The hex format also fits our token, but the
// token is a secret and authenticates the caller.
export const isDigest = (value: string): boolean => /^[a-f0-9]{64}$/.test(value);
export const isNodeId = (value: string): boolean => /^[a-z0-9][a-z0-9-]{0,62}$/.test(value);
export const isNodeToken = (value: string): boolean => /^[a-f0-9]{64}$/.test(value);

// This is the node's write receipt. The Coordinator checks all these facts before it marks the
// chunk STORED.
export interface ChunkAcknowledgement {
  nodeId: string;
  fileId: string;
  index: number;
  sizeBytes: number;
  sha256: string;
}

// Only our own fixed messages get back to the client. Raw driver errors may contain secrets.
export class HttpError extends Error {
  constructor(readonly status: number, readonly code: string, message: string) {
    super(message);
  }
}

// Use one helper for the common bad-input status and code. Each call supplies a safe message
// about the field that needs attention.
export function invalid(message: string): HttpError {
  return new HttpError(400, "INVALID_INPUT", message);
}

// Return one header value, or undefined if it is absent. Repeated headers are rejected so
// different parts of the system do not pick different values.
export function header(request: IncomingMessage, name: string): string | undefined {
  // headersDistinct preserves duplicates, which a combined string can hide.
  const values = request.headersDistinct[name];
  if (values && values.length !== 1) throw invalid("Supply one value for " + name + ".");
  return values?.[0];
}

// Check the header text before converting it to a number. Missing length, invalid length and
// oversized requests get separate responses before the body is read.
export function lengthHeader(request: IncomingMessage, limit: number): number {
  const raw = header(request, "content-length");
  if (raw === undefined) throw new HttpError(411, "LENGTH_REQUIRED", "Content-Length is required.");
  if (!/^(0|[1-9][0-9]*)$/.test(raw)) throw invalid("Invalid Content-Length.");
  const length = Number(raw);
  if (length > limit) throw new HttpError(413, "BODY_TOO_LARGE", "The body exceeds the size limit.");
  return length;
}

// Both write endpoints accept raw bytes. Reject other body formats or encodings so the chunk hash
// is calculated on exactly the bytes that should be stored.
export function requireBinary(request: IncomingMessage): void {
  const media = header(request, "content-type");
  const encoding = header(request, "content-encoding");
  if (media?.toLowerCase() !== "application/octet-stream" || (encoding && encoding.toLowerCase() !== "identity")) {
    throw new HttpError(415, "UNSUPPORTED_MEDIA_TYPE", "Send raw application/octet-stream bytes.");
  }
}

// One valid request ID connects the logs across services. Generate one when the caller gives none
// or sends an unusable value.
export function requestId(request: IncomingMessage): string {
  const values = request.headersDistinct["x-request-id"];
  const value = values?.[0];
  return values?.length === 1 && value && isUuid(value) ? value : randomUUID();
}

// Known HttpErrors provide safe messages. Unknown errors get a generic reply. If a response
// already started, close it so the client can detect the missing bytes.
export function errorResponse(response: ServerResponse, error: unknown, id: string): void {
  // Once headers are out, the client must detect a broken transfer by its missing bytes.
  if (response.destroyed || response.writableEnded) return;
  if (response.headersSent) {
    response.destroy();
    return;
  }
  const problem = error instanceof HttpError
    ? error
    : new HttpError(500, "INTERNAL_ERROR", "The request could not be completed.");
  response.statusCode = problem.status;
  response.setHeader("Content-Type", "application/json");
  response.end(JSON.stringify({ error: { code: problem.code, message: problem.message, requestId: id } }));
}

export function log(service: string, event: string, fields: Record<string, string | number>, level = "info"): void {
  // Only pass known safe fields. Token aur file bytes log mein nahi chahiye.
  console.log(JSON.stringify({ timestamp: new Date().toISOString(), level, service, event, ...fields }));
}

// Environment variables are text. Convert to an integer at startup and reject values outside the
// allowed range. Use the fallback when the setting is absent.
export function integerSetting(value: string | undefined, name: string, min: number, max: number, fallback: number): number {
  if (value === undefined) return fallback;
  const number = Number(value);
  if (!/^[0-9]+$/.test(value) || !Number.isInteger(number) || number < min || number > max) {
    throw new Error(name + " is outside its allowed range.");
  }
  return number;
}
