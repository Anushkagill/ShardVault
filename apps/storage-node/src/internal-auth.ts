// Shared credential check is separate from choosing the right node. Bearer token batata hai
// caller allowed hai; node ID sirf configured destination confirm karti hai.
import { timingSafeEqual } from "node:crypto";
import type { IncomingMessage } from "node:http";
import { header, HttpError, isNodeToken } from "@shardvault/contracts";
import type { NodeConfig } from "./config.js";

export function authorizeInternal(request: IncomingMessage, config: NodeConfig): void {
  // Token se caller authenticate hota hai. The node ID only checks the route.
  const values = request.headersDistinct.authorization;
  // Require a single Authorization header and a Bearer value with the correct length before
  // converting its hex digits into bytes.
  const match = values?.length === 1 ? /^Bearer ([a-f0-9]{64})$/i.exec(values[0] ?? "") : null;
  const value = match?.[1];
  // Compare equal-length bytes with timingSafeEqual. Every bad token gets the same 401 response
  // without sharing which characters matched.
  if (!value || !isNodeToken(value) ||
      !timingSafeEqual(Buffer.from(value, "hex"), Buffer.from(config.token, "hex"))) {
    throw new HttpError(401, "UNAUTHORIZED", "Internal credentials are required.");
  }
  // This second check prevents a valid internal caller from operating on an unexpected Storage
  // Node.
  if (header(request, "x-expected-node-id") !== config.nodeId) {
    throw new HttpError(409, "WRONG_NODE", "The configured Storage Node ID does not match.");
  }
}
