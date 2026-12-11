// These tests isolate Coordinator decisions, then use real loopback HTTP or a temporary directory
// where the boundary matters.
import { createHash, randomUUID } from "node:crypto";
import { createServer, IncomingMessage, ServerResponse } from "node:http";
import { Socket } from "node:net";
import { mkdir, mkdtemp, readdir, rm, symlink, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type { FileRecord } from "@shardvault/database";
import type { CoordinatorConfig } from "../src/config.js";
import { createCoordinatorApp } from "../src/app.js";
import { DownloadTemps } from "../src/download-temp.js";
import { StorageNodeClient } from "../src/storage-node-client.js";
import { TransferLimits } from "../src/transfer-limits.js";
import { upload } from "../src/upload.js";
import type { UploadMetadata } from "../src/upload.js";

const config: CoordinatorConfig = {
  nodeId: "expected", token: "a".repeat(64), origin: new URL("http://127.0.0.1:3001"),
  port: 0, chunkSizeBytes: 65536, tempRoot: tmpdir(),
};
const fields = { key: randomUUID(), name: "file.txt", contentType: "text/plain", sizeBytes: 4 };
const payload = Buffer.from("test");
const checksum = createHash("sha256").update(payload).digest("hex");
const file: FileRecord = {
  ...fields, id: randomUUID(), nodeId: config.nodeId, chunkSizeBytes: config.chunkSizeBytes,
  status: "UPLOADING", sha256: null, failureCode: null, cleanupPending: false,
};
const committed: FileRecord = { ...file, sha256: checksum, status: "COMMITTED" };
const failed: FileRecord = { ...file, status: "FAILED", failureCode: "UPLOAD_FAILED", cleanupPending: true };

// The fake database and node functions record calls and let us fail one step on purpose. Tests
// use the production upload workflow with these substitutes.
function setup() {
  const metadata = {
    claimUpload: vi.fn<UploadMetadata["claimUpload"]>().mockResolvedValue({ file, created: true }),
    recordIntent: vi.fn<UploadMetadata["recordIntent"]>().mockResolvedValue(undefined),
    markStored: vi.fn<UploadMetadata["markStored"]>().mockResolvedValue(undefined),
    commitUpload: vi.fn<UploadMetadata["commitUpload"]>().mockResolvedValue(committed),
    failUpload: vi.fn<UploadMetadata["failUpload"]>().mockResolvedValue(failed),
  };
  const node = { put: vi.fn<StorageNodeClient["put"]>().mockResolvedValue(undefined) };
  async function* source(bytes: Buffer) { yield bytes; }
  return { metadata, node, run: (bytes = payload) => upload(metadata, node, config, source(bytes), fields, randomUUID(), new AbortController().signal) };
}

// Check the order inside the fake node write. Then simulate a missing COMMIT reply and verify the
// durable database state wins.
it("records intent before writing and resolves a lost COMMIT reply from durable state", async () => {
  const { metadata, node, run } = setup();
  node.put.mockImplementation(async () => {
    expect(metadata.recordIntent).toHaveBeenCalledOnce();
    expect(metadata.markStored).not.toHaveBeenCalled();
  });
  metadata.commitUpload.mockRejectedValue(new Error("reply lost"));
  metadata.failUpload.mockResolvedValue(committed);
  expect(await run()).toEqual({ status: 201, body: { fileId: file.id, sizeBytes: 4, chunkCount: 1 } });
});

// A successful node write followed by a failed SQL update must leave a trace and must not commit
// the file.
it("keeps the intent and fails after a post-write metadata error", async () => {
  const { metadata, node, run } = setup();
  metadata.markStored.mockRejectedValue(new Error("write failed"));
  await expect(run()).rejects.toMatchObject({ code: "UPLOAD_FAILED" });
  expect(node.put).toHaveBeenCalledOnce();
  expect(metadata.failUpload).toHaveBeenCalledWith(file.id, "UPLOAD_FAILED");
  expect(metadata.commitUpload).not.toHaveBeenCalled();
});

// Use two same-size inputs with different bytes. That catches an incorrect replay implementation
// that only compares header length.
it("replays actual identical bytes without opening another chunk write", async () => {
  const { metadata, node, run } = setup();
  metadata.claimUpload.mockResolvedValue({ file: committed, created: false });
  expect((await run()).status).toBe(200);
  await expect(run(Buffer.from("else"))).rejects.toMatchObject({ code: "IDEMPOTENCY_CONFLICT" });
  expect(node.put).not.toHaveBeenCalled();
});

// A tiny HTTP server sends the wrong ID in the header or in the receipt body. The client must
// refuse both forms.
it("checks the node ID in both the response header and acknowledgement body", async () => {
  let wrongHeader = true;
  const service = createServer((req, res) => {
    req.resume();
    req.once("end", () => {
      res.setHeader("X-Storage-Node-Id", wrongHeader ? "other" : config.nodeId);
      res.end(JSON.stringify({ fileId: file.id, sizeBytes: 4, index: 0, sha256: checksum, nodeId: "other" }));
    });
  });
  await new Promise<void>((resolve) => service.listen(0, "127.0.0.1", resolve));
  try {
    const address = service.address();
    if (!address || typeof address === "string") throw new Error("Test server did not listen.");
    const client = new StorageNodeClient({ ...config, origin: new URL("http://127.0.0.1:" + address.port) });
    const attempt = () => client.put({ fileId: file.id, index: 0, sizeBytes: 4, sha256: checksum }, payload, randomUUID(), new AbortController().signal);
    await expect(attempt()).rejects.toMatchObject({ code: "NODE_ID_MISMATCH" });
    wrongHeader = false;
    await expect(attempt()).rejects.toMatchObject({ code: "NODE_ID_MISMATCH" });
  } finally {
    await new Promise<void>((resolve) => service.close(() => resolve()));
  }
});

// Hold four calls behind a promise, verify the fifth is rejected, then release them and prove a
// new slot becomes usable.
it("uses one four-slot limit and gives the slot back after work ends", async () => {
  const limits = new TransferLimits();
  let release = () => {};
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const run = () => {
    const request = new IncomingMessage(new Socket());
    return limits.run(request, new ServerResponse(request), () => gate);
  };
  const active = [run(), run(), run(), run()];
  try {
    await expect(run()).rejects.toMatchObject({ code: "TRANSFER_LIMIT_REACHED" });
  } finally { release(); await Promise.all(active); }
  await expect(run()).resolves.toBeUndefined();
});

// Use real disk entries to check cleanup, including one old generated folder, a recent one, and
// an unexpected link.
it("removes a temporary result after failure and sweeps only owned stale entries", async () => {
  const root = await mkdtemp(join(tmpdir(), "sv-coordinator-test-"));
  try {
    const temps = await DownloadTemps.create(root);
    await expect(temps.withFile(randomUUID(), async (path) => {
      await writeFile(path, "broken");
      throw new Error("reconstruction failed");
    })).rejects.toThrow("reconstruction failed");
    expect(await readdir(root)).toEqual([]);
    const stale = join(root, "shardvault-download-AbCdE1");
    const recent = join(root, "shardvault-download-AbCdE2");
    await mkdir(stale);
    await mkdir(recent);
    await mkdir(join(root, "unrelated"));
    await symlink(recent, join(root, "shardvault-download-AbCdE3"), process.platform === "win32" ? "junction" : "dir");
    await writeFile(join(stale, "download.bin"), "remove");
    const old = new Date(Date.now() - 7_200_000);
    await utimes(stale, old, old);
    await temps.sweep();
    expect((await readdir(root)).sort()).toEqual(["shardvault-download-AbCdE2", "shardvault-download-AbCdE3", "unrelated"]);
  } finally { await rm(root, { recursive: true, force: true }); }
});

// Disconnect a real HTTP client after reconstruction has opened a file. Wait for cleanup to
// finish instead of assuming it happened immediately.
it("cleans the temporary file when an HTTP client disconnects during reconstruction", async () => {
  const root = await mkdtemp(join(tmpdir(), "sv-disconnect-test-"));
  try {
    const temps = await DownloadTemps.create(root);
    const { metadata, node } = setup();
    const chunk = { fileId: file.id, index: 0, sizeBytes: 4, sha256: checksum, status: "STORED" as const };
    let entered = () => {};
    const started = new Promise<void>((resolve) => { entered = resolve; });
    // The download has opened a real temporary file before waiting here for node bytes.
    const get: StorageNodeClient["get"] = (_chunk, _id, signal) => new Promise<Buffer>((_resolve, reject) => {
      signal.addEventListener("abort", () => reject(signal.reason), { once: true });
      entered();
    });
    const app = createCoordinatorApp(config, { ...metadata, loadDownload: async () => ({ file: committed, chunks: [chunk] }) },
      { ...node, get }, temps, new TransferLimits());
    const service = await new Promise<ReturnType<typeof app.listen>>((resolve, reject) => {
      const server = app.listen(0, "127.0.0.1", (error) => { if (error) reject(error); else resolve(server); });
    });
    const abort = new AbortController();
    try {
      const address = service.address();
      if (!address || typeof address === "string") throw new Error("Test server did not listen.");
      const request = fetch("http://127.0.0.1:" + address.port + "/v1/files/" + file.id, { signal: abort.signal })
        .catch((error: unknown) => error);
      await started;
      abort.abort();
      expect(await request).toMatchObject({ name: "AbortError" });
      await vi.waitFor(async () => { expect(await readdir(root)).toEqual([]); });
    } finally {
      abort.abort();
      await new Promise<void>((resolve) => service.close(() => resolve()));
    }
  } finally { await rm(root, { recursive: true, force: true }); }
});

// Trigger disconnect and shutdown separately to confirm both reach the operation's abort signal.
it("cancels a transfer on client disconnect or graceful shutdown", async () => {
  for (const shutdown of [false, true]) {
    const limits = new TransferLimits();
    const request = new IncomingMessage(new Socket());
    request.complete = true;
    const response = new ServerResponse(request);
    const active = limits.run(request, response, (signal) => new Promise<void>((resolve) => {
      signal.addEventListener("abort", () => resolve(), { once: true });
    }));
    if (shutdown) limits.shutdown();
    else response.emit("close");
    await active;
  }
});
