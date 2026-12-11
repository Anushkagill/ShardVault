// These component tests use a real loopback server and real disk. Temporary root test ke liye
// alag hai, so it does not point at the user's storage.
import { createHash, randomUUID } from "node:crypto";
import type { Server } from "node:http";
import { mkdir, mkdtemp, readFile, readdir, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createStorageApp } from "../src/app.js";
import { ChunkStore } from "../src/chunk-store.js";

const token = "a".repeat(64);
const nodeId = "test-node";
const digest = (value: string) => createHash("sha256").update(value).digest("hex");
let root: string;
let origin: string;
let server: Server;

// Open the test app once on an OS-assigned port and use the real bound address in the requests.
beforeAll(async () => {
  // Real HTTP and real disk, but a fresh directory. Test ka data safely alag hai.
  root = await mkdtemp(join(tmpdir(), "sv-node-test-"));
  const store = await ChunkStore.create(root);
  await new Promise<void>((resolve, reject) => {
    server = createStorageApp({ port: 0, nodeId, token, root }, store).listen(0, "127.0.0.1", (error) => {
      if (error) reject(error);
      else resolve();
    });
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Test server did not listen.");
  origin = "http://127.0.0.1:" + address.port;
});

// Close the HTTP server before removing the directory it used. The test owns that temporary root.
afterAll(async () => {
  if (server) await new Promise<void>((resolve) => server.close(() => resolve()));
  if (root) await rm(root, { recursive: true, force: true });
});

// Build a real internal PUT. Defaults send the correct credentials and expected node ID;
// individual tests override them to check bad input.
function put(fileId: string, value: string, checksum = digest(value), suppliedToken = token, expectedNodeId = nodeId) {
  return fetch(origin + "/internal/v1/files/" + fileId + "/chunks/0", {
    method: "PUT",
    headers: {
      Authorization: "Bearer " + suppliedToken, "X-Expected-Node-Id": expectedNodeId,
      "Content-Type": "application/octet-stream", "X-Chunk-SHA256": checksum,
    },
    body: value,
  });
}

describe("Storage Node", () => {
  // Confirm first write, identical retry, and conflict using the final file as evidence. A 200
  // alone would not prove correct disk bytes.
  it("writes real bytes, verifies a retry, and refuses different bytes at the same position", async () => {
    const id = randomUUID();
    const first = await put(id, "one");
    expect(first.status).toBe(201);
    expect(first.headers.get("x-storage-node-id")).toBe(nodeId);
    expect(await first.json()).toEqual({ nodeId, fileId: id, index: 0, sizeBytes: 3, sha256: digest("one") });
    expect((await put(id, "one")).status).toBe(200);
    expect((await put(id, "two")).status).toBe(409);
    expect(await readFile(join(root, id, "0.chunk"), "utf8")).toBe("one");
    expect(await readdir(join(root, id))).toEqual(["0.chunk"]);
    const loaded = await fetch(origin + "/internal/v1/files/" + id + "/chunks/0", {
      headers: { Authorization: "Bearer " + token, "X-Expected-Node-Id": nodeId },
    });
    expect(loaded.status).toBe(200);
    expect(await loaded.text()).toBe("one");
  });

  // Separate token, node ID and path validation cases. After rejection, confirm the attempted
  // upload directory was not created.
  it("authenticates before accepting a node ID or writing bytes", async () => {
    const id = randomUUID();
    expect((await put(id, "one", undefined, "b".repeat(64), nodeId)).status).toBe(401);
    expect((await put(id, "one", undefined, token, "wrong-node")).status).toBe(409);
    expect((await put("..%2Fescape", "one")).status).toBe(400);
    expect(await readdir(root)).not.toContain(id);
  });

  // Exercise both checksum rejection and an actual path conflict. We check that earlier or
  // unrelated bytes survive.
  it("removes an invalid temporary chunk and reports a real filesystem conflict", async () => {
    const invalidId = randomUUID();
    expect((await put(invalidId, "bad", digest("good"))).status).toBe(422);
    expect(await readdir(join(root, invalidId))).toEqual([]);
    const blocked = randomUUID();
    // A regular file cannot become our upload directory. This works on Windows too.
    await writeFile(join(root, blocked), "outside upload directory");
    expect((await put(blocked, "bytes")).status).toBe(500);
    expect(await readFile(join(root, blocked), "utf8")).toBe("outside upload directory");
  });

  // Use a junction on Windows or a symlink elsewhere. This proves the store refuses a link and
  // repeated deletion still confirms absence.
  it("rejects a directory link and verifies an idempotent targeted prune", async () => {
    const linked = randomUUID();
    const actual = join(root, "unrelated");
    await mkdir(actual);
    await writeFile(join(actual, "0.chunk"), "keep");
    await symlink(actual, join(root, linked), process.platform === "win32" ? "junction" : "dir");
    expect((await put(linked, "changed")).status).toBe(500);
    expect(await readFile(join(actual, "0.chunk"), "utf8")).toBe("keep");

    const id = randomUUID();
    await put(id, "remove");
    const prune = () => fetch(origin + "/internal/v1/uploads/" + id + "/chunks", {
      method: "DELETE", headers: { Authorization: "Bearer " + token, "X-Expected-Node-Id": nodeId },
    });
    const result = await prune();
    expect(result.status).toBe(204);
    expect(result.headers.get("x-storage-node-id")).toBe(nodeId);
    expect((await prune()).status).toBe(204);
    expect(await readdir(root)).not.toContain(id);
  });

  // An iterator throws after yielding some bytes, like an interrupted client. The real FileHandle
  // and temporary path must be cleaned up.
  it("removes an incomplete temporary write when the body stops early", async () => {
    const id = randomUUID();
    const store = await ChunkStore.create(root);
    async function* brokenBody() {
      yield Buffer.from("part");
      throw new Error("The client disconnected.");
    }
    // A real FileHandle is closed and removed even when the input stream throws.
    await expect(store.put(id, 0, 8, digest("partrest"), brokenBody(), new AbortController().signal)).rejects.toThrow("disconnected");
    expect(await readdir(join(root, id))).toEqual([]);
  });
});
