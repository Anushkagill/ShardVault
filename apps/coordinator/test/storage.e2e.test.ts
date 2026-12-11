// End-to-end means the real apps and the real database work together. Isolated test database aur
// temporary folders keep all fixtures separate.
import { execFile, spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readFile, readdir, rm, unlink, writeFile } from "node:fs/promises";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createMetadataPool } from "@shardvault/database";
import { prepareTestDatabase } from "../../../packages/database/test/test-database.js";

let root: string;
let nodeRoot: string;
let tempRoot: string;
let isolated: NodeJS.ProcessEnv;
let coordinator: { child: ChildProcess; port: number };
let storage: { child: ChildProcess; port: number };
let pool: ReturnType<typeof createMetadataPool>;
const children = new Set<ChildProcess>();
const keys: string[] = [];
const size = 4 * 1024 * 1024;
const sha256 = (value: Buffer) => createHash("sha256").update(value).digest("hex");
const execute = promisify(execFile);

// Start compiled JavaScript as a child process and watch for its listening log. The event
// supplies the OS-assigned port.
async function boot(service: "storage-node" | "coordinator", overrides: NodeJS.ProcessEnv = {}) {
  // Real Node processes listen on loopback. Port 0 lets the OS pick a free port.
  const child = spawn(process.execPath, [resolve("apps", service, "dist", "index.js")], {
    env: { ...isolated, ...overrides }, stdio: ["ignore", "pipe", "pipe"], windowsHide: true,
  });
  children.add(child);
  child.stderr.resume();
  const lines = createInterface({ input: child.stdout });
  const port = await new Promise<number>((resolvePort, reject) => {
    const timer = setTimeout(() => reject(new Error(service + " did not become ready.")), 15_000);
    child.once("error", (error) => { clearTimeout(timer); reject(error); });
    child.once("exit", (code) => { clearTimeout(timer); reject(new Error(service + " exited (" + code + ").")); });
    lines.on("line", (line) => {
      let event: { event?: string; port?: number };
      try { event = JSON.parse(line) as typeof event; } catch { return; }
      if (event?.event === "listening" && typeof event.port === "number") {
        clearTimeout(timer);
        resolvePort(event.port);
      }
    });
  });
  return { child, port };
}

// Wait until a test child really exits. This is important before replacing that node or checking
// cleanup with the Coordinator offline.
async function stop(child: ChildProcess): Promise<void> {
  if (child.exitCode === null && child.signalCode === null) {
    await new Promise<void>((resolveExit) => {
      child.once("exit", () => resolveExit());
      child.kill();
    });
  }
  children.delete(child);
}

// Verify and migrate the separate PostgreSQL target before passing its URL into a child process.
// Both services use private test paths.
beforeAll(async () => {
  const verified = await prepareTestDatabase();
  pool = createMetadataPool(verified);
  root = await mkdtemp(join(tmpdir(), "shardvault-e2e-"));
  nodeRoot = join(root, "node");
  tempRoot = join(root, "spool");
  // Only the preflight-checked connection goes into the Coordinator child.
  isolated = {
    ...process.env, DATABASE_URL: verified, TEST_DATABASE_URL: undefined, TEST_DATABASE_ID: undefined,
    PRODUCTION_DATABASE_URL: undefined, STORAGE_ROOT: nodeRoot, COORDINATOR_TEMP_ROOT: tempRoot,
    COORDINATOR_PORT: "0", STORAGE_NODE_PORT: "0", STORAGE_NODE_ID: "test-node",
    STORAGE_NODE_TOKEN: randomUUID().replaceAll("-", "") + randomUUID().replaceAll("-", ""),
    CHUNK_SIZE_BYTES: String(size),
  };
  storage = await boot("storage-node");
  isolated.STORAGE_NODE_URL = "http://127.0.0.1:" + storage.port;
  coordinator = await boot("coordinator");
}, 35_000);

// Stop our test processes and delete only our own rows, children before parents. Clear the
// temporary storage root at the end.
afterAll(async () => {
  try {
    await Promise.all([...children].map(stop));
    if (pool) {
      await pool.query("DELETE FROM chunks USING files WHERE chunks.file_id = files.id AND files.idempotency_key = ANY($1::uuid[])", [keys]);
      await pool.query("DELETE FROM files WHERE idempotency_key = ANY($1::uuid[])", [keys]);
    }
  } finally {
    if (pool) await pool.end();
    if (root) await rm(root, { recursive: true, force: true });
  }
}, 20_000);

// Build the same raw binary upload a user would send. Save the retry key so teardown can find
// rows even if the client never got a file ID.
function send(data: Buffer, key = randomUUID(), media = "text/plain") {
  keys.push(key);
  return fetch("http://127.0.0.1:" + coordinator.port + "/v1/files", {
    method: "POST",
    headers: {
      "Content-Type": "application/octet-stream", "X-File-Content-Type": media,
      "X-File-Name": encodeURIComponent("sample file.txt"), "Idempotency-Key": key,
    },
    body: new Uint8Array(data),
  });
}
// Use the client-facing download route to test real reconstruction, not a direct read of the
// node's disk.
function get(id: string) {
  return fetch("http://127.0.0.1:" + coordinator.port + "/v1/files/" + id);
}

// Upload a full 4 MiB chunk plus a tail and inspect both files and PostgreSQL rows. Then change
// or remove the tail to prove reconstruction refuses it.
it("commits exact bytes, stores ordered files and metadata, and detects a bad final chunk before headers", async () => {
  const bytes = Buffer.alloc(size + 123, 17);
  bytes[bytes.length - 1] = 232;
  const key = randomUUID();
  const posted = await send(bytes, key, "TEXT/PLAIN");
  expect(posted.status).toBe(201);
  const receipt = await posted.json() as { fileId: string; sizeBytes: number; chunkCount: number };
  expect(receipt).toMatchObject({ sizeBytes: bytes.length, chunkCount: 2 });
  const dump = await pool.query("SELECT status, content_type, sha256 FROM files WHERE id = $1", [receipt.fileId]);
  expect(dump.rows).toEqual([{ status: "COMMITTED", content_type: "text/plain", sha256: sha256(bytes) }]);
  const manifest = await pool.query("SELECT chunk_index, size_bytes, sha256, status FROM chunks WHERE file_id = $1 ORDER BY chunk_index", [receipt.fileId]);
  expect(manifest.rows).toEqual([
    { chunk_index: 0, size_bytes: size, sha256: sha256(bytes.subarray(0, size)), status: "STORED" },
    { chunk_index: 1, size_bytes: 123, sha256: sha256(bytes.subarray(size)), status: "STORED" },
  ]);
  const directory = join(nodeRoot, receipt.fileId);
  expect((await readdir(directory)).sort()).toEqual(["0.chunk", "1.chunk"]);
  expect(await readFile(join(directory, "0.chunk"))).toEqual(bytes.subarray(0, size));
  expect(await readFile(join(directory, "1.chunk"))).toEqual(bytes.subarray(size));
  const replay = await send(bytes, key, "text/plain");
  expect(replay.status).toBe(200);
  expect(await replay.json()).toEqual(receipt);
  expect((await send(bytes, key, "image/png")).status).toBe(409);

  const downloaded = await get(receipt.fileId);
  expect(downloaded.status).toBe(200);
  expect(downloaded.headers.get("content-type")).toBe("text/plain");
  expect(downloaded.headers.get("content-disposition")).toContain("sample file.txt");
  expect(downloaded.headers.get("content-length")).toBe(String(bytes.length));
  expect(downloaded.headers.get("x-content-type-options")).toBe("nosniff");
  expect(Buffer.from(await downloaded.arrayBuffer()).equals(bytes)).toBe(true);
  await vi.waitFor(async () => { expect(await readdir(tempRoot)).toEqual([]); });

  await writeFile(join(directory, "1.chunk"), Buffer.alloc(123));
  const corrupt = await get(receipt.fileId);
  expect(corrupt.status).toBe(502);
  expect(await corrupt.json()).toMatchObject({ error: { code: "STORED_CHUNK_INVALID" } });
  await unlink(join(directory, "1.chunk"));
  const missing = await get(receipt.fileId);
  expect(missing.status).toBe(502);
  await vi.waitFor(async () => { expect(await readdir(tempRoot)).toEqual([]); });
}, 30_000);

// Zero bytes should still have a valid file digest and zero chunks. The active declared HTML type
// must be served as an attachment with generic binary media type.
it("commits an empty file and serves an active declared type as generic binary", async () => {
  const posted = await send(Buffer.alloc(0), randomUUID(), "text/html");
  expect(posted.status).toBe(201);
  const receipt = await posted.json() as { fileId: string; chunkCount: number };
  expect(receipt.chunkCount).toBe(0);
  const downloaded = await get(receipt.fileId);
  expect(downloaded.status).toBe(200);
  expect(downloaded.headers.get("content-type")).toBe("application/octet-stream");
  expect((await downloaded.arrayBuffer()).byteLength).toBe(0);
  const row = await pool.query("SELECT content_type, sha256 FROM files WHERE id = $1", [receipt.fileId]);
  expect(row.rows).toEqual([{ content_type: "text/html", sha256: sha256(Buffer.alloc(0)) }]);
});

// Send an oversized declared length and observe the header-level rejection. We do not allocate or
// transmit that much test data.
it("rejects the 64 MiB limit at the headers without allocating an upload", async () => {
  const status = await new Promise<number | undefined>((resolveStatus, reject) => {
    const outgoing = request({ host: "127.0.0.1", port: coordinator.port, path: "/v1/files", method: "POST",
      headers: { "Content-Type": "application/octet-stream", "Content-Length": 64 * 1024 * 1024 + 1 },
    }, (res) => { res.resume(); res.once("end", () => resolveStatus(res.statusCode)); });
    outgoing.once("error", reject);
    outgoing.end();
  });
  expect(status).toBe(413);
});

// A fixture-only database trigger fails one chunk update after a real disk write. Verify the
// failed record, real orphan, cleanup CLI with the Coordinator stopped, and node outage.
it("handles a real post-write metadata failure and prunes it with the Coordinator stopped", async () => {
  const key = randomUUID();
  const name = "sv_fault_" + key.replaceAll("-", "");
  // Inject one SQL error for this test key only. The real node write still succeeds first.
  await pool.query(`CREATE FUNCTION ${name}() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF NEW.status = 'STORED' AND EXISTS (SELECT 1 FROM files WHERE id = NEW.file_id AND idempotency_key = '${key}') THEN
        RAISE EXCEPTION 'test fixture: metadata write failed';
      END IF;
      RETURN NEW;
    END
  $$`);
  try {
    await pool.query(`CREATE TRIGGER ${name} BEFORE UPDATE ON chunks FOR EACH ROW EXECUTE FUNCTION ${name}()`);
    const failed = await send(Buffer.from("an orphan we can identify"), key);
    expect(failed.status).toBe(503);
    const file = (await pool.query<{ id: string; status: string; cleanup_pending: boolean }>(
      "SELECT id, status, cleanup_pending FROM files WHERE idempotency_key = $1", [key],
    )).rows[0];
    if (!file) throw new Error("The failed upload record is missing.");
    expect(file).toMatchObject({ status: "FAILED", cleanup_pending: true });
    expect(await readFile(join(nodeRoot, file.id, "0.chunk"), "utf8")).toBe("an orphan we can identify");
    expect((await get(file.id)).status).toBe(404);
    expect((await send(Buffer.from("an orphan we can identify"), key)).status).toBe(409);

    // Quiesce both old processes, then start only the Storage Node for the CLI.
    await stop(coordinator.child);
    await stop(storage.child);
    storage = await boot("storage-node");
    isolated.STORAGE_NODE_URL = "http://127.0.0.1:" + storage.port;
    const prune = () => execute(process.execPath, [resolve("apps/coordinator/dist/prune-upload.js"), file.id], {
      env: isolated, timeout: 15_000, windowsHide: true,
    });
    expect((await prune()).stdout).toContain("Storage cleanup confirmed");
    expect((await prune()).stdout).toContain("Storage cleanup confirmed");
    expect(await readdir(nodeRoot)).not.toContain(file.id);
    const cleaned = await pool.query("SELECT cleanup_pending FROM files WHERE id = $1", [file.id]);
    expect(cleaned.rows).toEqual([{ cleanup_pending: false }]);

    coordinator = await boot("coordinator");
    await stop(storage.child);
    const unavailable = await send(Buffer.from("node unavailable"));
    expect(unavailable.status).toBe(503);
    expect(await unavailable.json()).toMatchObject({ error: { code: "STORAGE_NODE_UNAVAILABLE" } });
  } finally {
    await pool.query(`DROP TRIGGER IF EXISTS ${name} ON chunks`);
    await pool.query(`DROP FUNCTION ${name}()`);
  }
}, 45_000);
