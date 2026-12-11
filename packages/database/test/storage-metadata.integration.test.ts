// These tests exercise real SQL constraints and transactions after test-target verification.
import { createHash, randomUUID } from "node:crypto";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createMetadataPool, StorageMetadata } from "../src/index.js";
import { prepareTestDatabase } from "./test-database.js";

let pool: ReturnType<typeof createMetadataPool>;
let metadata: StorageMetadata;
const fixtures: string[] = [];
const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

beforeAll(async () => {
  // The read-only target check runs before any SQL migration or fixture writes.
  pool = createMetadataPool(await prepareTestDatabase());
  metadata = new StorageMetadata(pool);
}, 30_000);

// Track this run's UUIDs so teardown removes exactly those rows. Delete chunk rows before file
// rows because chunks reference files.
afterAll(async () => {
  if (!pool) return;
  try {
    await pool.query("DELETE FROM chunks WHERE file_id = ANY($1::uuid[])", [fixtures]);
    await pool.query("DELETE FROM files WHERE id = ANY($1::uuid[])", [fixtures]);
  } finally { await pool.end(); }
});

// Give each attempt a new ID and retry key, while keeping simple, deterministic metadata for
// assertions.
function fixture(sizeBytes = 3) {
  const id = randomUUID();
  fixtures.push(id);
  return { id, key: randomUUID(), name: "bytes.txt", contentType: "text/plain", sizeBytes, chunkSizeBytes: 65536, nodeId: "test-node" };
}

// Prove that PostgreSQL reserves one file per key and rejects incomplete manifests and duplicate
// chunk positions.
it("claims a key once and commits only a complete ordered manifest", async () => {
  const input = fixture(65537);
  expect((await metadata.claimUpload(input)).created).toBe(true);
  const other = { ...fixture(65537), key: input.key };
  expect(await metadata.claimUpload(other)).toMatchObject({ created: false, file: { id: input.id } });
  const last = { fileId: input.id, index: 1, sizeBytes: 1, sha256: sha256("a") };
  await metadata.recordIntent(last);
  await metadata.markStored(input.id, last.index);
  await expect(metadata.commitUpload(input.id, sha256("a"))).rejects.toThrow("not ready");
  const first = { fileId: input.id, index: 0, sizeBytes: 65536, sha256: sha256("a".repeat(65536)) };
  await metadata.recordIntent(first);
  await expect(metadata.recordIntent(first)).rejects.toMatchObject({ code: "23505" });
  await metadata.markStored(input.id, first.index);
  expect(await metadata.commitUpload(input.id, sha256("a".repeat(65537)))).toMatchObject({ status: "COMMITTED" });
  expect(await metadata.loadDownload(input.id)).toMatchObject({ file: { contentType: "text/plain" }, chunks: [first, last] });
  expect(await metadata.preparePrune(input.id, input.nodeId, true)).toBe("committed");
});

// Try a new NOWAIT row lock after the first cleanup transaction. This checks it did not keep the
// row locked into the deletion stage.
it("commits failed state before deletion and updates the flag separately", async () => {
  const input = fixture();
  await metadata.claimUpload(input);
  await metadata.recordIntent({ fileId: input.id, index: 0, sizeBytes: 3, sha256: sha256("abc") });
  expect(await metadata.preparePrune(input.id, input.nodeId, false)).toBe("active");
  expect(await metadata.preparePrune(input.id, "wrong-node", true)).toBe("wrong-node");
  expect(await metadata.preparePrune(input.id, input.nodeId, true)).toBe("pending");
  // Another session can lock the row now. Pehli transaction yahan tak complete hai.
  const result = await pool.query("SELECT status, cleanup_pending FROM files WHERE id = $1 FOR UPDATE NOWAIT", [input.id]);
  expect(result.rows[0]).toEqual({ status: "FAILED", cleanup_pending: true });
  expect(await metadata.loadDownload(input.id)).toBeUndefined();
  await metadata.finishPrune(input.id, input.nodeId);
  expect(await metadata.preparePrune(input.id, input.nodeId, false)).toBe("clean");
});

// Give the same test database a different expected marker. The read-only identity check must
// refuse it before migration work.
it("rejects a wrong marker before running migrations", async () => {
  await expect(prepareTestDatabase({ ...process.env, TEST_DATABASE_ID: randomUUID() })).rejects.toThrow("identity check failed");
});
