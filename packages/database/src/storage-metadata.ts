// This file manages records in PostgreSQL. Database mein file ka map hai; the actual bytes stay
// on the Storage Node.
import type { Pool, PoolClient } from "pg";

// Initial upload details include a permanent file ID and the client's retry key. They identify
// different things.
export interface NewUpload {
  id: string;
  key: string;
  name: string;
  contentType: string;
  sizeBytes: number;
  chunkSizeBytes: number;
  nodeId: string;
}

// The persisted row adds state and recovery information. The whole-file digest becomes available
// when the upload commits.
export interface FileRecord extends NewUpload {
  status: "UPLOADING" | "COMMITTED" | "FAILED";
  sha256: string | null;
  failureCode: string | null;
  cleanupPending: boolean;
}

// One piece has a parent file ID, position, size, digest, and state. The position later tells us
// where to join its bytes.
export interface ChunkRecord {
  fileId: string;
  index: number;
  sizeBytes: number;
  sha256: string;
  status: "PENDING" | "STORED" | "FAILED";
}

// SQL aliases give callers the same names as their TypeScript fields.
const fileColumns = `id, idempotency_key AS key, original_name AS name, content_type AS "contentType",
  size_bytes AS "sizeBytes", chunk_size_bytes AS "chunkSizeBytes", storage_node_id AS "nodeId",
  status, sha256, failure_code AS "failureCode", cleanup_pending AS "cleanupPending"`;
const chunkColumns = `file_id AS "fileId", chunk_index AS index, size_bytes AS "sizeBytes", sha256, status`;

// A manifest is the list of pieces needed to rebuild the file. Verify the full count, positions,
// sizes, and STORED states together.
export function completeManifest(file: FileRecord, chunks: readonly ChunkRecord[]): boolean {
  // Example: 9 MiB at 4 MiB per chunk needs sizes 4, 4, and 1 MiB, in that order.
  // Empty file ka chunk count zero hoga. No empty chunk is stored.
  if (chunks.length !== Math.ceil(file.sizeBytes / file.chunkSizeBytes)) return false;
  return chunks.every((chunk, index) =>
    chunk.fileId === file.id && chunk.index === index && chunk.status === "STORED" &&
    chunk.sizeBytes === Math.min(file.chunkSizeBytes, file.sizeBytes - index * file.chunkSizeBytes),
  );
}

// Keeps SQL out of the HTTP routes and exposes a small set of upload, download, and maintenance
// operations.
export class StorageMetadata {
  constructor(private readonly pool: Pool) {}

  // T is the result type of the callback. Borrow one connection so all statements share the same
  // transaction and are committed or rolled back together.
  private async transaction<T>(work: (client: PoolClient) => Promise<T>): Promise<T> {
    // A transaction belongs to one client. DB changes finish here, before any HTTP call.
    const client = await this.pool.connect();
    let unsafe = false;
    try {
      await client.query("BEGIN");
      const result = await work(client);
      await client.query("COMMIT");
      return result;
    } catch (error) {
      // Discard this session. A broken connection may leave COMMIT uncertain.
      unsafe = true;
      try { await client.query("ROLLBACK"); } catch { /* The connection may already be gone. */ }
      throw error;
    } finally {
      client.release(unsafe);
    }
  }

  // PostgreSQL's unique key decides which request owns an upload. When a key already exists, return
  // its record and let upload.ts handle a replay.
  async claimUpload(input: NewUpload): Promise<{ file: FileRecord; created: boolean }> {
    // A unique key lets one request win even when two reach PostgreSQL together.
    const inserted = await this.pool.query<FileRecord>(
      `INSERT INTO files (id, idempotency_key, original_name, content_type, size_bytes, chunk_size_bytes, storage_node_id, status)
       VALUES ($1, $2, $3, $4, $5, $6, $7, 'UPLOADING')
       ON CONFLICT (idempotency_key) DO NOTHING RETURNING ${fileColumns}`,
      [input.id, input.key, input.name, input.contentType, input.sizeBytes, input.chunkSizeBytes, input.nodeId],
    );
    const created = inserted.rows[0];
    if (created) return { file: created, created: true };
    const existing = await this.pool.query<FileRecord>(
      `SELECT ${fileColumns} FROM files WHERE idempotency_key = $1`, [input.key],
    );
    const file = existing.rows[0];
    if (!file) throw new Error("Existing upload key has no file record.");
    return { file, created: false };
  }

  // Intent disk write se pehle save karo. An interrupted upload can still leave a reliable record
  // of which bytes may need cleanup.
  async recordIntent(chunk: Omit<ChunkRecord, "status">): Promise<void> {
    // Intent pehle save hota hai. A later crash leaves a record of the possible disk write.
    const result = await this.pool.query(
      `INSERT INTO chunks (file_id, chunk_index, size_bytes, sha256, status)
       SELECT id, $2, $3, $4, 'PENDING' FROM files WHERE id = $1 AND status = 'UPLOADING'`,
      [chunk.fileId, chunk.index, chunk.sizeBytes, chunk.sha256],
    );
    if (result.rowCount !== 1) throw new Error("Upload cannot accept a chunk intent.");
  }

  // Only a pending chunk in an active upload can advance. The caller has already checked the
  // Storage Node's receipt.
  async markStored(fileId: string, index: number): Promise<void> {
    const result = await this.pool.query(
      `UPDATE chunks SET status = 'STORED', updated_at = now() WHERE file_id = $1 AND chunk_index = $2
       AND status = 'PENDING' AND EXISTS (SELECT 1 FROM files WHERE id = $1 AND status = 'UPLOADING')`,
      [fileId, index],
    );
    if (result.rowCount !== 1) throw new Error("Chunk is not pending for this upload.");
  }

  // Explicit ordering recreates byte order even if rows were inserted in another order. A supplied
  // client keeps this read in the caller's transaction.
  private async orderedChunks(fileId: string, client?: PoolClient): Promise<ChunkRecord[]> {
    return (await (client ?? this.pool).query<ChunkRecord>(
      `SELECT ${chunkColumns} FROM chunks WHERE file_id = $1 ORDER BY chunk_index`, [fileId],
    )).rows;
  }

  // The lock protects one file's short terminal decision. A missing row is returned as undefined.
  private async lockFile(client: PoolClient, id: string): Promise<FileRecord | undefined> {
    // The lock stops a competing commit/failure decision until this short transaction ends.
    return (await client.query<FileRecord>(`SELECT ${fileColumns} FROM files WHERE id = $1 FOR UPDATE`, [id])).rows[0];
  }

  // Confirm the complete manifest while holding the file lock. Then save the whole-file digest and
  // commit time with the terminal state.
  async commitUpload(id: string, sha256: string): Promise<FileRecord> {
    return this.transaction(async (client) => {
      const file = await this.lockFile(client, id);
      if (!file || file.status !== "UPLOADING" || !completeManifest(file, await this.orderedChunks(id, client))) {
        throw new Error("The upload is not ready to commit.");
      }
      const result = await client.query<FileRecord>(
        `UPDATE files SET status = 'COMMITTED', sha256 = $2, committed_at = now(), updated_at = now()
         WHERE id = $1 RETURNING ${fileColumns}`, [id, sha256],
      );
      const committed = result.rows[0];
      if (!committed) throw new Error("Committed file record missing.");
      return committed;
    });
  }

  // Mark the file and its chunks together. Set a flag when chunk data may still exist on disk and
  // the operator needs to prune it.
  private async setFailed(client: PoolClient, id: string, code: string, forceCleanup: boolean): Promise<FileRecord> {
    await client.query("UPDATE chunks SET status = 'FAILED', updated_at = now() WHERE file_id = $1", [id]);
    const result = await client.query<FileRecord>(
      `UPDATE files SET status = 'FAILED', failure_code = $2, updated_at = now(),
       cleanup_pending = $3 OR EXISTS (SELECT 1 FROM chunks WHERE file_id = $1)
       WHERE id = $1 RETURNING ${fileColumns}`, [id, code, forceCleanup],
    );
    const failed = result.rows[0];
    if (!failed) throw new Error("Failed file record missing.");
    return failed;
  }

  // A lost commit acknowledgement can hide a successful commit. Read the durable file state under a
  // lock before making a failure decision.
  async failUpload(id: string, code: string): Promise<FileRecord | undefined> {
    // A late or lost COMMIT response must never turn a durable file into a failed one.
    return this.transaction(async (client) => {
      const file = await this.lockFile(client, id);
      if (file?.status === "UPLOADING") return this.setFailed(client, id, code, false);
      return file;
    });
  }

  // The query gives callers only committed files. An unfinished attempt cannot become a download
  // just because some chunks reached disk.
  async loadDownload(id: string): Promise<{ file: FileRecord; chunks: ChunkRecord[] } | undefined> {
    const file = (await this.pool.query<FileRecord>(
      `SELECT ${fileColumns} FROM files WHERE id = $1 AND status = 'COMMITTED'`, [id],
    )).rows[0];
    // Committed records stay immutable, so reading the chunks separately is safe.
    return file ? { file, chunks: await this.orderedChunks(id) } : undefined;
  }

  // This is transaction one. Decide if deletion is safe, optionally mark the abandoned upload
  // failed, then finish the transaction before the CLI makes HTTP calls.
  async preparePrune(id: string, nodeId: string, abandoned: boolean): Promise<
    "missing" | "committed" | "wrong-node" | "active" | "clean" | "pending"
  > {
    // Transaction one makes the failed state durable. CLI waits for COMMIT before DELETE.
    return this.transaction(async (client) => {
      const file = await this.lockFile(client, id);
      if (!file) return "missing";
      if (file.status === "COMMITTED") return "committed";
      if (file.nodeId !== nodeId) return "wrong-node";
      if (file.status === "UPLOADING") {
        if (!abandoned) return "active";
        await this.setFailed(client, id, "UPLOAD_ABANDONED", true);
        return "pending";
      }
      return file.cleanupPending ? "pending" : "clean";
    });
  }

  // This is transaction two. After the node confirms absence, update the flag only for the expected
  // failed file and node.
  async finishPrune(id: string, nodeId: string): Promise<void> {
    // Transaction two records confirmed deletion. Beech mein DB lock khula nahi rehta.
    await this.transaction(async (client) => {
      const updated = await client.query(
        `UPDATE files SET cleanup_pending = false, updated_at = now()
         WHERE id = $1 AND storage_node_id = $2 AND status = 'FAILED'`,
        [id, nodeId],
      );
      if (updated.rowCount !== 1) throw new Error("Cleanup result does not match a failed upload.");
    });
  }
}
