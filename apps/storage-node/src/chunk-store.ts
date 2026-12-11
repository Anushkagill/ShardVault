// This is the only service module that owns permanent chunk files. Database mein map hai; yahan
// actual bytes hain.
import { createHash, randomUUID } from "node:crypto";
import { lstat, mkdir, open, readdir, realpath, rename, rmdir, unlink } from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import { isAbsolute, join, relative, sep } from "node:path";
import { HttpError, isUuid, log, MAX_CHUNK_BYTES, MAX_CHUNKS } from "@shardvault/contracts";

// Filesystem errors often expose a short code such as ENOENT. Use the code for decisions without
// sending local paths to the caller.
function code(error: unknown): string | undefined {
  return (error as NodeJS.ErrnoException | undefined)?.code;
}

// Return undefined only for a missing path. Other filesystem errors should still be visible to
// the service.
async function statIfPresent(path: string) {
  try { return await lstat(path); }
  catch (error) { if (code(error) !== "ENOENT") throw error; return undefined; }
}

// A single OS write may consume part of a buffer. Move the offset forward and write the remainder
// until all bytes are on disk.
async function writeAll(file: FileHandle, bytes: Buffer): Promise<void> {
  // The OS may accept only part of a write. Bache hue bytes bhi likhne hain.
  let offset = 0;
  while (offset < bytes.length) {
    const result = await file.write(bytes, offset, bytes.length - offset);
    if (result.bytesWritten === 0) throw new Error("File write made no progress.");
    offset += result.bytesWritten;
  }
}

export class ChunkStore {
  // For one upload ID, save a promise that tells the next operation when the current one is done.
  // Other file IDs can proceed independently.
  private readonly mutations = new Map<string, Promise<void>>();

  private constructor(private readonly root: string) {}

  // Create the configured root and resolve its real path. A symbolic link can point somewhere
  // unexpected, so require a true directory at this boundary.
  static async create(root: string): Promise<ChunkStore> {
    await mkdir(root, { recursive: true, mode: 0o700 });
    const info = await lstat(root);
    if (!info.isDirectory() || info.isSymbolicLink()) throw new Error("Storage root must be a real directory.");
    return new ChunkStore(await realpath(root));
  }

  // Use the path relative to the configured root to reject parent paths, another volume, or the
  // root itself.
  private confined(target: string): string {
    // Validate the final path itself, including a realpath resolved by the OS.
    // Doosri drive ya parent folder storage root ke bahar hain.
    const difference = relative(this.root, target);
    if (!difference || isAbsolute(difference) || difference === ".." || difference.startsWith(".." + sep)) {
      throw new HttpError(400, "INVALID_PATH", "Invalid storage target.");
    }
    return target;
  }

  // The upload directory name is a validated ID. It can be created during a write, while reads and
  // prune can treat its absence normally.
  private async directory(fileId: string, create: boolean): Promise<string | undefined> {
    if (!isUuid(fileId)) throw new HttpError(400, "INVALID_PATH", "Invalid storage target.");
    const path = this.confined(join(this.root, fileId));
    if (create) {
      try { await mkdir(path, { mode: 0o700 }); }
      catch (error) { if (code(error) !== "EEXIST") throw error; }
    }
    const info = await statIfPresent(path);
    if (!info) return undefined;
    if (!info.isDirectory() || info.isSymbolicLink()) throw new HttpError(500, "UNSAFE_STORAGE_PATH", "Unsafe storage directory.");
    this.confined(await realpath(path));
    return path;
  }

  // A bounded index produces a simple filename such as 0.chunk. The client's original filename
  // stays out of disk paths.
  private chunkPath(directory: string, index: number): string {
    if (!Number.isInteger(index) || index < 0 || index >= MAX_CHUNKS) {
      throw new HttpError(400, "INVALID_PATH", "Invalid chunk position.");
    }
    return this.confined(join(directory, index + ".chunk"));
  }

  // Wait for earlier work for this file, honor cancellation, then release the next worker in
  // finally even when the operation fails.
  private async serialized<T>(fileId: string, signal: AbortSignal, action: () => Promise<T>): Promise<T> {
    // Same upload ke mutations one by one. A retry cannot overwrite an existing chunk.
    const before = this.mutations.get(fileId);
    let unlock = () => {};
    const current = new Promise<void>((resolve) => { unlock = resolve; });
    this.mutations.set(fileId, current);
    try {
      await before;
      signal.throwIfAborted();
      return await action();
    } finally {
      unlock();
      if (this.mutations.get(fileId) === current) this.mutations.delete(fileId);
    }
  }

  // An existing final file is reusable only when its actual bytes match the expected size and
  // fingerprint. A conflicting retry never overwrites it.
  private async verifyExisting(path: string, size: number, digest: string, signal: AbortSignal): Promise<void> {
    const info = await lstat(path);
    if (!info.isFile() || info.isSymbolicLink() || info.size !== size) {
      throw new HttpError(409, "CHUNK_CONFLICT", "Existing chunk differs from the verified upload.");
    }
    const file = await open(path, "r");
    try {
      const data = Buffer.alloc(size);
      // The read is bounded by the expected chunk size. Hash the actual bytes.
      let offset = 0;
      while (offset < size) {
        signal.throwIfAborted();
        const part = await file.read(data, offset, size - offset, offset);
        if (!part.bytesRead) break;
        offset += part.bytesRead;
      }
      if (offset !== size || createHash("sha256").update(data).digest("hex") !== digest) {
        throw new HttpError(409, "CHUNK_CONFLICT", "Existing chunk differs from the verified upload.");
      }
    } finally { await file.close(); }
  }

  // Stream into an exclusive .part file first. Hash the bytes as they arrive, require the expected
  // length and digest, and flush and close before publication.
  async put(fileId: string, index: number, size: number, digest: string, body: AsyncIterable<Buffer>, signal: AbortSignal): Promise<boolean> {
    return this.serialized(fileId, signal, async () => {
      const dir = await this.directory(fileId, true);
      if (!dir) throw new Error("Upload directory missing after creation.");
      const finalPath = this.chunkPath(dir, index);
      const temporary = this.confined(join(dir, ".part-" + index + "-" + randomUUID()));
      // Track whether this attempt created a temporary path that it still owns. The finally block
      // removes that path after a failed or duplicated write.
      let pending = false;
      try {
        const file = await open(temporary, "wx", 0o600);
        pending = true;
        try {
          let received = 0;
          const hash = createHash("sha256");
          for await (const part of body) {
            signal.throwIfAborted();
            received += part.length;
            if (received > size) throw new HttpError(413, "BODY_TOO_LARGE", "Chunk exceeded its declared length.");
            hash.update(part);
            await writeAll(file, part);
          }
          if (received !== size || hash.digest("hex") !== digest) {
            throw new HttpError(422, "CHUNK_MISMATCH", "Chunk length or checksum did not match.");
          }
          await file.sync();
        } finally { await file.close(); }

        signal.throwIfAborted();
        if (await statIfPresent(finalPath)) {
          await this.verifyExisting(finalPath, size, digest, signal);
          return false;
        }
        // Same directory rename publishes the completed file. Half-written bytes stay private.
        await rename(temporary, finalPath);
        pending = false;
        return true;
      } finally {
        if (pending) {
          try { await unlink(temporary); }
          catch (error) {
            if (code(error) !== "ENOENT") log("storage-node", "temporary_cleanup_failed", { fileId, index }, "warn");
          }
        }
      }
    });
  }

  // Return an open file handle and known size for streaming. Reject links, empty files and chunks
  // that exceed the service's limit.
  async read(fileId: string, index: number): Promise<{ file: FileHandle; size: number }> {
    const dir = await this.directory(fileId, false);
    if (!dir) throw new HttpError(404, "CHUNK_NOT_FOUND", "Chunk was not found.");
    const path = this.chunkPath(dir, index);
    const info = await statIfPresent(path);
    if (!info) throw new HttpError(404, "CHUNK_NOT_FOUND", "Chunk was not found.");
    if (!info.isFile() || info.isSymbolicLink() || info.size < 1 || info.size > MAX_CHUNK_BYTES) {
      throw new HttpError(500, "INVALID_STORED_CHUNK", "The stored chunk could not be served.");
    }
    return { file: await open(path, "r"), size: info.size };
  }

  // Only inspect the specified upload directory. Validate the known final and temporary filenames
  // before unlinking, and leave unknown entries for the operator.
  async prune(fileId: string, signal: AbortSignal): Promise<void> {
    await this.serialized(fileId, signal, async () => {
      const dir = await this.directory(fileId, false);
      if (!dir) return;
      const paths: string[] = [];
      // Validate every entry before deleting anything. Unknown files are left for the operator.
      for (const name of await readdir(dir)) {
        if (!/^(?:[0-9]{1,4}\.chunk|\.part-[0-9]{1,4}-[0-9a-f-]{36})$/.test(name)) {
          throw new HttpError(500, "UNSAFE_STORAGE_PATH", "Unexpected file in upload directory.");
        }
        const path = this.confined(join(dir, name));
        const info = await lstat(path);
        if (!info.isFile() || info.isSymbolicLink()) {
          throw new HttpError(500, "UNSAFE_STORAGE_PATH", "Unexpected link in upload directory.");
        }
        paths.push(path);
      }
      for (const path of paths) {
        signal.throwIfAborted();
        await unlink(path);
      }
      await rmdir(dir);
    });
  }
}
