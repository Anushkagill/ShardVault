// The Coordinator needs a short-lived place to build each verified download. Yeh folders
// permanent chunk storage se alag hain.
import { lstat, mkdir, mkdtemp, readdir, realpath, rmdir, unlink } from "node:fs/promises";
import { join } from "node:path";
import { log } from "@shardvault/contracts";

const prefix = "shardvault-download-";
const staleMs = 60 * 60 * 1000;
const directoryName = /^shardvault-download-[A-Za-z0-9]{6}$/;

// Require a real directory containing only the expected generated filename. Reject links or
// unknown contents rather than deleting recursively.
async function removeOwned(directory: string): Promise<void> {
  const info = await lstat(directory);
  if (!info.isDirectory() || info.isSymbolicLink()) throw new Error("Unexpected temporary directory.");
  const entries = await readdir(directory);
  if (entries.some((name) => name !== "download.bin")) throw new Error("Unexpected temporary entry.");
  if (entries.length) {
    const body = join(directory, "download.bin");
    const bodyInfo = await lstat(body);
    if (!bodyInfo.isFile() || bodyInfo.isSymbolicLink()) throw new Error("Unexpected download path.");
    await unlink(body);
  }
  await rmdir(directory);
}

export class DownloadTemps {
  private constructor(private readonly root: string) {}

  // Create and resolve the dedicated root before use. Each Coordinator should have its own root.
  static async create(root: string): Promise<DownloadTemps> {
    await mkdir(root, { recursive: true, mode: 0o700 });
    const info = await lstat(root);
    if (!info.isDirectory() || info.isSymbolicLink()) throw new Error("Temporary root must be a real directory.");
    return new DownloadTemps(await realpath(root));
  }

  // Check only recognized directories at startup. Old copies can be left by a crash; recent ones
  // and unsafe links are left alone.
  async sweep(now = Date.now()): Promise<void> {
    // The root belongs to one Coordinator. Purane interrupted downloads yahin milte hain.
    for (const name of await readdir(this.root)) {
      if (!directoryName.test(name)) continue;
      const directory = join(this.root, name);
      try {
        const info = await lstat(directory);
        if (!info.isDirectory() || info.isSymbolicLink()) continue;
        if (now - info.mtimeMs < staleMs) {
          log("coordinator", "recent_temporary_download_left", {});
          continue;
        }
        await removeOwned(directory);
      } catch { log("coordinator", "stale_download_cleanup_failed", {}, "warn"); }
    }
  }

  // Allocate a unique directory, pass its download.bin path to the caller, then attempt cleanup in
  // finally after the caller closes its handles.
  async withFile<T>(requestId: string, work: (path: string) => Promise<T>): Promise<T> {
    const directory = await mkdtemp(join(this.root, prefix));
    try { return await work(join(directory, "download.bin")); }
    finally {
      // The work closes its handles first. Windows par open file delete nahi ho sakti.
      try { await removeOwned(directory); }
      catch { log("coordinator", "download_cleanup_failed", { requestId }, "warn"); }
    }
  }
}
