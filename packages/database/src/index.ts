// This entry point shows what other workspaces can import. SQL details stay inside this package.
// The Coordinator imports these public operations. SQL aur pool details yahin rehte hain.
export { createMetadataPool } from "./pool.js";
export { StorageMetadata, completeManifest } from "./storage-metadata.js";
// Type exports describe the fields at compile time. The emitted JavaScript needs only the actual
// runtime functions and class.
export type { ChunkRecord, FileRecord, NewUpload } from "./storage-metadata.js";
