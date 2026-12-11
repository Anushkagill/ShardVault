-- Up Migration

-- PostgreSQL keeps the map and upload state. File ke bytes node ki disk par hain.
-- One row records one upload attempt. The retry key is unique, so a replay cannot reserve two
-- file IDs.
CREATE TABLE files (
  id uuid PRIMARY KEY,
  idempotency_key uuid NOT NULL UNIQUE,
  -- Filename and declared media type help describe a download. They are not used to form the disk
  -- path.
  original_name text NOT NULL CHECK (octet_length(original_name) BETWEEN 1 AND 255),
  content_type varchar(127) NOT NULL DEFAULT 'application/octet-stream'
    CHECK (content_type ~ '^[a-z0-9][a-z0-9!#$&^_.+-]*/[a-z0-9][a-z0-9!#$&^_.+-]*$'),
  -- The database also checks the file and chunk size limits. The chosen chunk size is stored so old
  -- uploads retain their boundaries.
  size_bytes integer NOT NULL CHECK (size_bytes BETWEEN 0 AND 67108864),
  chunk_size_bytes integer NOT NULL CHECK (chunk_size_bytes BETWEEN 65536 AND 4194304),
  storage_node_id text NOT NULL CHECK (storage_node_id ~ '^[a-z0-9][a-z0-9-]{0,62}$'),
  status text NOT NULL CHECK (status IN ('UPLOADING', 'COMMITTED', 'FAILED')),
  sha256 text CHECK (sha256 ~ '^[0-9a-f]{64}$'),
  -- Failed attempts can need later disk cleanup. Keep a reason and a flag so the operator can
  -- inspect the reason and safely retry cleanup.
  failure_code text,
  cleanup_pending boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  -- Only a successfully committed file has this timestamp and a complete digest.
  committed_at timestamptz,
  -- A receipt is meaningful only after both the checksum and commit time exist.
  CHECK ((status = 'COMMITTED') = (sha256 IS NOT NULL)),
  CHECK ((status = 'COMMITTED') = (committed_at IS NOT NULL)),
  CHECK ((status = 'FAILED') = (failure_code IS NOT NULL)),
  CHECK (NOT cleanup_pending OR status = 'FAILED')
);

-- One file can own many chunks. The index tells us the original byte order.
-- A chunk belongs to one existing file. Composite key ka matlab: ek file mein ek position ke liye
-- sirf ek row.
CREATE TABLE chunks (
  file_id uuid NOT NULL REFERENCES files (id) ON DELETE RESTRICT,
  chunk_index integer NOT NULL CHECK (chunk_index BETWEEN 0 AND 1023),
  -- Chunk rows describe nonempty pieces. Empty uploads use zero chunk rows.
  size_bytes integer NOT NULL CHECK (size_bytes BETWEEN 1 AND 4194304),
  sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
  status text NOT NULL CHECK (status IN ('PENDING', 'STORED', 'FAILED')),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (file_id, chunk_index)
);

-- Down Migration

-- The child table comes off first because it references the parent table.
DROP TABLE chunks;
DROP TABLE files;
