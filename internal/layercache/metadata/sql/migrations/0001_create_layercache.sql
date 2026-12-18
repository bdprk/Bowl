CREATE SCHEMA IF NOT EXISTS layercache;

CREATE TABLE layercache.entries (
    layer_id TEXT PRIMARY KEY,
    parent_layer_id TEXT NOT NULL DEFAULT '',
    format_version INT NOT NULL DEFAULT 1,
    ext4_disk_size_bytes BIGINT NOT NULL CHECK (ext4_disk_size_bytes > 0),
    raw_meta_extents JSONB NOT NULL,
    raw_meta_bytes BIGINT NOT NULL CHECK (raw_meta_bytes >= 0),
    raw_meta_compressed_bytes BIGINT NOT NULL CHECK (raw_meta_compressed_bytes >= 0),
    ext4_meta_extents JSONB NOT NULL,
    ext4_meta_bytes BIGINT NOT NULL CHECK (ext4_meta_bytes >= 0),
    ext4_meta_compressed_bytes BIGINT NOT NULL CHECK (ext4_meta_compressed_bytes >= 0),
    inode_count BIGINT NOT NULL DEFAULT 0 CHECK (inode_count >= 0),
    created_at_ns BIGINT NOT NULL
);

CREATE TABLE layercache.object_refs (
    object_key TEXT PRIMARY KEY,
    ref_count BIGINT NOT NULL CHECK (ref_count > 0)
);

CREATE TABLE layercache.pending_object_deletes (
    object_key TEXT PRIMARY KEY,
    created_at_ns BIGINT NOT NULL
);
