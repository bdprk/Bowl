CREATE SCHEMA IF NOT EXISTS layer;

-- 1. 64-way CoW Inode Radix Tree nodes (level=0 stores inode_id, level>0 stores child node_id, 0 means empty slot)
CREATE TABLE IF NOT EXISTS layer.inode_tree_nodes (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ref_count   BIGINT NOT NULL CHECK (ref_count > 0),
    level       SMALLINT NOT NULL CHECK (level >= 0 AND level <= 10),
    children    BIGINT[] NOT NULL CHECK (cardinality(children) = 64)
);

-- 2. 64-way CoW Hash Prefix Directory Tree nodes (level=0 stores JSONB {name: ino}, level>0 stores children BIGINT[64])
CREATE TABLE IF NOT EXISTS layer.dir_nodes (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ref_count   BIGINT NOT NULL CHECK (ref_count > 0),
    level       SMALLINT NOT NULL CHECK (level >= 0 AND level <= 10),
    children    BIGINT[],
    entries     JSONB,
    CHECK (
        (level = 0 AND children IS NULL AND entries IS NOT NULL) OR
        (level > 0 AND children IS NOT NULL AND cardinality(children) = 64 AND entries IS NULL)
    )
);

-- 3. POSIX Inode version table
CREATE TABLE IF NOT EXISTS layer.inodes (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ref_count       BIGINT NOT NULL CHECK (ref_count > 0),
    ino             BIGINT NOT NULL CHECK (ino > 0),
    kind            SMALLINT NOT NULL CHECK (kind BETWEEN 1 AND 7),
    mode            INTEGER NOT NULL CHECK (mode >= 0 AND mode <= 4095),
    uid             INTEGER NOT NULL DEFAULT 0,
    gid             INTEGER NOT NULL DEFAULT 0,
    nlink           INTEGER NOT NULL CHECK (nlink >= 0),
    size            BIGINT NOT NULL DEFAULT 0 CHECK (size >= 0),
    rdev            BIGINT NOT NULL DEFAULT 0,
    atime_ns        BIGINT NOT NULL,
    mtime_ns        BIGINT NOT NULL,
    ctime_ns        BIGINT NOT NULL,
    parent_ino      BIGINT NOT NULL DEFAULT 0,
    entry_count     BIGINT NOT NULL DEFAULT 0 CHECK (entry_count >= 0),
    dir_root_id     BIGINT REFERENCES layer.dir_nodes(id),
    symlink_target  TEXT NOT NULL DEFAULT '',
    xattrs          JSONB NOT NULL DEFAULT '{}'::jsonb,
    extents         JSONB NOT NULL DEFAULT '[]'::jsonb,
    object_keys     TEXT[] NOT NULL DEFAULT '{}'
);

-- 4. Layer metadata table (completely independent, no parent_id)
CREATE TABLE IF NOT EXISTS layer.layers (
    id              TEXT PRIMARY KEY,
    state           TEXT NOT NULL CHECK (state IN ('writable', 'sealing', 'sealed')),
    inode_tree_root BIGINT NOT NULL REFERENCES layer.inode_tree_nodes(id),
    next_ino        BIGINT NOT NULL CHECK (next_ino > 1),
    created_at_ns   BIGINT NOT NULL,
    sealed_at_ns    BIGINT
);

-- 5. ObjectStore direct object reference count table
CREATE TABLE IF NOT EXISTS layer.object_refs (
    object_key      TEXT PRIMARY KEY,
    ref_count       BIGINT NOT NULL CHECK (ref_count > 0)
);

-- 6. Pending ObjectStore deletions table (recorded inside tx, swept after commit)
CREATE TABLE IF NOT EXISTS layer.pending_object_deletes (
    object_key      TEXT PRIMARY KEY,
    created_at_ns   BIGINT NOT NULL
);

-- 7. Writable layer dirty files (cleared on Seal, CASCADE deleted on Delete)
CREATE TABLE IF NOT EXISTS layer.dirty_files (
    layer_id        TEXT NOT NULL REFERENCES layer.layers(id) ON DELETE CASCADE,
    ino             BIGINT NOT NULL CHECK (ino > 0),
    PRIMARY KEY (layer_id, ino)
);

-- 8. Writable layer newly created objects (cleared on Seal, CASCADE deleted on Delete)
CREATE TABLE IF NOT EXISTS layer.created_objects (
    layer_id        TEXT NOT NULL REFERENCES layer.layers(id) ON DELETE CASCADE,
    object_key      TEXT NOT NULL,
    size            BIGINT NOT NULL CHECK (size >= 0),
    PRIMARY KEY (layer_id, object_key)
);
