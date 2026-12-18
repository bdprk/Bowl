-- name: GetInode :one
SELECT
    id, ref_count, ino, kind, mode, uid, gid, nlink, size, rdev,
    atime_ns, mtime_ns, ctime_ns, parent_ino, entry_count, dir_root_id,
    symlink_target, xattrs, extents, object_keys
FROM layer.inodes
WHERE id = $1;

-- name: GetInodeForUpdate :one
SELECT
    id, ref_count, ino, kind, mode, uid, gid, nlink, size, rdev,
    atime_ns, mtime_ns, ctime_ns, parent_ino, entry_count, dir_root_id,
    symlink_target, xattrs, extents, object_keys
FROM layer.inodes
WHERE id = $1
FOR UPDATE;

-- name: InsertInode :one
INSERT INTO layer.inodes (
    ref_count, ino, kind, mode, uid, gid, nlink, size, rdev,
    atime_ns, mtime_ns, ctime_ns, parent_ino, entry_count, dir_root_id,
    symlink_target, xattrs, extents, object_keys
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9,
    $10, $11, $12, $13, $14, $15,
    $16, $17, $18, $19
)
RETURNING
    id, ref_count, ino, kind, mode, uid, gid, nlink, size, rdev,
    atime_ns, mtime_ns, ctime_ns, parent_ino, entry_count, dir_root_id,
    symlink_target, xattrs, extents, object_keys;

-- name: UpdateInode :exec
UPDATE layer.inodes
SET
    mode = $2,
    uid = $3,
    gid = $4,
    nlink = $5,
    size = $6,
    rdev = $7,
    atime_ns = $8,
    mtime_ns = $9,
    ctime_ns = $10,
    parent_ino = $11,
    entry_count = $12,
    dir_root_id = $13,
    symlink_target = $14,
    xattrs = $15,
    extents = $16,
    object_keys = $17
WHERE id = $1;

-- name: UpdateInodeExtents :exec
UPDATE layer.inodes
SET extents = $2, object_keys = $3
WHERE id = $1;

-- name: IncInodeRefs :exec
WITH input AS (
    SELECT k.id, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(ids)::BIGINT[]) WITH ORDINALITY AS k(id, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.id
),
locked AS MATERIALIZED (
    SELECT n.id, i.delta
    FROM layer.inodes n
    JOIN input i ON i.id = n.id
    ORDER BY n.id ASC
    FOR UPDATE OF n
)
UPDATE layer.inodes n
SET ref_count = n.ref_count + l.delta
FROM locked l
WHERE n.id = l.id;

-- name: DecInodeRefs :many
WITH input AS (
    SELECT k.id, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(ids)::BIGINT[]) WITH ORDINALITY AS k(id, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.id
),
locked AS MATERIALIZED (
    SELECT n.id, n.ref_count, i.delta
    FROM layer.inodes n
    JOIN input i ON i.id = n.id
    ORDER BY n.id ASC
    FOR UPDATE OF n
),
updated AS (
    UPDATE layer.inodes n
    SET ref_count = l.ref_count - l.delta
    FROM locked l
    WHERE n.id = l.id AND l.ref_count > l.delta
    RETURNING n.id
),
deleted AS (
    DELETE FROM layer.inodes n
    USING locked l
    WHERE n.id = l.id AND l.ref_count <= l.delta
    RETURNING n.id, n.dir_root_id, n.object_keys
)
SELECT id, dir_root_id, object_keys
FROM deleted
ORDER BY id ASC;

-- name: GetInodesByIDs :many
SELECT
    id, ref_count, ino, kind, mode, uid, gid, nlink, size, rdev,
    atime_ns, mtime_ns, ctime_ns, parent_ino, entry_count, dir_root_id,
    symlink_target, xattrs, extents, object_keys
FROM layer.inodes
WHERE id = ANY(sqlc.arg(ids)::BIGINT[])
ORDER BY ino ASC;
