-- name: InsertLayerCacheEntry :execrows
INSERT INTO volume.layer_cache_entries (
    layer_id,
    parent_layer_id,
    format_version,
    ext4_disk_size_bytes,
    raw_meta_extents,
    raw_meta_bytes,
    raw_meta_compressed_bytes,
    ext4_meta_extents,
    ext4_meta_bytes,
    ext4_meta_compressed_bytes,
    inode_count,
    created_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12
)
ON CONFLICT (layer_id) DO NOTHING;

-- name: GetLayerCacheEntry :one
SELECT
    layer_id,
    parent_layer_id,
    format_version,
    ext4_disk_size_bytes,
    raw_meta_extents,
    raw_meta_bytes,
    raw_meta_compressed_bytes,
    ext4_meta_extents,
    ext4_meta_bytes,
    ext4_meta_compressed_bytes,
    inode_count,
    created_at_ns
FROM volume.layer_cache_entries
WHERE layer_id = $1;

-- name: GetLayerCacheEntryForShare :one
SELECT
    layer_id,
    parent_layer_id,
    format_version,
    ext4_disk_size_bytes,
    raw_meta_extents,
    raw_meta_bytes,
    raw_meta_compressed_bytes,
    ext4_meta_extents,
    ext4_meta_bytes,
    ext4_meta_compressed_bytes,
    inode_count,
    created_at_ns
FROM volume.layer_cache_entries
WHERE layer_id = $1
FOR SHARE;

-- name: GetLayerCacheEntryForUpdate :one
SELECT
    layer_id,
    parent_layer_id,
    format_version,
    ext4_disk_size_bytes,
    raw_meta_extents,
    raw_meta_bytes,
    raw_meta_compressed_bytes,
    ext4_meta_extents,
    ext4_meta_bytes,
    ext4_meta_compressed_bytes,
    inode_count,
    created_at_ns
FROM volume.layer_cache_entries
WHERE layer_id = $1
FOR UPDATE;

-- name: DeleteLayerCacheEntry :execrows
DELETE FROM volume.layer_cache_entries
WHERE layer_id = $1;

-- name: IncLayerCacheObjectRefs :exec
WITH input AS (
    SELECT k.object_key, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(object_keys)::TEXT[]) WITH ORDINALITY AS k(object_key, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.object_key
)
INSERT INTO volume.layer_cache_object_refs (object_key, ref_count)
SELECT object_key, delta
FROM input
ORDER BY object_key ASC
ON CONFLICT (object_key) DO UPDATE
SET ref_count = volume.layer_cache_object_refs.ref_count + EXCLUDED.ref_count;

-- name: DecLayerCacheObjectRefs :many
WITH input AS (
    SELECT k.object_key, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(object_keys)::TEXT[]) WITH ORDINALITY AS k(object_key, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.object_key
),
locked AS MATERIALIZED (
    SELECT o.object_key, o.ref_count, i.delta
    FROM volume.layer_cache_object_refs o
    JOIN input i ON i.object_key = o.object_key
    ORDER BY o.object_key ASC
    FOR UPDATE OF o
),
updated AS (
    UPDATE volume.layer_cache_object_refs o
    SET ref_count = l.ref_count - l.delta
    FROM locked l
    WHERE o.object_key = l.object_key AND l.ref_count > l.delta
    RETURNING o.object_key
),
deleted AS (
    DELETE FROM volume.layer_cache_object_refs o
    USING locked l
    WHERE o.object_key = l.object_key AND l.ref_count <= l.delta
    RETURNING o.object_key
)
SELECT object_key
FROM deleted
ORDER BY object_key ASC;

-- name: InsertLayerCachePendingObjectDeletes :exec
INSERT INTO volume.layer_cache_pending_object_deletes (object_key, created_at_ns)
SELECT DISTINCT key, sqlc.arg(created_at_ns)::BIGINT
FROM unnest(sqlc.arg(object_keys)::TEXT[]) AS t(key)
ORDER BY key ASC
ON CONFLICT (object_key) DO NOTHING;

-- name: ListLayerCachePendingObjectDeletes :many
SELECT object_key, created_at_ns
FROM volume.layer_cache_pending_object_deletes
ORDER BY created_at_ns ASC, object_key ASC
LIMIT $1;

-- name: DeleteLayerCachePendingObjectDeletes :exec
DELETE FROM volume.layer_cache_pending_object_deletes
WHERE object_key = ANY(sqlc.arg(object_keys)::TEXT[]);
