-- name: IncObjectRefs :exec
WITH input AS (
    SELECT k.object_key, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(object_keys)::TEXT[]) WITH ORDINALITY AS k(object_key, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.object_key
)
INSERT INTO layer.object_refs (object_key, ref_count)
SELECT object_key, delta
FROM input
ORDER BY object_key ASC
ON CONFLICT (object_key) DO UPDATE
SET ref_count = layer.object_refs.ref_count + EXCLUDED.ref_count;

-- name: DecObjectRefs :many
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
    FROM layer.object_refs o
    JOIN input i ON i.object_key = o.object_key
    ORDER BY o.object_key ASC
    FOR UPDATE OF o
),
updated AS (
    UPDATE layer.object_refs o
    SET ref_count = l.ref_count - l.delta
    FROM locked l
    WHERE o.object_key = l.object_key AND l.ref_count > l.delta
    RETURNING o.object_key
),
deleted AS (
    DELETE FROM layer.object_refs o
    USING locked l
    WHERE o.object_key = l.object_key AND l.ref_count <= l.delta
    RETURNING o.object_key
)
SELECT object_key
FROM deleted
ORDER BY object_key ASC;

-- name: InsertPendingObjectDeletes :exec
INSERT INTO layer.pending_object_deletes (object_key, created_at_ns)
SELECT DISTINCT key, sqlc.arg(created_at_ns)::BIGINT
FROM unnest(sqlc.arg(object_keys)::TEXT[]) AS t(key)
ORDER BY key ASC
ON CONFLICT (object_key) DO NOTHING;

-- name: ListPendingObjectDeletes :many
SELECT object_key, created_at_ns
FROM layer.pending_object_deletes
ORDER BY created_at_ns ASC, object_key ASC
LIMIT $1;

-- name: DeletePendingObjectDelete :exec
DELETE FROM layer.pending_object_deletes
WHERE object_key = $1;

-- name: UpsertDirtyFile :exec
INSERT INTO layer.dirty_files (layer_id, ino)
VALUES ($1, $2)
ON CONFLICT (layer_id, ino) DO NOTHING;

-- name: DeleteDirtyFile :exec
DELETE FROM layer.dirty_files
WHERE layer_id = $1 AND ino = $2;

-- name: ListDirtyFiles :many
SELECT ino
FROM layer.dirty_files
WHERE layer_id = $1
ORDER BY ino ASC;

-- name: ClearDirtyFiles :exec
DELETE FROM layer.dirty_files
WHERE layer_id = $1;

-- name: UpsertCreatedObject :exec
INSERT INTO layer.created_objects (layer_id, object_key, size)
VALUES ($1, $2, $3)
ON CONFLICT (layer_id, object_key) DO UPDATE
SET size = EXCLUDED.size;

-- name: ListCreatedObjects :many
SELECT object_key, size
FROM layer.created_objects
WHERE layer_id = $1
ORDER BY object_key ASC;

-- name: ClearCreatedObjects :exec
DELETE FROM layer.created_objects
WHERE layer_id = $1;
