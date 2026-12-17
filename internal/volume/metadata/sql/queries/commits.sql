-- name: InsertCommit :one
INSERT INTO volume.commits (
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9, $10
)
RETURNING
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns;

-- name: GetCommit :one
SELECT
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns
FROM volume.commits
WHERE volume_id = $1 AND id = $2;

-- name: ListVolumeCommits :many
SELECT
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns
FROM volume.commits
WHERE volume_id = $1
ORDER BY created_at_ns ASC, id ASC;

-- name: ListVolumeLayerIDs :many
SELECT layer_id
FROM volume.commits
WHERE volume_id = $1
ORDER BY created_at_ns ASC, id ASC;

-- name: DeleteUnreachableCommits :many
WITH RECURSIVE roots AS (
    SELECT commit_id
    FROM volume.branches
    WHERE volume_id = sqlc.arg(volume_id)
    UNION
    SELECT commit_id
    FROM volume.tags
    WHERE volume_id = sqlc.arg(volume_id)
),
walk AS (
    SELECT c.id, c.parent_ids
    FROM volume.commits c
    JOIN roots r ON r.commit_id = c.id
    WHERE c.volume_id = sqlc.arg(volume_id)
    UNION
    SELECT p.id, p.parent_ids
    FROM volume.commits p
    JOIN walk w ON p.id = ANY(w.parent_ids)
    WHERE p.volume_id = sqlc.arg(volume_id)
)
DELETE FROM volume.commits c
WHERE c.volume_id = sqlc.arg(volume_id)
  AND NOT EXISTS (
      SELECT 1
      FROM walk w
      WHERE w.id = c.id
  )
RETURNING c.layer_id;
