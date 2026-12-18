-- name: InsertCommit :one
INSERT INTO volume.commits (
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns,
    status, cache_task_id, status_error
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9, $10,
    $11, $12, $13
)
RETURNING
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns,
    status, cache_task_id, status_error;

-- name: GetCommit :one
SELECT
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns,
    status, cache_task_id, status_error
FROM volume.commits
WHERE volume_id = $1 AND id = $2;

-- name: GetCommitForUpdate :one
SELECT
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns,
    status, cache_task_id, status_error
FROM volume.commits
WHERE volume_id = $1 AND id = $2
FOR UPDATE;

-- name: MarkCommitReady :execrows
UPDATE volume.commits
SET status = 'success', status_error = ''
WHERE volume_id = $1 AND id = $2 AND status IN ('processing', 'failed');

-- name: MarkCommitFailed :execrows
UPDATE volume.commits
SET status = 'failed', status_error = $3
WHERE volume_id = $1 AND id = $2 AND status = 'processing';

-- name: ResetCommitProcessing :one
UPDATE volume.commits
SET status = 'processing', status_error = ''
WHERE volume_id = $1 AND id = $2 AND status = 'failed'
RETURNING
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns,
    status, cache_task_id, status_error;

-- name: ListVolumeCommits :many
SELECT
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns,
    status, cache_task_id, status_error
FROM volume.commits
WHERE volume_id = $1
ORDER BY created_at_ns ASC, id ASC;

-- name: ListVolumeLayersForReclaim :many
SELECT layer_id, cache_task_id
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
RETURNING c.layer_id, c.cache_task_id;
