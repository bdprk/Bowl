-- name: InsertBranch :one
INSERT INTO volume.branches (
    volume_id, name, commit_id, created_at_ns, updated_at_ns,
    upper_layer_id, upper_bytes, upper_files, upper_dirty
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9
)
RETURNING
    volume_id, name, commit_id, created_at_ns, updated_at_ns,
    upper_layer_id, upper_bytes, upper_files, upper_dirty;

-- name: GetBranch :one
SELECT
    volume_id, name, commit_id, created_at_ns, updated_at_ns,
    upper_layer_id, upper_bytes, upper_files, upper_dirty
FROM volume.branches
WHERE volume_id = $1 AND name = $2;

-- name: GetBranchForUpdate :one
SELECT
    volume_id, name, commit_id, created_at_ns, updated_at_ns,
    upper_layer_id, upper_bytes, upper_files, upper_dirty
FROM volume.branches
WHERE volume_id = $1 AND name = $2
FOR UPDATE;

-- name: ListBranches :many
SELECT
    volume_id, name, commit_id, created_at_ns, updated_at_ns,
    upper_layer_id, upper_bytes, upper_files, upper_dirty
FROM volume.branches
WHERE volume_id = $1
ORDER BY name ASC;

-- name: UpdateBranchHead :one
UPDATE volume.branches
SET commit_id = $3,
    upper_layer_id = $4,
    upper_bytes = $5,
    upper_files = $6,
    upper_dirty = $7,
    updated_at_ns = $8
WHERE volume_id = $1 AND name = $2
RETURNING
    volume_id, name, commit_id, created_at_ns, updated_at_ns,
    upper_layer_id, upper_bytes, upper_files, upper_dirty;

-- name: UpdateBranchUpperUsage :execrows
UPDATE volume.branches
SET upper_bytes = $4,
    upper_files = $5,
    upper_dirty = $6,
    updated_at_ns = $7
WHERE volume_id = $1 AND name = $2 AND upper_layer_id = $3;

-- name: SwapBranchUpper :one
UPDATE volume.branches
SET upper_layer_id = $3,
    upper_bytes = $4,
    upper_files = $5,
    upper_dirty = $6,
    updated_at_ns = $7
WHERE volume_id = $1 AND name = $2
RETURNING
    volume_id, name, commit_id, created_at_ns, updated_at_ns,
    upper_layer_id, upper_bytes, upper_files, upper_dirty;

-- name: MarkBranchUpperDirty :execrows
UPDATE volume.branches
SET upper_dirty = TRUE,
    updated_at_ns = $3
WHERE volume_id = $1 AND name = $2;

-- name: DeleteBranch :execrows
DELETE FROM volume.branches
WHERE volume_id = $1 AND name = $2;

-- name: InsertTag :one
INSERT INTO volume.tags (
    volume_id, name, commit_id, message, created_at_ns
) VALUES (
    $1, $2, $3, $4, $5
)
RETURNING volume_id, name, commit_id, message, created_at_ns;

-- name: GetTag :one
SELECT volume_id, name, commit_id, message, created_at_ns
FROM volume.tags
WHERE volume_id = $1 AND name = $2;

-- name: ListTags :many
SELECT volume_id, name, commit_id, message, created_at_ns
FROM volume.tags
WHERE volume_id = $1
ORDER BY name ASC;

-- name: DeleteTag :execrows
DELETE FROM volume.tags
WHERE volume_id = $1 AND name = $2;
