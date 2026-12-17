-- name: InsertBranch :one
INSERT INTO volume.branches (
    volume_id, name, commit_id, created_at_ns, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5
)
RETURNING volume_id, name, commit_id, created_at_ns, updated_at_ns;

-- name: GetBranch :one
SELECT volume_id, name, commit_id, created_at_ns, updated_at_ns
FROM volume.branches
WHERE volume_id = $1 AND name = $2;

-- name: GetBranchForUpdate :one
SELECT volume_id, name, commit_id, created_at_ns, updated_at_ns
FROM volume.branches
WHERE volume_id = $1 AND name = $2
FOR UPDATE;

-- name: ListBranches :many
SELECT volume_id, name, commit_id, created_at_ns, updated_at_ns
FROM volume.branches
WHERE volume_id = $1
ORDER BY name ASC;

-- name: UpdateBranchHead :one
UPDATE volume.branches
SET commit_id = $3, updated_at_ns = $4
WHERE volume_id = $1 AND name = $2
RETURNING volume_id, name, commit_id, created_at_ns, updated_at_ns;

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
