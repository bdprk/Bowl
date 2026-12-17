-- name: InsertVolume :one
INSERT INTO volume.volumes (
    id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7
)
RETURNING id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns;

-- name: GetVolume :one
SELECT id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns
FROM volume.volumes
WHERE id = $1;

-- name: GetVolumeForUpdate :one
SELECT id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns
FROM volume.volumes
WHERE id = $1
FOR UPDATE;

-- name: ListVolumes :many
SELECT id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns
FROM volume.volumes
ORDER BY created_at_ns ASC, id ASC;

-- name: UpdateVolumeQuota :one
UPDATE volume.volumes
SET max_bytes = $2, max_files = $3, updated_at_ns = $4
WHERE id = $1
RETURNING id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns;

-- name: DeleteVolume :execrows
DELETE FROM volume.volumes
WHERE id = $1;
