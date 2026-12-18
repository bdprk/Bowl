-- name: InsertVolume :one
INSERT INTO volume.volumes (
    id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns, kind, image_ref
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9
)
RETURNING id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns, kind, image_ref;

-- name: GetVolume :one
SELECT id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns, kind, image_ref
FROM volume.volumes
WHERE id = $1;

-- name: GetVolumeForUpdate :one
SELECT id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns, kind, image_ref
FROM volume.volumes
WHERE id = $1
FOR UPDATE;

-- name: ListVolumes :many
SELECT id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns, kind, image_ref
FROM volume.volumes
ORDER BY created_at_ns ASC, id ASC;

-- name: UpdateVolumeQuota :one
UPDATE volume.volumes
SET max_bytes = $2, max_files = $3, updated_at_ns = $4
WHERE id = $1
RETURNING id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns, kind, image_ref;

-- name: ListVolumeBranchUppersForReclaim :many
SELECT upper_layer_id
FROM volume.branches
WHERE volume_id = $1 AND upper_layer_id <> ''
ORDER BY name ASC;

-- name: DeleteVolume :execrows
DELETE FROM volume.volumes
WHERE id = $1;
