-- name: DeleteExpiredMounts :execrows
DELETE FROM volume.mounts
WHERE expires_at_ns <= $1;

-- name: InsertMount :one
INSERT INTO volume.mounts (
    id, volume_id, branch, mode, holder_kind, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, subpath
) VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10
)
RETURNING
    id, volume_id, branch, mode, holder_kind, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, subpath;

-- name: GetMount :one
SELECT
    id, volume_id, branch, mode, holder_kind, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, subpath
FROM volume.mounts
WHERE id = $1;

-- name: HeartbeatMount :one
UPDATE volume.mounts
SET heartbeat_at_ns = $2, expires_at_ns = $3
WHERE id = $1 AND expires_at_ns > $2
RETURNING
    id, volume_id, branch, mode, holder_kind, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, subpath;

-- name: DeleteMount :execrows
DELETE FROM volume.mounts
WHERE id = $1;

-- name: ListVolumeMounts :many
SELECT
    id, volume_id, branch, mode, holder_kind, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, subpath
FROM volume.mounts
WHERE volume_id = $1 AND expires_at_ns > $2
ORDER BY created_at_ns ASC, id ASC;

-- name: CountActiveVolumeMounts :one
SELECT COUNT(*)
FROM volume.mounts
WHERE volume_id = $1 AND expires_at_ns > $2;

-- name: CountActiveBranchMounts :one
SELECT COUNT(*)
FROM volume.mounts
WHERE volume_id = $1 AND branch = $2 AND expires_at_ns > $3;

-- name: CountActiveBranchMountsOtherKind :one
SELECT COUNT(*)
FROM volume.mounts
WHERE volume_id = $1 AND branch = $2 AND holder_kind <> $3 AND expires_at_ns > $4;
