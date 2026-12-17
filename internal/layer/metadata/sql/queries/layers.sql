-- name: InsertLayer :exec
INSERT INTO layer.layers (
    id, state, inode_tree_root, next_ino, created_at_ns, sealed_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6
);

-- name: GetLayer :one
SELECT id, state, inode_tree_root, next_ino, created_at_ns, sealed_at_ns
FROM layer.layers
WHERE id = $1;

-- name: GetLayerForUpdate :one
SELECT id, state, inode_tree_root, next_ino, created_at_ns, sealed_at_ns
FROM layer.layers
WHERE id = $1
FOR UPDATE;

-- name: GetLayerForShare :one
SELECT id, state, inode_tree_root, next_ino, created_at_ns, sealed_at_ns
FROM layer.layers
WHERE id = $1
FOR SHARE;

-- name: UpdateLayerTree :exec
UPDATE layer.layers
SET inode_tree_root = $2, next_ino = $3
WHERE id = $1;

-- name: MarkLayerSealing :exec
UPDATE layer.layers
SET state = 'sealing'
WHERE id = $1;

-- name: SealLayer :one
UPDATE layer.layers
SET state = 'sealed', sealed_at_ns = sqlc.arg(sealed_at_ns)::BIGINT
WHERE id = sqlc.arg(id)
RETURNING id, state, inode_tree_root, next_ino, created_at_ns, sealed_at_ns;

-- name: DeleteLayer :exec
DELETE FROM layer.layers
WHERE id = $1;
