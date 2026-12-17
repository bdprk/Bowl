-- name: GetObject :one
SELECT key, size, created_at
FROM objectstore.objects
WHERE key = $1;

-- name: InsertObject :exec
INSERT INTO objectstore.objects (
    key, size, created_at
) VALUES (
    $1, $2, $3
);

-- name: DeleteObject :exec
DELETE FROM objectstore.objects
WHERE key = $1;
