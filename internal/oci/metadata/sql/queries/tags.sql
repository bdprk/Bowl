-- name: GetTag :one
SELECT ref, os, arch, variant, image_digest, updated_at_ns
FROM oci.tags
WHERE ref = $1 AND os = $2 AND arch = $3 AND variant = $4;

-- name: ListTags :many
SELECT ref, os, arch, variant, image_digest, updated_at_ns
FROM oci.tags
ORDER BY ref ASC, os ASC, arch ASC, variant ASC;

-- name: ListTagsByImage :many
SELECT ref, os, arch, variant, image_digest, updated_at_ns
FROM oci.tags
WHERE image_digest = $1
ORDER BY ref ASC, os ASC, arch ASC, variant ASC;

-- name: UpsertTag :one
INSERT INTO oci.tags (
    ref, os, arch, variant, image_digest, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6
)
ON CONFLICT (ref, os, arch, variant) DO UPDATE
SET image_digest = EXCLUDED.image_digest,
    updated_at_ns = EXCLUDED.updated_at_ns
RETURNING ref, os, arch, variant, image_digest, updated_at_ns;

-- name: DeleteTag :execrows
DELETE FROM oci.tags
WHERE ref = $1 AND os = $2 AND arch = $3 AND variant = $4;

-- name: DeleteTagsByImage :execrows
DELETE FROM oci.tags
WHERE image_digest = $1;
