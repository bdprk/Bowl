-- name: GetImage :one
SELECT
    i.digest, i.config_digest, i.media_type, i.os, i.arch, i.variant,
    i.top_chain_id, i.diff_ids, i.chain_ids, i.config_json,
    i.manifest_size, i.created_at_ns, i.pulled_at_ns,
    cl.layer_id, cl.usage_bytes, cl.usage_files
FROM oci.images i
JOIN oci.chain_layers cl ON cl.chain_id = i.top_chain_id
WHERE i.digest = $1;

-- name: ListImages :many
SELECT
    i.digest, i.config_digest, i.media_type, i.os, i.arch, i.variant,
    i.top_chain_id, i.diff_ids, i.chain_ids, i.config_json,
    i.manifest_size, i.created_at_ns, i.pulled_at_ns,
    cl.layer_id, cl.usage_bytes, cl.usage_files
FROM oci.images i
JOIN oci.chain_layers cl ON cl.chain_id = i.top_chain_id
ORDER BY i.pulled_at_ns DESC, i.digest ASC;

-- name: UpsertImage :one
INSERT INTO oci.images (
    digest, config_digest, media_type, os, arch, variant,
    top_chain_id, diff_ids, chain_ids, config_json,
    manifest_size, created_at_ns, pulled_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10,
    $11, $12, $13
)
ON CONFLICT (digest) DO UPDATE
SET pulled_at_ns = EXCLUDED.pulled_at_ns
RETURNING
    digest, config_digest, media_type, os, arch, variant,
    top_chain_id, diff_ids, chain_ids, config_json,
    manifest_size, created_at_ns, pulled_at_ns;

-- name: DeleteImage :execrows
DELETE FROM oci.images
WHERE digest = $1;

-- name: CountTagsByImage :one
SELECT COUNT(*)
FROM oci.tags
WHERE image_digest = $1;

-- name: DeleteUnreferencedImages :many
DELETE FROM oci.images i
WHERE NOT EXISTS (
    SELECT 1
    FROM oci.tags t
    WHERE t.image_digest = i.digest
)
  AND NOT (i.digest = ANY(COALESCE(sqlc.arg(pinned_digests)::text[], '{}'::text[])))
RETURNING i.digest;
