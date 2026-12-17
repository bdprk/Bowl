-- name: GetChainLayer :one
SELECT
    chain_id, parent_chain_id, diff_id, layer_id,
    usage_bytes, usage_files, created_at_ns
FROM oci.chain_layers
WHERE chain_id = $1;

-- name: InsertChainLayer :one
INSERT INTO oci.chain_layers (
    chain_id, parent_chain_id, diff_id, layer_id,
    usage_bytes, usage_files, created_at_ns
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7
)
ON CONFLICT (chain_id) DO NOTHING
RETURNING
    chain_id, parent_chain_id, diff_id, layer_id,
    usage_bytes, usage_files, created_at_ns;

-- name: InsertInflightLayer :exec
INSERT INTO oci.inflight_layers (
    layer_id, owner_id, created_at_ns
) VALUES (
    $1, $2, $3
)
ON CONFLICT (layer_id) DO NOTHING;

-- name: DeleteInflightLayer :exec
DELETE FROM oci.inflight_layers
WHERE layer_id = $1;

-- name: DeleteOrphanChainLayers :many
WITH RECURSIVE roots AS (
    SELECT top_chain_id AS chain_id
    FROM oci.images
    UNION
    SELECT unnest(sqlc.arg(pinned_chain_ids)::text[]) AS chain_id
),
walk AS (
    SELECT cl.chain_id, cl.parent_chain_id
    FROM oci.chain_layers cl
    JOIN roots r ON r.chain_id = cl.chain_id
    UNION
    SELECT p.chain_id, p.parent_chain_id
    FROM oci.chain_layers p
    JOIN walk w ON p.chain_id = w.parent_chain_id
)
DELETE FROM oci.chain_layers cl
WHERE NOT EXISTS (
    SELECT 1
    FROM walk w
    WHERE w.chain_id = cl.chain_id
)
RETURNING cl.layer_id;

-- name: DeleteStaleInflightLayers :many
DELETE FROM oci.inflight_layers
WHERE NOT (layer_id = ANY(COALESCE(sqlc.arg(active_layer_ids)::text[], '{}'::text[])))
  AND (owner_id = sqlc.arg(owner_id) OR created_at_ns <= sqlc.arg(cutoff_ns))
RETURNING layer_id;
