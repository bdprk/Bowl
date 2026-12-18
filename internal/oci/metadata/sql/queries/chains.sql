-- name: GetChainLayer :one
SELECT
    chain_id, parent_chain_id, diff_id, layer_id,
    usage_bytes, usage_files, created_at_ns, ref_count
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
    usage_bytes, usage_files, created_at_ns, ref_count;

-- name: IncChainLayerRef :exec
UPDATE oci.chain_layers
SET ref_count = ref_count + 1
WHERE chain_id = $1;

-- name: DecChainLayerRef :one
UPDATE oci.chain_layers
SET ref_count = ref_count - 1
WHERE chain_id = $1
RETURNING chain_id, parent_chain_id, layer_id, ref_count;

-- name: DeleteChainLayerIfZeroRef :one
DELETE FROM oci.chain_layers
WHERE chain_id = $1 AND ref_count = 0
RETURNING parent_chain_id, layer_id;

-- name: ListZeroRefChainLayers :many
SELECT chain_id
FROM oci.chain_layers
WHERE ref_count = 0
ORDER BY created_at_ns DESC, chain_id ASC;

-- name: InsertInflightLayer :exec
INSERT INTO oci.inflight_layers (
    layer_id, created_at_ns
) VALUES (
    $1, $2
)
ON CONFLICT (layer_id) DO NOTHING;

-- name: DeleteInflightLayer :exec
DELETE FROM oci.inflight_layers
WHERE layer_id = $1;

-- name: ListAllInflightLayers :many
SELECT layer_id
FROM oci.inflight_layers
ORDER BY created_at_ns ASC, layer_id ASC;
