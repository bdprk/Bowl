ALTER TABLE oci.chain_layers
    ADD COLUMN IF NOT EXISTS ref_count BIGINT NOT NULL DEFAULT 0 CHECK (ref_count >= 0);

UPDATE oci.chain_layers cl
SET ref_count = (
    SELECT COUNT(*)
    FROM oci.images i
    WHERE i.top_chain_id = cl.chain_id
) + (
    SELECT COUNT(*)
    FROM oci.chain_layers c
    WHERE c.parent_chain_id = cl.chain_id
);

CREATE INDEX IF NOT EXISTS idx_oci_chain_layers_zero_ref
    ON oci.chain_layers (chain_id)
    WHERE ref_count = 0;

ALTER TABLE oci.inflight_layers
    DROP COLUMN IF EXISTS owner_id;
