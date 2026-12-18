ALTER TABLE volume.branches
    ADD COLUMN upper_layer_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN upper_bytes BIGINT NOT NULL DEFAULT 0 CHECK (upper_bytes >= 0),
    ADD COLUMN upper_files BIGINT NOT NULL DEFAULT 0 CHECK (upper_files >= 0),
    ADD COLUMN upper_dirty BOOLEAN NOT NULL DEFAULT FALSE;

CREATE UNIQUE INDEX idx_branches_upper_layer_id
    ON volume.branches (upper_layer_id)
    WHERE upper_layer_id <> '';
