ALTER TABLE volume.volumes
    ADD COLUMN kind TEXT NOT NULL DEFAULT 'data' CHECK (kind IN ('data', 'rootfs')),
    ADD COLUMN image_ref TEXT NOT NULL DEFAULT '';

ALTER TABLE volume.commits
    ADD COLUMN status TEXT NOT NULL DEFAULT 'success'
        CHECK (status IN ('processing', 'success', 'failed')),
    ADD COLUMN cache_task_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN status_error TEXT NOT NULL DEFAULT '';

CREATE INDEX idx_commits_status ON volume.commits (volume_id, status);

CREATE TABLE volume.mounts (
    id TEXT PRIMARY KEY,
    volume_id TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE RESTRICT,
    branch TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('ro', 'rw')),
    holder_kind TEXT NOT NULL CHECK (holder_kind IN ('sandbox', 'fuse')),
    holder_id TEXT NOT NULL,
    created_at_ns BIGINT NOT NULL,
    heartbeat_at_ns BIGINT NOT NULL,
    expires_at_ns BIGINT NOT NULL,
    FOREIGN KEY (volume_id, branch) REFERENCES volume.branches(volume_id, name) ON DELETE RESTRICT
);

CREATE UNIQUE INDEX volume_mounts_unique_rw_branch
    ON volume.mounts (volume_id, branch)
    WHERE mode = 'rw';

CREATE INDEX volume_mounts_expires_at_idx
    ON volume.mounts (expires_at_ns);
