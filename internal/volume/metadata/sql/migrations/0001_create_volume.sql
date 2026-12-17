CREATE SCHEMA IF NOT EXISTS volume;

CREATE TABLE IF NOT EXISTS volume.volumes (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL DEFAULT '',
    default_branch  TEXT NOT NULL,
    max_bytes       BIGINT NOT NULL DEFAULT 0 CHECK (max_bytes >= 0),
    max_files       BIGINT NOT NULL DEFAULT 0 CHECK (max_files >= 0),
    created_at_ns   BIGINT NOT NULL,
    updated_at_ns   BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS volume.commits (
    id              TEXT PRIMARY KEY,
    volume_id       TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE CASCADE,
    layer_id        TEXT NOT NULL UNIQUE,
    parent_ids      TEXT[] NOT NULL DEFAULT '{}',
    merged_subpath  TEXT NOT NULL DEFAULT '',
    message         TEXT NOT NULL DEFAULT '',
    author          TEXT NOT NULL DEFAULT '',
    snapshot_bytes  BIGINT NOT NULL DEFAULT 0 CHECK (snapshot_bytes >= 0),
    snapshot_files  BIGINT NOT NULL DEFAULT 0 CHECK (snapshot_files >= 0),
    created_at_ns   BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_commits_volume_id ON volume.commits (volume_id);

CREATE TABLE IF NOT EXISTS volume.branches (
    volume_id       TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    commit_id       TEXT NOT NULL REFERENCES volume.commits(id),
    created_at_ns   BIGINT NOT NULL,
    updated_at_ns   BIGINT NOT NULL,
    PRIMARY KEY (volume_id, name)
);
CREATE INDEX IF NOT EXISTS idx_branches_commit_id ON volume.branches (commit_id);

CREATE TABLE IF NOT EXISTS volume.tags (
    volume_id       TEXT NOT NULL REFERENCES volume.volumes(id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    commit_id       TEXT NOT NULL REFERENCES volume.commits(id),
    message         TEXT NOT NULL DEFAULT '',
    created_at_ns   BIGINT NOT NULL,
    PRIMARY KEY (volume_id, name)
);
CREATE INDEX IF NOT EXISTS idx_tags_commit_id ON volume.tags (commit_id);
