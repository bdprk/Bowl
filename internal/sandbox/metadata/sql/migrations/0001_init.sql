CREATE SCHEMA IF NOT EXISTS sandbox;

CREATE TABLE IF NOT EXISTS sandbox.sandboxes (
    id                        TEXT PRIMARY KEY,
    status                    TEXT NOT NULL CHECK (status IN ('running', 'stopped')),
    volume_id                 TEXT NOT NULL,
    branch                    TEXT NOT NULL,
    base_commit_id            TEXT NOT NULL,
    base_layer_id             TEXT NOT NULL,
    mount_id                  TEXT NOT NULL DEFAULT '',
    read_only                 BOOLEAN NOT NULL DEFAULT FALSE,
    vcpu_count                INTEGER NOT NULL DEFAULT 0,
    mem_size_mib              INTEGER NOT NULL DEFAULT 0,
    egress_policy_id          TEXT NOT NULL DEFAULT '',
    exposed_ports             INTEGER[] NOT NULL DEFAULT '{}',
    ingress_public            BOOLEAN NOT NULL DEFAULT FALSE,
    ingress_max_conns         INTEGER NOT NULL DEFAULT 0,
    ingress_max_bytes_per_sec BIGINT NOT NULL DEFAULT 0,
    work_dir                  TEXT NOT NULL DEFAULT '',
    vhost_socket              TEXT NOT NULL DEFAULT '',
    created_at_ns             BIGINT NOT NULL,
    stopped_at_ns             BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_sandboxes_status_created
    ON sandbox.sandboxes (status, created_at_ns DESC);
