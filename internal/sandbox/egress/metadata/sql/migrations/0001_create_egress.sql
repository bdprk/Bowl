CREATE SCHEMA IF NOT EXISTS egress;

CREATE TABLE IF NOT EXISTS egress.policies (
    id                TEXT PRIMARY KEY,
    name              TEXT NOT NULL DEFAULT '',
    default_action    TEXT NOT NULL DEFAULT 'deny' CHECK (default_action IN ('allow', 'deny')),
    allow_domains     TEXT[] NOT NULL DEFAULT '{}',
    deny_domains      TEXT[] NOT NULL DEFAULT '{}',
    allow_cidrs       TEXT[] NOT NULL DEFAULT '{}',
    deny_cidrs        TEXT[] NOT NULL DEFAULT '{}',
    allowed_ports     INT[] NOT NULL DEFAULT '{}',
    deny_private_ips  BOOLEAN NOT NULL DEFAULT TRUE,
    created_at_ns     BIGINT NOT NULL,
    updated_at_ns     BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS egress.secrets (
    id                TEXT PRIMARY KEY,
    name              TEXT NOT NULL DEFAULT '',
    placeholder       TEXT NOT NULL,
    ciphertext        BYTEA NOT NULL,
    nonce             BYTEA NOT NULL,
    allowed_hosts     TEXT[] NOT NULL DEFAULT '{}',
    header_names      TEXT[] NOT NULL DEFAULT '{}',
    created_at_ns     BIGINT NOT NULL,
    updated_at_ns     BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_secrets_name ON egress.secrets (name);

CREATE TABLE IF NOT EXISTS egress.policy_secrets (
    policy_id         TEXT NOT NULL REFERENCES egress.policies(id) ON DELETE CASCADE,
    secret_id         TEXT NOT NULL REFERENCES egress.secrets(id) ON DELETE CASCADE,
    created_at_ns     BIGINT NOT NULL,
    PRIMARY KEY (policy_id, secret_id)
);

CREATE INDEX IF NOT EXISTS idx_policy_secrets_secret_id ON egress.policy_secrets (secret_id);

CREATE TABLE IF NOT EXISTS egress.audit_events (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sandbox_id        TEXT NOT NULL,
    policy_id         TEXT NOT NULL DEFAULT '',
    protocol          TEXT NOT NULL,
    method            TEXT NOT NULL DEFAULT '',
    host              TEXT NOT NULL,
    port              INT NOT NULL DEFAULT 0,
    resolved_ip       TEXT NOT NULL DEFAULT '',
    path              TEXT NOT NULL DEFAULT '',
    decision          TEXT NOT NULL CHECK (decision IN ('allow', 'deny')),
    reason            TEXT NOT NULL DEFAULT '',
    status_code       INT NOT NULL DEFAULT 0,
    secret_injected   BOOLEAN NOT NULL DEFAULT FALSE,
    secret_ids        TEXT[] NOT NULL DEFAULT '{}',
    bytes_sent        BIGINT NOT NULL DEFAULT 0 CHECK (bytes_sent >= 0),
    bytes_received    BIGINT NOT NULL DEFAULT 0 CHECK (bytes_received >= 0),
    duration_ms       BIGINT NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
    created_at_ns     BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_events_sandbox_id ON egress.audit_events (sandbox_id, id DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_created_at ON egress.audit_events (created_at_ns DESC);
