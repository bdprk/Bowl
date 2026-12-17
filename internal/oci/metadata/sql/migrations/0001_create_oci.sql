CREATE SCHEMA IF NOT EXISTS oci;

CREATE TABLE IF NOT EXISTS oci.chain_layers (
    chain_id        TEXT PRIMARY KEY,
    parent_chain_id TEXT REFERENCES oci.chain_layers(chain_id) DEFERRABLE INITIALLY DEFERRED,
    diff_id         TEXT NOT NULL,
    layer_id        TEXT NOT NULL UNIQUE,
    usage_bytes     BIGINT NOT NULL CHECK (usage_bytes >= 0),
    usage_files     BIGINT NOT NULL CHECK (usage_files >= 0),
    created_at_ns   BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_oci_chain_layers_parent
    ON oci.chain_layers (parent_chain_id);

CREATE TABLE IF NOT EXISTS oci.images (
    digest        TEXT PRIMARY KEY,
    config_digest TEXT NOT NULL,
    media_type    TEXT NOT NULL,
    os            TEXT NOT NULL,
    arch          TEXT NOT NULL,
    variant       TEXT NOT NULL DEFAULT '',
    top_chain_id  TEXT NOT NULL REFERENCES oci.chain_layers(chain_id),
    diff_ids      TEXT[] NOT NULL DEFAULT '{}',
    chain_ids     TEXT[] NOT NULL DEFAULT '{}',
    config_json   JSONB NOT NULL,
    manifest_size BIGINT NOT NULL CHECK (manifest_size >= 0),
    created_at_ns BIGINT NOT NULL,
    pulled_at_ns  BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_oci_images_top_chain_id
    ON oci.images (top_chain_id);

CREATE TABLE IF NOT EXISTS oci.tags (
    ref           TEXT NOT NULL,
    os            TEXT NOT NULL,
    arch          TEXT NOT NULL,
    variant       TEXT NOT NULL DEFAULT '',
    image_digest  TEXT NOT NULL REFERENCES oci.images(digest),
    updated_at_ns BIGINT NOT NULL,
    PRIMARY KEY (ref, os, arch, variant)
);

CREATE INDEX IF NOT EXISTS idx_oci_tags_image_digest
    ON oci.tags (image_digest);

CREATE TABLE IF NOT EXISTS oci.inflight_layers (
    layer_id      TEXT PRIMARY KEY,
    owner_id      TEXT NOT NULL,
    created_at_ns BIGINT NOT NULL
);
