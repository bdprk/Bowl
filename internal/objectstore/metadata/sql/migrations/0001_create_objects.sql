CREATE SCHEMA IF NOT EXISTS objectstore;

CREATE TABLE IF NOT EXISTS objectstore.objects (
    key        TEXT PRIMARY KEY,
    size       BIGINT NOT NULL CHECK (size >= 0),
    created_at BIGINT NOT NULL
);
