-- AtlasStore PostgreSQL Schema
-- Run: psql -d atlasstore -f deploy/schema.sql

CREATE TABLE IF NOT EXISTS buckets (
    name        VARCHAR(255) PRIMARY KEY,
    owner       VARCHAR(255) NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS objects (
    bucket       VARCHAR(255) NOT NULL REFERENCES buckets(name) ON DELETE CASCADE,
    key          TEXT         NOT NULL,
    size         BIGINT       NOT NULL DEFAULT 0,
    content_type VARCHAR(255) NOT NULL DEFAULT 'application/octet-stream',
    checksum     VARCHAR(64)  NOT NULL DEFAULT '',
    version      INT          NOT NULL DEFAULT 1,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (bucket, key)
);

CREATE INDEX idx_objects_bucket ON objects(bucket);
CREATE INDEX idx_objects_key    ON objects(bucket, key);

CREATE TABLE IF NOT EXISTS chunks (
    id           VARCHAR(255) PRIMARY KEY,
    object_key   TEXT         NOT NULL,
    bucket       VARCHAR(255) NOT NULL,
    chunk_index  INT          NOT NULL DEFAULT 0,
    size         BIGINT       NOT NULL DEFAULT 0,
    checksum     VARCHAR(64)  NOT NULL DEFAULT '',
    node_ids     TEXT         NOT NULL DEFAULT '', -- comma-separated node IDs
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_chunks_object ON chunks(bucket, object_key);
CREATE INDEX idx_chunks_node   ON chunks(node_ids);

CREATE TABLE IF NOT EXISTS storage_nodes (
    id           VARCHAR(255) PRIMARY KEY,
    address      VARCHAR(255) NOT NULL,
    status       VARCHAR(50)  NOT NULL DEFAULT 'active',
    last_seen    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    total_bytes  BIGINT       NOT NULL DEFAULT 0,
    used_bytes   BIGINT       NOT NULL DEFAULT 0,
    chunk_count  BIGINT       NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS jobs (
    id              VARCHAR(255) PRIMARY KEY,
    job_type        VARCHAR(50)  NOT NULL,
    status          VARCHAR(50)  NOT NULL DEFAULT 'pending',
    payload         JSONB        NOT NULL DEFAULT '{}',
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    attempts        INT          NOT NULL DEFAULT 0,
    max_attempts    INT          NOT NULL DEFAULT 3,
    error           TEXT         NOT NULL DEFAULT '',
    idempotency_key VARCHAR(255) UNIQUE
);

CREATE INDEX idx_jobs_status ON jobs(status);
CREATE INDEX idx_jobs_type   ON jobs(job_type);

CREATE TABLE IF NOT EXISTS audit_log (
    id        SERIAL       PRIMARY KEY,
    timestamp TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    action    VARCHAR(100) NOT NULL,
    username  VARCHAR(255) NOT NULL DEFAULT '',
    resource  TEXT         NOT NULL DEFAULT '',
    ip        VARCHAR(50)  NOT NULL DEFAULT '',
    details   TEXT         NOT NULL DEFAULT ''
);

CREATE INDEX idx_audit_timestamp ON audit_log(timestamp DESC);
CREATE INDEX idx_audit_action    ON audit_log(action);
