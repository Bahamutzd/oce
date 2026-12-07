-- OCE 全新基线 schema（PostgreSQL）。

CREATE TABLE blobs (
    blob_name     TEXT PRIMARY KEY,
    path          TEXT    NOT NULL,
    content_size  BIGINT NOT NULL DEFAULT 0,
    language      TEXT,
    file_type     TEXT    NOT NULL DEFAULT 'text',
    status        TEXT    NOT NULL DEFAULT 'pending',
    retry_count   BIGINT NOT NULL DEFAULT 0,
    last_seen     TIMESTAMPTZ    NOT NULL,
    created_at    TIMESTAMPTZ    NOT NULL,
    error_message TEXT
);
CREATE INDEX ix_blobs_status ON blobs (status);
CREATE INDEX ix_blobs_last_seen ON blobs (last_seen);
CREATE INDEX ix_blobs_language ON blobs (language);

-- worker 消费用的原文缓冲区；嵌入完成即删除。
CREATE TABLE blob_staging (
    blob_name  TEXT PRIMARY KEY REFERENCES blobs (blob_name) ON DELETE CASCADE,
    content    TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX ix_blob_staging_created_at ON blob_staging (created_at);

-- 内容寻址：同一段文本跨文件只存一份。
CREATE TABLE chunks (
    content_hash TEXT PRIMARY KEY,
    content      TEXT    NOT NULL,
    content_size BIGINT NOT NULL,
    chunk_type   TEXT,
    embedded     BOOLEAN NOT NULL DEFAULT FALSE,
    created_at   TIMESTAMPTZ    NOT NULL
);
CREATE INDEX ix_chunks_embedded ON chunks (embedded);

CREATE TABLE blob_chunks (
    id           BIGSERIAL PRIMARY KEY,
    blob_name    TEXT    NOT NULL REFERENCES blobs (blob_name) ON DELETE CASCADE,
    content_hash TEXT    NOT NULL REFERENCES chunks (content_hash) ON DELETE CASCADE,
    start_line   BIGINT NOT NULL,
    end_line     BIGINT NOT NULL,
    chunk_index  BIGINT NOT NULL,
    UNIQUE (blob_name, content_hash, start_line, end_line)
);
CREATE INDEX ix_blob_chunks_blob_order ON blob_chunks (blob_name, chunk_index);
CREATE INDEX ix_blob_chunks_content_hash ON blob_chunks (content_hash);

CREATE TABLE chains (
    chain_id     TEXT PRIMARY KEY,
    version      BIGINT NOT NULL DEFAULT 1,
    description  TEXT,
    total_blobs  BIGINT NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ    NOT NULL,
    updated_at   TIMESTAMPTZ    NOT NULL
);
CREATE INDEX ix_chains_updated_at ON chains (updated_at);

-- blob_name 不设外键：客户端可以先声明工作集、后上传文件。
CREATE TABLE chain_members (
    chain_id  TEXT NOT NULL REFERENCES chains (chain_id) ON DELETE CASCADE,
    blob_name TEXT NOT NULL,
    PRIMARY KEY (chain_id, blob_name)
);
CREATE INDEX ix_chain_members_blob_name ON chain_members (blob_name);

CREATE TABLE symbol_occurrences (
    id           BIGSERIAL PRIMARY KEY,
    identifier   TEXT    NOT NULL,
    blob_name    TEXT    NOT NULL REFERENCES blobs (blob_name) ON DELETE CASCADE,
    content_hash TEXT    NOT NULL REFERENCES chunks (content_hash) ON DELETE CASCADE,
    kind         TEXT    NOT NULL,
    start_line   BIGINT NOT NULL,
    end_line     BIGINT NOT NULL,
    created_at   TIMESTAMPTZ    NOT NULL,
    UNIQUE (identifier, blob_name, content_hash, kind)
);
CREATE INDEX ix_symbol_occurrences_identifier ON symbol_occurrences (identifier);
CREATE INDEX ix_symbol_occurrences_blob_name ON symbol_occurrences (blob_name);

CREATE TABLE model_credentials (
    id                  BIGSERIAL PRIMARY KEY,
    kind                TEXT    NOT NULL,
    provider            TEXT,
    name                TEXT    NOT NULL,
    api_key             TEXT    NOT NULL,
    api_key_hash        TEXT    NOT NULL,
    endpoint            TEXT,
    model               TEXT,
    status              TEXT    NOT NULL DEFAULT 'active',
    priority            BIGINT NOT NULL DEFAULT 100,
    timeout_seconds     BIGINT NOT NULL DEFAULT 30,
    rate_limit          BIGINT,
    note                TEXT,
    dimensions          BIGINT,
    max_batch_size      BIGINT,
    max_batch_chars     BIGINT,
    max_input_chars     BIGINT,
    input_overlap_chars BIGINT,
    top_n               BIGINT,
    min_score           DOUBLE PRECISION,
    tpm_limit           BIGINT,
    max_candidates      BIGINT,
    output_top_k        BIGINT,
    snippet_chars       BIGINT,
    num_rewrites        BIGINT,
    last_used_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ    NOT NULL,
    updated_at          TIMESTAMPTZ    NOT NULL,
    UNIQUE (kind, model, api_key_hash)
);
CREATE INDEX ix_model_credentials_kind_status_priority ON model_credentials (kind, status, priority);

-- 监控四表：旁路批量写入，按 ts 定期清理。
CREATE TABLE api_call_metrics (
    id          BIGSERIAL PRIMARY KEY,
    ts          TIMESTAMPTZ    NOT NULL,
    endpoint    TEXT    NOT NULL,
    method      TEXT    NOT NULL,
    status_code BIGINT NOT NULL,
    latency_ms  BIGINT NOT NULL,
    error_type  TEXT
);
CREATE INDEX ix_api_call_metrics_ts ON api_call_metrics (ts);

CREATE TABLE token_usage_metrics (
    id                BIGSERIAL PRIMARY KEY,
    ts                TIMESTAMPTZ    NOT NULL,
    kind              TEXT    NOT NULL,
    model             TEXT    NOT NULL,
    credential_id     BIGINT,
    prompt_tokens     BIGINT NOT NULL DEFAULT 0,
    completion_tokens BIGINT NOT NULL DEFAULT 0,
    total_tokens      BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX ix_token_usage_metrics_ts ON token_usage_metrics (ts);

CREATE TABLE resource_samples (
    id               BIGSERIAL PRIMARY KEY,
    ts               TIMESTAMPTZ    NOT NULL,
    disk_data_bytes  BIGINT NOT NULL,
    disk_free_bytes  BIGINT NOT NULL,
    disk_total_bytes BIGINT NOT NULL,
    mem_rss_bytes    BIGINT NOT NULL,
    mem_percent      DOUBLE PRECISION    NOT NULL,
    cpu_percent      DOUBLE PRECISION    NOT NULL
);
CREATE INDEX ix_resource_samples_ts ON resource_samples (ts);

CREATE TABLE retrieval_metrics (
    id            BIGSERIAL PRIMARY KEY,
    ts            TIMESTAMPTZ    NOT NULL,
    source        TEXT    NOT NULL,
    scope_size    BIGINT,
    hit_count     BIGINT NOT NULL,
    total_ms      BIGINT NOT NULL,
    intent        TEXT,
    path_boosted  BOOLEAN NOT NULL DEFAULT FALSE,
    query_text    TEXT,
    intent_ms     BIGINT,
    rewrite_ms    BIGINT,
    dense_ms      BIGINT,
    exact_ms      BIGINT,
    fuse_ms       BIGINT,
    rerank_ms     BIGINT,
    llm_rerank_ms BIGINT,
    select_ms     BIGINT
);
CREATE INDEX ix_retrieval_metrics_ts ON retrieval_metrics (ts);
