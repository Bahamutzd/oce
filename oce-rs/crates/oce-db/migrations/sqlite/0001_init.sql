-- OCE 全新基线 schema（SQLite）。时间列存 RFC3339 文本（UTC），布尔存 0/1。

CREATE TABLE blobs (
    blob_name     TEXT PRIMARY KEY,
    path          TEXT    NOT NULL,
    content_size  INTEGER NOT NULL DEFAULT 0,
    language      TEXT,
    file_type     TEXT    NOT NULL DEFAULT 'text',
    status        TEXT    NOT NULL DEFAULT 'pending',
    retry_count   INTEGER NOT NULL DEFAULT 0,
    last_seen     TEXT    NOT NULL,
    created_at    TEXT    NOT NULL,
    error_message TEXT
);
CREATE INDEX ix_blobs_status ON blobs (status);
CREATE INDEX ix_blobs_last_seen ON blobs (last_seen);
CREATE INDEX ix_blobs_language ON blobs (language);

-- worker 消费用的原文缓冲区；嵌入完成即删除。
CREATE TABLE blob_staging (
    blob_name  TEXT PRIMARY KEY REFERENCES blobs (blob_name) ON DELETE CASCADE,
    content    TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX ix_blob_staging_created_at ON blob_staging (created_at);

-- 内容寻址：同一段文本跨文件只存一份。
CREATE TABLE chunks (
    content_hash TEXT PRIMARY KEY,
    content      TEXT    NOT NULL,
    content_size INTEGER NOT NULL,
    chunk_type   TEXT,
    embedded     INTEGER NOT NULL DEFAULT 0,
    created_at   TEXT    NOT NULL
);
CREATE INDEX ix_chunks_embedded ON chunks (embedded);

CREATE TABLE blob_chunks (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    blob_name    TEXT    NOT NULL REFERENCES blobs (blob_name) ON DELETE CASCADE,
    content_hash TEXT    NOT NULL REFERENCES chunks (content_hash) ON DELETE CASCADE,
    start_line   INTEGER NOT NULL,
    end_line     INTEGER NOT NULL,
    chunk_index  INTEGER NOT NULL,
    UNIQUE (blob_name, content_hash, start_line, end_line)
);
CREATE INDEX ix_blob_chunks_blob_order ON blob_chunks (blob_name, chunk_index);
CREATE INDEX ix_blob_chunks_content_hash ON blob_chunks (content_hash);

CREATE TABLE chains (
    chain_id     TEXT PRIMARY KEY,
    version      INTEGER NOT NULL DEFAULT 1,
    description  TEXT,
    total_blobs  INTEGER NOT NULL DEFAULT 0,
    created_at   TEXT    NOT NULL,
    updated_at   TEXT    NOT NULL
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
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    identifier   TEXT    NOT NULL,
    blob_name    TEXT    NOT NULL REFERENCES blobs (blob_name) ON DELETE CASCADE,
    content_hash TEXT    NOT NULL REFERENCES chunks (content_hash) ON DELETE CASCADE,
    kind         TEXT    NOT NULL,
    start_line   INTEGER NOT NULL,
    end_line     INTEGER NOT NULL,
    created_at   TEXT    NOT NULL,
    UNIQUE (identifier, blob_name, content_hash, kind)
);
CREATE INDEX ix_symbol_occurrences_identifier ON symbol_occurrences (identifier);
CREATE INDEX ix_symbol_occurrences_blob_name ON symbol_occurrences (blob_name);

CREATE TABLE model_credentials (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    kind                TEXT    NOT NULL,
    provider            TEXT,
    name                TEXT    NOT NULL,
    api_key             TEXT    NOT NULL,
    api_key_hash        TEXT    NOT NULL,
    endpoint            TEXT,
    model               TEXT,
    status              TEXT    NOT NULL DEFAULT 'active',
    priority            INTEGER NOT NULL DEFAULT 100,
    timeout_seconds     INTEGER NOT NULL DEFAULT 30,
    rate_limit          INTEGER,
    note                TEXT,
    dimensions          INTEGER,
    max_batch_size      INTEGER,
    max_batch_chars     INTEGER,
    max_input_chars     INTEGER,
    input_overlap_chars INTEGER,
    top_n               INTEGER,
    min_score           REAL,
    tpm_limit           INTEGER,
    max_candidates      INTEGER,
    output_top_k        INTEGER,
    snippet_chars       INTEGER,
    num_rewrites        INTEGER,
    last_used_at        TEXT,
    created_at          TEXT    NOT NULL,
    updated_at          TEXT    NOT NULL,
    UNIQUE (kind, model, api_key_hash)
);
CREATE INDEX ix_model_credentials_kind_status_priority ON model_credentials (kind, status, priority);

-- 监控四表：旁路批量写入，按 ts 定期清理。
CREATE TABLE api_call_metrics (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT    NOT NULL,
    endpoint    TEXT    NOT NULL,
    method      TEXT    NOT NULL,
    status_code INTEGER NOT NULL,
    latency_ms  INTEGER NOT NULL,
    error_type  TEXT
);
CREATE INDEX ix_api_call_metrics_ts ON api_call_metrics (ts);

CREATE TABLE token_usage_metrics (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    ts                TEXT    NOT NULL,
    kind              TEXT    NOT NULL,
    model             TEXT    NOT NULL,
    credential_id     INTEGER,
    prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens      INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX ix_token_usage_metrics_ts ON token_usage_metrics (ts);

CREATE TABLE resource_samples (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    ts               TEXT    NOT NULL,
    disk_data_bytes  INTEGER NOT NULL,
    disk_free_bytes  INTEGER NOT NULL,
    disk_total_bytes INTEGER NOT NULL,
    mem_rss_bytes    INTEGER NOT NULL,
    mem_percent      REAL    NOT NULL,
    cpu_percent      REAL    NOT NULL
);
CREATE INDEX ix_resource_samples_ts ON resource_samples (ts);

CREATE TABLE retrieval_metrics (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    ts            TEXT    NOT NULL,
    source        TEXT    NOT NULL,
    scope_size    INTEGER,
    hit_count     INTEGER NOT NULL,
    total_ms      INTEGER NOT NULL,
    intent        TEXT,
    path_boosted  INTEGER NOT NULL DEFAULT 0,
    query_text    TEXT,
    intent_ms     INTEGER,
    rewrite_ms    INTEGER,
    dense_ms      INTEGER,
    exact_ms      INTEGER,
    fuse_ms       INTEGER,
    rerank_ms     INTEGER,
    llm_rerank_ms INTEGER,
    select_ms     INTEGER
);
CREATE INDEX ix_retrieval_metrics_ts ON retrieval_metrics (ts);
