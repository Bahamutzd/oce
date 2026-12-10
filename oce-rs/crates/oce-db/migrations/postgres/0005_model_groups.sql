-- 模型分组：一个分组 = 一个模型类，组内凭据是该模型在不同平台/密钥上的渠道（见 oce-core credentials.rs）。
-- 组级字段决定结果、必须整组一致（嵌入维度与切段参数、查询指令；重排 top_n/min_score），
-- 渠道级字段留在 model_credentials 上（接口地址、模型名、密钥、超时与各项限制）。
CREATE TABLE model_groups (
    id                  BIGSERIAL PRIMARY KEY,
    kind                TEXT    NOT NULL,
    name                TEXT    NOT NULL,
    model               TEXT    NOT NULL,
    status              TEXT    NOT NULL DEFAULT 'disabled',
    dimensions          BIGINT,
    max_input_chars     BIGINT,
    input_overlap_chars BIGINT,
    query_instruction   TEXT,
    top_n               BIGINT,
    min_score           DOUBLE PRECISION,
    note                TEXT,
    created_at          TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL,
    UNIQUE (kind, name)
);
-- 每种 kind 最多一个启用分组：应用层在事务里先停用同 kind 其它分组，这里兜底防并发写穿。
CREATE UNIQUE INDEX ux_model_groups_one_active ON model_groups (kind) WHERE status = 'active';

-- 渠道归属与并发上限。group_id 为空 = 未归组（单条凭据模式，行为与引入分组前一致）。
ALTER TABLE model_credentials ADD COLUMN group_id BIGINT REFERENCES model_groups (id);
ALTER TABLE model_credentials ADD COLUMN max_concurrency BIGINT;
CREATE INDEX ix_model_credentials_group ON model_credentials (group_id, status, priority);
