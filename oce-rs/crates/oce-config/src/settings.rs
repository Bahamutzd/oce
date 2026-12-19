//! 配置结构（对应 Python `shared/config/settings.py`）。
//!
//! 字段名 = Python 字段名；环境变量名 = 组前缀 + 字段名大写（`RETRIEVAL_DEFAULT_TOP_K`）。
//! 本文件只定义结构与默认值；从环境变量 / `.env` 加载与范围校验见 `loader.rs`。

use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct DatabaseSettings {
    /// 接受 SQLAlchemy 风格（`postgresql+asyncpg://`、`sqlite+aiosqlite:///path`），连接前剥掉 `+driver`。
    pub url: String,
    pub pool_size: u32,
    pub max_overflow: u32,
    pub echo: bool,
}

impl Default for DatabaseSettings {
    fn default() -> Self {
        Self {
            url: "postgresql+asyncpg://oce:oce@localhost:5432/oce".into(),
            pool_size: 5,
            max_overflow: 5,
            echo: false,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct MilvusSettings {
    /// `http(s)://` 开头走 Milvus REST；否则视为本地文件路径，走嵌入式向量存储。
    pub endpoint: String,
    pub token: Option<String>,
    pub collection_name: String,
    pub path_collection_name: String,
    pub dense_dim: usize,
    pub dense_index_type: String,
    pub dense_metric_type: String,
    pub hnsw_m: u32,
    pub hnsw_ef_construction: u32,
    pub hnsw_ef_search: u32,
}

impl Default for MilvusSettings {
    fn default() -> Self {
        Self {
            endpoint: "http://localhost:19530".into(),
            token: None,
            collection_name: "oce_chunks".into(),
            path_collection_name: "oce_paths".into(),
            dense_dim: 1024,
            dense_index_type: "HNSW".into(),
            dense_metric_type: "COSINE".into(),
            hnsw_m: 32,
            hnsw_ef_construction: 512,
            hnsw_ef_search: 512,
        }
    }
}

impl MilvusSettings {
    pub fn is_remote(&self) -> bool {
        self.endpoint.starts_with("http://") || self.endpoint.starts_with("https://")
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct EmbeddingSettings {
    pub enabled: bool,
    pub endpoint: String,
    #[serde(skip_serializing)]
    pub api_key: Option<String>,
    pub model: String,
    pub dimensions: usize,
    pub max_batch_size: usize,
    pub max_batch_chars: usize,
    pub max_input_chars: usize,
    pub input_overlap_chars: usize,
    pub max_concurrency: usize,
    pub timeout_seconds: f64,
    pub proxy: Option<String>,
    pub query_instruction: String,
    /// 非对称嵌入模型（如 NVIDIA `nvidia/nemotron-*-embed-*`）要求的 `input_type`：查询侧取值，空串表示不发送。
    /// 查询侧与文档侧都为空时按模型名套用默认值（`oce_providers::default_input_types`）。
    pub query_input_type: String,
    /// 同上，文档（建索引）侧取值。
    pub document_input_type: String,
    /// 文档嵌入的 TPM 稳态速率（`EMBED_TPM_LIMIT`，tokens/分钟）；0 = 关闭 token 速率准入（默认，与旧行为一致）。
    pub tpm_limit: u64,
    /// token 桶突发容量（`EMBED_TPM_BURST_TOKENS`）；0 = 默认（约 10 秒的稳态额度）。
    pub tpm_burst_tokens: u64,
    /// 乐观启动（`EMBED_TPM_OPTIMISTIC_START`，默认关闭）：首次 429 前不限速，之后切到稳态速率。
    pub tpm_optimistic_start: bool,
    /// 同步嵌入（无队列的个人模式）同时在途的 blob 组数（`EMBED_SYNC_GROUP_CONCURRENCY`，默认 2）。
    /// 每组 32 个文件，任一组完成立即补下一组；组内嵌入并发另受渠道 `max_concurrency` 约束，
    /// 调大会同时增加驻留原文与对上游的在途请求。
    pub sync_group_concurrency: usize,
    /// 建索引时每次 `embed_documents` 交给嵌入器的 chunk 数（逻辑批，`EMBED_CHUNK_BATCH_SIZE`，默认 64；
    /// 对应 Python `IndexingPipeline(embed_batch_size=64)`，Python 版没有对应配置）。真实 HTTP 请求的条数
    /// 仍由渠道 `max_batch_size` / `max_batch_chars` 在逻辑批内部再拆，调大只减少逻辑批之间的尾批碎片。
    pub chunk_batch_size: usize,
    /// 增量建索引复用向量（`EMBED_REUSE_VECTORS`，默认开启）：嵌入输入（嵌入配置指纹 + 含 `File:` / `Scope:` 头的
    /// 完整文本）与向量库已有行逐字相同的 chunk / 路径直接复用原始向量，同一轮里相同的输入只嵌入一次。
    /// 同一配置下复用的向量与重新嵌入逐位相同（确定性模型），所以不改变结果；关闭时送模型的输入与旧版完全一致。
    pub reuse_vectors: bool,
    /// 跨前缀复用 chunk 向量（`EMBED_REUSE_ACROSS_PREFIX`，默认开启，需同时开启 `reuse_vectors`）：精确指纹没命中时，
    /// 若下层项目里已有同一文件的片段——旧路径是新路径去掉若干整段前导目录（新 = 前缀 + "/" + 旧）、
    /// 嵌入输入除 `File:` 行外完全相同（同正文、同作用域、同嵌入配置）——就复用它的向量。路径向量不跨前缀复用。
    /// 复用的向量来自 `File:` 行不同的输入，会轻微改变检索结果；生产旁路实测（flask 放进上层目录，同一套题）
    /// 复用组 87.1、重新嵌入组 85.9，在 flask 自身约 ±0.5 的波动范围内，上层建索引 6.5 s → 2.5 s，故默认开启。
    pub reuse_across_prefix: bool,
}

impl Default for EmbeddingSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            endpoint: "http://127.0.0.1:8994/v1/embeddings".into(),
            api_key: Some("sk-oce-llama-server".into()),
            model: "f2llm-v2-0.6b".into(),
            dimensions: 1024,
            max_batch_size: 32,
            max_batch_chars: 32_000,
            max_input_chars: 8_000,
            input_overlap_chars: 400,
            max_concurrency: 4,
            timeout_seconds: 60.0,
            proxy: None,
            query_instruction: String::new(),
            query_input_type: String::new(),
            document_input_type: String::new(),
            tpm_limit: 0,
            tpm_burst_tokens: 0,
            tpm_optimistic_start: false,
            sync_group_concurrency: 2,
            chunk_batch_size: 64,
            reuse_vectors: true,
            reuse_across_prefix: true,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RerankSettings {
    pub enabled: bool,
    pub endpoint: String,
    /// 空值时复用 embedding key。
    #[serde(skip_serializing)]
    pub api_key: Option<String>,
    pub model: String,
    pub top_n: usize,
    pub min_score: f64,
    /// rerank 后至少保留的候选数：`min_score`/`top_n` 把结果砍得更少时，用 rerank 前融合顺序补足；0 = 不补足。
    pub min_keep: usize,
    /// rerank 分数保留的小数位数（`RERANK_SCORE_PRECISION`）：远端模型每次调用分数有细微波动，
    /// 取整后再排序与比较 `min_score`，边界候选不再因噪声时有时无。
    pub score_precision: usize,
    /// 进程内 rerank 结果缓存条数（`RERANK_CACHE_SIZE`）；0 = 关闭。
    pub cache_size: usize,
    /// 缓存存活秒数（`RERANK_CACHE_TTL_SECONDS`）；0 = 关闭。
    pub cache_ttl_seconds: f64,
    /// 一次重排发送的文档总字符上限（`RERANK_CHAR_BUDGET`）：候选原文合计不超过时原样发送，
    /// 超过时按水位线截断长文档（保留开头）。默认 32000 照顾自部署重排服务（如 llama.cpp `n_ctx=32768`）；
    /// 硅基流动等按每对查询-文档单独计算长度的云端接口可以调大，长片段不再只剩开头。
    pub char_budget: usize,
    /// 多目标问题（2–4 个强代码线索）按子问题分别重排、每个候选取最高分（`RERANK_SPLIT_TARGETS`）：
    /// 只与其中一个目标相关的片段不再因整句分数贴着截断线而时有时无。
    pub split_targets: bool,
    /// 每个子问题排名前几的候选保证进入最终结果（`RERANK_SPLIT_RESERVE`）；0 = 不保底。
    pub split_reserve: usize,
    pub timeout_seconds: f64,
    /// Qwen3-Reranker 等指令感知模型的任务指令（请求体 `instruction` 字段）；空 = 不发送。
    pub instruct: Option<String>,
}

impl Default for RerankSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            endpoint: "http://127.0.0.1:8994/v1/rerank".into(),
            api_key: None,
            model: "jina-reranker-v3.5".into(),
            top_n: 10,
            min_score: 0.05,
            min_keep: 0,
            score_precision: 3,
            cache_size: 512,
            cache_ttl_seconds: 600.0,
            char_budget: 32_000,
            split_targets: true,
            split_reserve: 3,
            timeout_seconds: 60.0,
            instruct: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct LLMSettings {
    pub rerank_enabled: bool,
    pub model: String,
    #[serde(skip_serializing)]
    pub api_key: String,
    pub base_url: String,
    pub proxy: Option<String>,
    pub max_candidates: usize,
    pub output_top_k: usize,
    pub snippet_chars: usize,
    /// >0 时客户端按 token/分钟排队，0 不限流。
    pub tpm_limit: u64,
}

impl Default for LLMSettings {
    fn default() -> Self {
        Self {
            rerank_enabled: false,
            model: "Qwen/Qwen2.5-7B-Instruct".into(),
            api_key: String::new(),
            base_url: "https://api.siliconflow.cn/v1".into(),
            proxy: None,
            max_candidates: 50,
            output_top_k: 10,
            snippet_chars: 1600,
            tpm_limit: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ChunkingSettings {
    /// 递归切分目标块大小（字符）。
    pub recursive_size: usize,
    /// 递归切分重叠（只影响切点，不产生块间重复）。
    pub recursive_overlap: usize,
    /// AST 语义块目标窗口（非空白字符数）。
    pub ast_max_size: usize,
    pub ast_overlap: usize,
    /// 为 chunk 记录结构上下文（作用域链 / 标题路径）并写进嵌入文本。默认关闭：真实模型评测里
    /// 两份基准都没有收益（见 tools/realmodel/quality-experiments.md 第五节）。改动后需重建索引。
    pub scope_enabled: bool,
}

impl Default for ChunkingSettings {
    fn default() -> Self {
        Self {
            recursive_size: 6_000,
            recursive_overlap: 200,
            ast_max_size: 1_500,
            ast_overlap: 0,
            scope_enabled: false,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RetrievalSettings {
    pub default_top_k: usize,
    pub vector_threshold: f64,
    pub final_select_k: usize,
    pub rrf_k: u32,
    pub confidence_floor: f64,
    /// 精确符号召回（`symbol_occurrences`）的 scope 上限：超过则跳过 exact；0 = 关闭 exact
    /// （存储层的同名参数 0 表示不限，管线侧 0 直接不调用）。scope 大于 512 时存储层按标识符先取候选 blob、
    /// 在内存里按 scope 过滤，开销主要随标识符在全库的定义数增长，随 scope 只多一次建哈希集
    /// （测试构建下 2 万个约 11ms，release 估计 1–2ms），见 `oce-store` 的 `large_scope_query_cost_reference`。
    pub exact_max_scope_blobs: usize,
    pub exact_timeout_seconds: f64,
    /// 大检索范围下的「受限 exact」上限：scope 大于 `exact_max_scope_blobs`、不超过本值时仍做 exact，但只用
    /// scope 内定义数不超过 `exact_large_scope_max_definitions` 的高选择性标识符，候选至多
    /// `exact_large_scope_max_hits` 条，去重后只追加在语义融合结果之后（语义候选的顺序与分数原样保留，
    /// 一个都不会被挤出送重排的名单；追加的候选分数为 0）。0（默认）= 关闭，与此前行为逐位一致；
    /// 不大于 `exact_max_scope_blobs` 或 `exact_max_scope_blobs = 0` 时同样不生效。
    pub exact_large_scope_blobs: usize,
    /// 受限 exact 的候选数硬上限（也是在送重排名单之外最多追加的条数）。
    pub exact_large_scope_max_hits: usize,
    /// 受限 exact 的选择性阈值：标识符（连同小写变体）在 scope 内的定义/端点片段数超过它就不参与。
    pub exact_large_scope_max_definitions: usize,
    pub query_decomposition_enabled: bool,
    pub query_max_queries: usize,
    pub query_min_facet_chars: usize,
    pub query_facet_weight: f64,
    pub per_query_top_k: usize,
    pub max_chunks_per_path: usize,
    pub max_context_chars: usize,
    pub overlap_threshold: f64,
    pub query_rewrite_enabled: bool,
    pub query_rewrite_model: String,
    pub query_rewrite_num: usize,
    /// `expand`：多角度改写（文件名/英文关键词/功能描述）；`translate`：只把非英文问题译成英文检索句与标识符猜测，
    /// 纯 ASCII 问题不调用 LLM。
    pub query_rewrite_mode: String,
    pub path_index_enabled: bool,
    pub path_boost_weight: f64,
    /// 词面（BM25）召回通道：开关、RRF 权重、每次召回条数。
    pub lexical_enabled: bool,
    pub lexical_weight: f64,
    pub lexical_top_k: usize,
    /// 标识符出现位置（grep 式）召回通道：开关、RRF 权重、召回条数、每文件最多 chunk 数、耗时上限（秒）。
    /// 只在查询含明确代码线索（`@注解`、驼峰、`SM4` 这类字母数字混写等）时运行。
    pub ident_enabled: bool,
    pub ident_weight: f64,
    pub ident_top_k: usize,
    pub ident_max_per_path: usize,
    pub ident_timeout_seconds: f64,
    /// 查询时等待签名补齐（别的进程写入了新 chunk、首次构建中）的上限；超过则提示索引未就绪。
    pub ident_ready_wait_seconds: f64,
    pub intent_classification_enabled: bool,
    pub intent_provider_enabled: bool,
    pub intent_provider_base_url: String,
    #[serde(skip_serializing)]
    pub intent_provider_api_key: String,
    pub intent_provider_model: String,
    pub intent_provider_timeout_seconds: f64,
    pub intent_provider_min_confidence: f64,
    pub intent_provider_cache_size: usize,
}

impl Default for RetrievalSettings {
    fn default() -> Self {
        Self {
            default_top_k: 30,
            vector_threshold: 0.0,
            final_select_k: 10,
            rrf_k: 60,
            confidence_floor: 0.0,
            // 仍为 2000。曾试过 20000（生产检索范围中位数 3386，大部分查询不走 exact），真实模型评测 openidea
            // （9103 个文件）由 59.8 降到 58.1：大项目里 exact 候选以固定高分排在语义候选前面，把正确文件挤出
            // 送重排的 30 个名额。放开上限要先限制大 scope 下 exact 候选数并让它参与融合排序（第二批）。
            exact_max_scope_blobs: 2_000,
            exact_timeout_seconds: 2.0,
            // 第七轮新增：大检索范围的受限 exact，默认关闭（0），与此前行为逐位一致。
            exact_large_scope_blobs: 0,
            exact_large_scope_max_hits: 5,
            exact_large_scope_max_definitions: 8,
            query_decomposition_enabled: true,
            query_max_queries: 4,
            query_min_facet_chars: 8,
            query_facet_weight: 0.75,
            per_query_top_k: 20,
            max_chunks_per_path: 2,
            max_context_chars: 32_000,
            overlap_threshold: 0.6,
            query_rewrite_enabled: false,
            query_rewrite_model: "Qwen/Qwen2.5-7B-Instruct".into(),
            query_rewrite_num: 3,
            query_rewrite_mode: "expand".into(),
            path_index_enabled: true,
            path_boost_weight: 0.5,
            lexical_enabled: false,
            lexical_weight: 0.3,
            lexical_top_k: 30,
            ident_enabled: true,
            ident_weight: 0.8,
            ident_top_k: 12,
            ident_max_per_path: 2,
            ident_timeout_seconds: 3.0,
            ident_ready_wait_seconds: 2.0,
            intent_classification_enabled: true,
            intent_provider_enabled: true,
            intent_provider_base_url: "https://api.typesafe.ai".into(),
            intent_provider_api_key: String::new(),
            intent_provider_model: "jev-latest".into(),
            intent_provider_timeout_seconds: 3.0,
            intent_provider_min_confidence: 0.60,
            intent_provider_cache_size: 1024,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RedisSettings {
    pub url: String,
    pub queue_name: String,
}

impl Default for RedisSettings {
    fn default() -> Self {
        Self {
            url: "redis://localhost:6379/0".into(),
            queue_name: "oce:embed_queue".into(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct WorkerSettings {
    pub enabled: bool,
    pub concurrency: usize,
    pub max_retries: i32,
}

impl Default for WorkerSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            concurrency: 2,
            max_retries: 3,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct LogSettings {
    pub file_enabled: bool,
    pub file_path: Option<String>,
    /// "100 MB" 按大小 / "1 day" 按天。
    pub rotation: String,
    /// "30 days" / "10 files"。
    pub retention: String,
    pub format_json: bool,
    pub level: String,
}

impl Default for LogSettings {
    fn default() -> Self {
        Self {
            file_enabled: true,
            file_path: None,
            rotation: "100 MB".into(),
            retention: "30 days".into(),
            format_json: false,
            level: "INFO".into(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct MonitoringSettings {
    pub enabled: bool,
    pub flush_interval_seconds: f64,
    /// 单类指标缓冲上限，超出立即 flush。
    pub flush_max_buffer: usize,
    pub resource_sample_interval_seconds: f64,
    pub retention_days: i64,
    pub cleanup_interval_seconds: f64,
    pub retrieval_audit_enabled: bool,
    pub store_query_text: bool,
}

impl Default for MonitoringSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            flush_interval_seconds: 5.0,
            flush_max_buffer: 500,
            resource_sample_interval_seconds: 60.0,
            retention_days: 30,
            cleanup_interval_seconds: 3600.0,
            retrieval_audit_enabled: true,
            store_query_text: true,
        }
    }
}

/// 内存相关的进程级开关（环境变量前缀 `OCE_`，沿用开关引入时的变量名）。装配层把有效值显式交给
/// 向量库与 `oce_alloc`，不经进程环境，所以写在个人模式 `.env` / `--env-file` 里同样生效。
#[derive(Debug, Clone, Serialize)]
pub struct MemorySettings {
    /// 个人模式向量库的路径表是否维护 int8 粗排副本（`OCE_VECTOR_QUANT_PATHS`，默认开启）；
    /// `OCE_VECTOR_QUANT=off` 全局关闭 int8 时路径表必然关闭。关闭后路径检索改为精排全扫描，结果一致或更精确。
    pub vector_quant_paths: bool,
    /// 元数据库与向量库写入 / 回读静默多少秒后释放 SQLite 连接缓存（`OCE_SQLITE_IDLE_RELEASE_SECS`，
    /// 默认 30，0 关闭）。
    pub sqlite_idle_release_secs: u64,
    /// 个人模式向量库不重复保存 chunk 正文（`OCE_VECTOR_DEDUP_CONTENT`，默认开启；元数据库是 SQLite 文件时才生效）：
    /// 检索命中后按 content_hash 从元数据库回读，结果逐位不变；存量由后台分批在线迁移。关闭则把正文补回向量库
    /// （退回不认识该状态的旧版本之前必须先这样做）。
    pub vector_dedup_content: bool,
    /// 去掉正文完成后做一次 VACUUM 收回磁盘（`OCE_VECTOR_VACUUM_AFTER_DEDUP`，默认开启）：需要约两倍新文件大小的
    /// 临时磁盘，期间暂停向量写入（检索不受影响）；磁盘紧张时可先关闭、腾出空间后再打开。
    pub vector_vacuum_after_dedup: bool,
}

impl Default for MemorySettings {
    fn default() -> Self {
        Self {
            vector_quant_paths: true,
            sqlite_idle_release_secs: 30,
            vector_dedup_content: true,
            vector_vacuum_after_dedup: true,
        }
    }
}

impl MemorySettings {
    /// SQLite 连接缓存空闲释放的静默时长；`None` = 关闭。
    pub fn sqlite_idle_release(&self) -> Option<std::time::Duration> {
        (self.sqlite_idle_release_secs > 0)
            .then(|| std::time::Duration::from_secs(self.sqlite_idle_release_secs))
    }
}

/// 模型调用的网络层开关（环境变量前缀 `OCE_`）。装配层在构造任何模型 client 之前把有效值显式交给
/// `oce_providers::configure_http`，不经进程环境，所以写在个人模式 `.env` / `--env-file` 里同样生效。
/// 只作用于模型 client（嵌入、重排、LLM、意图判定）；Milvus REST client 不受影响。
#[derive(Debug, Clone, Serialize)]
pub struct NetworkSettings {
    /// 连接池空闲连接保留秒数（`OCE_HTTP_POOL_IDLE_SECS`，默认 90 = reqwest 默认）。只管本地回收；
    /// 服务端 / 中间设备先关的连接要靠预热（`OCE_MODEL_WARMUP`）补。
    pub http_pool_idle_secs: u64,
    /// TCP keepalive 空闲探测起点秒数（`OCE_HTTP_TCP_KEEPALIVE_SECS`，默认 15 = reqwest 默认；0 = 不开）。
    pub http_tcp_keepalive_secs: u64,
    /// 建连（DNS + TCP + TLS，含代理隧道）独立上限秒数（`OCE_HTTP_CONNECT_TIMEOUT_SECONDS`，默认 10；0 = 不设，
    /// 只受单次请求超时约束）。正常建连在百毫秒级；此前没有这一项时，黑洞 / 卡住的建连要等满单次请求超时
    /// （默认 60 秒，检索路径为预算份额）才判失败，现在 10 秒即按连接失败冷却并换渠道。
    pub http_connect_timeout_seconds: f64,
    /// 模型连接预热（`OCE_MODEL_WARMUP`，默认关闭）：服务启动后、以及查询路径空闲超过
    /// `model_warmup_idle_secs` 后，对查询嵌入与重排首选渠道所在来源的根路径发一个 `GET /`
    /// （不带凭据、不推理、绕过渠道池统计；任何 HTTP 响应都说明连接已建好，429 按 `Retry-After` 暂停该来源），
    /// 让连接池里保持一条已握手的连接。
    pub model_warmup: bool,
    /// 预热的空闲阈值秒数（`OCE_MODEL_WARMUP_IDLE_SECS`，默认 45）：距上次查询路径模型调用或上次预热超过它就再探一次；
    /// 应小于供应商关闭空闲连接的时长（常见 60–75 秒）。
    pub model_warmup_idle_secs: u64,
}

impl Default for NetworkSettings {
    fn default() -> Self {
        Self {
            http_pool_idle_secs: 90,
            http_tcp_keepalive_secs: 15,
            http_connect_timeout_seconds: 10.0,
            model_warmup: false,
            model_warmup_idle_secs: 45,
        }
    }
}

/// 索引清理（GC，环境变量前缀 `GC_`）。自动清理默认开启：每 `auto_interval_hours` 小时删除
/// `ttl_days` 天内既没同步、也没被检索使用的链，以及不被任何存活链引用、且 `orphan_ttl_days` 天没再上传/同步的 blob。
/// 手动 `POST /admin/gc` 与按链删除不受这里的开关影响（`batch_size` 除外）。
#[derive(Debug, Clone, Serialize)]
pub struct GcSettings {
    /// 自动清理间隔小时数（`GC_AUTO_INTERVAL_HOURS`，默认 24；0 = 关闭自动清理）。
    pub auto_interval_hours: u64,
    /// 自动清理的过期天数（`GC_TTL_DAYS`，默认 30；0 = 关闭自动清理）。
    pub ttl_days: i64,
    /// 自动清理里不被任何存活链引用的 blob 的过期天数（`GC_ORPHAN_TTL_DAYS`，默认 3；超过 `ttl_days` 时按 `ttl_days`）。
    /// 增量同步替换下来的旧版本文件就是这种 blob：留着没有用处，还占向量内存、拖慢标识符召回（每次都要扫到再丢掉）。
    /// 设成与 `GC_TTL_DAYS` 相同即恢复「同样等 30 天」的旧行为；宽限（`GC_RECENT_GRACE_HOURS`）照常生效。
    pub orphan_ttl_days: i64,
    /// 服务启动后首次自动清理前等待的秒数（`GC_AUTO_INITIAL_DELAY_SECONDS`，默认 600）：
    /// 避开启动加载与客户端重连后的首轮同步。
    pub auto_initial_delay_seconds: u64,
    /// 每批（一个写事务）最多删除的 blob 数（`GC_BATCH_SIZE`，默认 500）；批间暂停让出写锁。
    pub batch_size: usize,
    /// 宽限小时数（`GC_RECENT_GRACE_HOURS`，默认 6；0 = 不设宽限）：手动 GC、自动清理与按链删除都不删
    /// `last_seen` 晚于「本轮开始 − 宽限」的 blob（最近被上传、随链同步或查缺命中刷新过的）。客户端查缺发现
    /// blob 已存在就不上传、等其它文件嵌入完才提交 checkpoint，这段窗口里它不会被清掉。
    pub recent_grace_hours: u64,
}

impl Default for GcSettings {
    fn default() -> Self {
        Self {
            auto_interval_hours: 24,
            ttl_days: 30,
            orphan_ttl_days: 3,
            auto_initial_delay_seconds: 600,
            batch_size: 500,
            recent_grace_hours: 6,
        }
    }
}

/// 启动后的后台维护任务（环境变量前缀 `OCE_`）。都不阻塞监听；写在个人模式 `.env` / `--env-file` 里同样生效。
#[derive(Debug, Clone, Serialize)]
pub struct MaintenanceSettings {
    /// 符号提取规则版本（`oce_chunk::SYMBOL_RULES_VERSION`）与库里记录的已完成版本不同时，服务启动后在后台
    /// 按新规则从已存 chunk 正文重写全部 blob 的符号（`OCE_SYMBOL_BACKFILL`，默认开启；不重新切块、不重新嵌入）。
    /// 关闭后仍可经 `POST /admin/symbols/backfill` 手动触发。
    pub symbol_backfill: bool,
    /// 回填每批 blob 数（`OCE_SYMBOL_BACKFILL_BATCH`，默认 200）：每批一个短写事务。
    pub symbol_backfill_batch: usize,
    /// 回填每批之后的最短停顿毫秒（`OCE_SYMBOL_BACKFILL_PAUSE_MS`，默认 100）；停顿同时不短于该批耗时（占空比 ≤ 50%）。
    pub symbol_backfill_pause_ms: u64,
    /// 标识符通道数据启动预热（`OCE_IDENT_WARMUP`，默认开启）：开始监听后在后台追平签名水位、
    /// 预读签名表与正文表的数据库页，重启后的第一个带代码线索的问题不再为冷读多付时间。
    pub ident_warmup: bool,
    /// 签名跟随周期秒数（`OCE_IDENT_FOLLOW_SECS`，默认 5；0 关闭）：后台每隔这么久比一次 `MAX(blob_chunks.id)`
    /// 与签名水位，新写入静默一个周期（或最长等 60 秒）后增量补齐，查询就不必在 `ensure_fresh` 里等待。
    pub ident_follow_secs: u64,
}

impl Default for MaintenanceSettings {
    fn default() -> Self {
        Self {
            symbol_backfill: true,
            symbol_backfill_batch: 200,
            symbol_backfill_pause_ms: 100,
            ident_warmup: true,
            ident_follow_secs: 5,
        }
    }
}

impl GcSettings {
    /// 自动清理是否开启：间隔与过期天数都大于 0。
    pub fn auto_enabled(&self) -> bool {
        self.auto_interval_hours > 0 && self.ttl_days > 0
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Settings {
    /// 数据面 Bearer key（无前缀 `API_KEY`）。
    #[serde(skip_serializing)]
    pub api_key: String,
    /// 运维面 key（`ADMIN_API_KEY`），空则回落 `api_key`。
    #[serde(skip_serializing)]
    pub admin_api_key: String,
    /// 逗号分隔的 CORS 白名单；空串关闭 CORS。
    pub cors_origins: String,
    pub database: DatabaseSettings,
    pub milvus: MilvusSettings,
    pub embedding: EmbeddingSettings,
    pub rerank: RerankSettings,
    pub llm: LLMSettings,
    pub chunking: ChunkingSettings,
    pub retrieval: RetrievalSettings,
    pub redis: RedisSettings,
    pub worker: WorkerSettings,
    pub log: LogSettings,
    pub monitoring: MonitoringSettings,
    pub memory: MemorySettings,
    pub network: NetworkSettings,
    pub gc: GcSettings,
    pub maintenance: MaintenanceSettings,
}

impl Settings {
    /// 默认值 = Python 版默认值（`api_key=sk-opencontextengine`、CORS 放行官方 admin 面板）。
    pub fn defaults() -> Self {
        Self {
            api_key: "sk-opencontextengine".into(),
            admin_api_key: String::new(),
            cors_origins: "https://oce-ai.github.io".into(),
            ..Default::default()
        }
    }

    /// 运维面实际生效的 key。
    pub fn effective_admin_key(&self) -> &str {
        if self.admin_api_key.is_empty() {
            &self.api_key
        } else {
            &self.admin_api_key
        }
    }
}
