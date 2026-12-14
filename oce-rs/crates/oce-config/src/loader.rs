//! 从环境变量 / `.env` 加载 [`Settings`]，并按 Python `Field(ge/le/gt)` 做范围校验。
//!
//! 环境变量名 = 组前缀 + 字段名大写（`DB_URL`、`RETRIEVAL_DEFAULT_TOP_K`、`OCE_VECTOR_QUANT_PATHS`）；
//! 顶层无前缀：`API_KEY`、`ADMIN_API_KEY`、`CORS_ORIGINS`。
//! 优先级：进程环境 > `.env.local` > `.env`（后两者读 CWD）。
//!
//! 字段解析器同时被 [`crate::hot`] 的热改复用（热改值先转成字符串再走同一套校验），
//! 保证环境变量与热改的取值范围永远一致。

use std::collections::HashMap;
use std::path::Path;

use thiserror::Error;

use crate::settings::*;

/// 设为 true/1 时不读 CWD 下的 `.env` / `.env.local`（bench 用，避免污染评测环境）。
pub const DISABLE_DOTENV_ENV: &str = "OCE_DISABLE_DOTENV";

#[derive(Debug, Error)]
pub enum ConfigError {
    /// 单个变量取值非法；`var` 为完整环境变量名。
    #[error("invalid {var}: {message}")]
    Invalid { var: String, message: String },
    /// 跨字段硬校验失败（维度不一致、切块重叠 >= 大小）。
    #[error("{0}")]
    Inconsistent(String),
    #[error("failed to read env file {path}: {message}")]
    EnvFile { path: String, message: String },
}

impl From<ConfigError> for oce_core::OceError {
    fn from(err: ConfigError) -> Self {
        oce_core::OceError::Infrastructure(err.to_string())
    }
}

// ---------------------------------------------------------------------------
// 字段解析器（返回 pydantic 风格的错误文案，便于热改直接复用为 msg）
// ---------------------------------------------------------------------------

type Parsed<T> = Result<T, String>;

pub(crate) fn parse_bool(raw: &str) -> Parsed<bool> {
    // pydantic 词表（大小写不敏感）。
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "t" | "yes" | "y" | "on" => Ok(true),
        "0" | "false" | "f" | "no" | "n" | "off" => Ok(false),
        _ => Err("Input should be a valid boolean, unable to interpret input".into()),
    }
}

fn parse_i128(raw: &str) -> Parsed<i128> {
    let s = raw.trim();
    if let Ok(v) = s.parse::<i128>() {
        return Ok(v);
    }
    // pydantic 允许整数值的浮点串（"30.0"），其余报错。
    match s.parse::<f64>() {
        Ok(f) if f.is_finite() && f.fract() == 0.0 => Ok(f as i128),
        _ => Err("Input should be a valid integer, unable to parse string as an integer".into()),
    }
}

/// 整数字段：`ge` 下界、可选 `le` 上界。
pub(crate) fn int<T: TryFrom<i128>>(ge: i128, le: Option<i128>) -> impl Fn(&str) -> Parsed<T> {
    move |raw| {
        let v = parse_i128(raw)?;
        if v < ge {
            return Err(format!("Input should be greater than or equal to {ge}"));
        }
        if let Some(le) = le {
            if v > le {
                return Err(format!("Input should be less than or equal to {le}"));
            }
        }
        T::try_from(v).map_err(|_| "Input is out of range for this field".to_string())
    }
}

/// 浮点边界：包含 / 不包含。
#[derive(Clone, Copy)]
pub(crate) enum Bound {
    Ge(f64),
    Gt(f64),
}

pub(crate) fn float(lower: Bound, le: Option<f64>) -> impl Fn(&str) -> Parsed<f64> {
    move |raw| {
        let v: f64 = raw.trim().parse().map_err(|_| {
            "Input should be a valid number, unable to parse string as a number".to_string()
        })?;
        if !v.is_finite() {
            return Err("Input should be a finite number".into());
        }
        match lower {
            Bound::Ge(b) if v < b => {
                return Err(format!("Input should be greater than or equal to {b}"));
            }
            Bound::Gt(b) if v <= b => {
                return Err(format!("Input should be greater than {b}"));
            }
            _ => {}
        }
        if let Some(le) = le {
            if v > le {
                return Err(format!("Input should be less than or equal to {le}"));
            }
        }
        Ok(v)
    }
}

pub(crate) fn boolean(raw: &str) -> Parsed<bool> {
    parse_bool(raw)
}

pub(crate) fn string(raw: &str) -> Parsed<String> {
    Ok(raw.to_string())
}

/// 取值受限的字符串字段（大小写不敏感、去首尾空白，存小写）；错误文案同 pydantic `Literal`。
pub(crate) fn choice(options: &'static [&'static str]) -> impl Fn(&str) -> Parsed<String> {
    move |raw| {
        let value = raw.trim().to_ascii_lowercase();
        if options.contains(&value.as_str()) {
            return Ok(value);
        }
        let quoted: Vec<String> = options.iter().map(|o| format!("'{o}'")).collect();
        let listed = match quoted.split_last() {
            Some((last, rest)) if !rest.is_empty() => format!("{} or {last}", rest.join(", ")),
            _ => quoted.concat(),
        };
        Err(format!("Input should be {listed}"))
    }
}

/// `str | None` 字段：空串视为未设置（Python 会得到空串，下游同样当作无值处理）。
pub(crate) fn opt_string(raw: &str) -> Parsed<Option<String>> {
    Ok(if raw.is_empty() {
        None
    } else {
        Some(raw.to_string())
    })
}

/// 一个配置组：由宏同时生成字段名清单与按名赋值，避免二者漂移。
pub(crate) trait Group {
    const PREFIX: &'static str;
    const FIELDS: &'static [&'static str];
    /// 字段不存在返回 `None`；存在则解析 `raw` 并写入。
    fn set_field(&mut self, name: &str, raw: &str) -> Option<Parsed<()>>;
}

macro_rules! group {
    ($ty:ty, $prefix:expr, { $( $name:ident : $parser:expr ),* $(,)? }) => {
        impl Group for $ty {
            const PREFIX: &'static str = $prefix;
            const FIELDS: &'static [&'static str] = &[ $( stringify!($name) ),* ];
            fn set_field(&mut self, name: &str, raw: &str) -> Option<Parsed<()>> {
                $(
                    if name == stringify!($name) {
                        return Some(($parser)(raw).map(|v| self.$name = v));
                    }
                )*
                None
            }
        }
    };
}

group!(DatabaseSettings, "DB_", {
    url: string,
    pool_size: int(1, Some(100)),
    max_overflow: int(0, Some(100)),
    echo: boolean,
});

group!(MilvusSettings, "MILVUS_", {
    endpoint: string,
    token: opt_string,
    collection_name: string,
    path_collection_name: string,
    dense_dim: int(1, None),
    dense_index_type: string,
    dense_metric_type: string,
    hnsw_m: int(4, Some(64)),
    hnsw_ef_construction: int(8, Some(512)),
    hnsw_ef_search: int(8, Some(2048)),
});

group!(EmbeddingSettings, "EMBED_", {
    enabled: boolean,
    endpoint: string,
    api_key: opt_string,
    model: string,
    dimensions: int(1, None),
    max_batch_size: int(1, Some(256)),
    max_batch_chars: int(1, None),
    max_input_chars: int(1, None),
    input_overlap_chars: int(0, None),
    max_concurrency: int(1, Some(32)),
    timeout_seconds: float(Bound::Gt(0.0), None),
    proxy: opt_string,
    query_instruction: string,
    query_input_type: string,
    document_input_type: string,
    tpm_limit: int(0, None),
    tpm_burst_tokens: int(0, None),
    tpm_optimistic_start: boolean,
    sync_group_concurrency: int(1, Some(16)),
    chunk_batch_size: int(1, Some(1024)),
    query_hedge_ms: int(0, Some(60_000)),
    query_deadline_ms: int(0, Some(600_000)),
});

group!(RerankSettings, "RERANK_", {
    enabled: boolean,
    endpoint: string,
    api_key: opt_string,
    model: string,
    top_n: int(1, Some(100)),
    min_score: float(Bound::Ge(0.0), Some(1.0)),
    min_keep: int(0, Some(50)),
    score_precision: int(0, Some(6)),
    cache_size: int(0, Some(100_000)),
    cache_ttl_seconds: float(Bound::Ge(0.0), None),
    split_targets: boolean,
    split_reserve: int(0, Some(10)),
    timeout_seconds: float(Bound::Gt(0.0), None),
    instruct: opt_string,
    deadline_ms: int(0, Some(600_000)),
    input_mode: choice(&["chars", "evidence"]),
    input_char_budget: int(1_000, Some(1_000_000)),
    input_token_budget: int(256, Some(1_000_000)),
    input_min_doc_tokens: int(16, Some(32_768)),
    input_max_doc_tokens: int(32, Some(32_768)),
    input_window_lines: int(0, Some(50)),
    input_fallback: choice(&["head", "head_tail", "prefix"]),
});

group!(LLMSettings, "LLM_", {
    rerank_enabled: boolean,
    model: string,
    api_key: string,
    base_url: string,
    proxy: opt_string,
    max_candidates: int(10, Some(100)),
    output_top_k: int(1, Some(50)),
    snippet_chars: int(200, Some(4000)),
    tpm_limit: int(0, None),
});

group!(ChunkingSettings, "CHUNK_", {
    recursive_size: int(1, None),
    recursive_overlap: int(0, None),
    ast_max_size: int(1, None),
    ast_overlap: int(0, None),
    scope_enabled: boolean,
});

group!(RetrievalSettings, "RETRIEVAL_", {
    default_top_k: int(1, Some(200)),
    vector_threshold: float(Bound::Ge(0.0), Some(1.0)),
    final_select_k: int(1, Some(50)),
    rrf_k: int(1, None),
    confidence_floor: float(Bound::Ge(0.0), Some(1.0)),
    exact_max_scope_blobs: int(0, None),
    exact_timeout_seconds: float(Bound::Gt(0.0), None),
    exact_large_scope_blobs: int(0, None),
    exact_large_scope_max_hits: int(1, Some(30)),
    exact_large_scope_max_definitions: int(1, Some(1000)),
    exact_large_scope_weight: float(Bound::Ge(0.0), Some(4.0)),
    query_decomposition_enabled: boolean,
    query_max_queries: int(1, Some(8)),
    query_min_facet_chars: int(1, None),
    query_facet_weight: float(Bound::Gt(0.0), Some(1.0)),
    per_query_top_k: int(1, Some(100)),
    max_chunks_per_path: int(1, Some(20)),
    max_context_chars: int(1, None),
    overlap_threshold: float(Bound::Ge(0.0), Some(1.0)),
    query_rewrite_enabled: boolean,
    query_rewrite_model: string,
    query_rewrite_num: int(1, Some(5)),
    query_rewrite_mode: string,
    path_index_enabled: boolean,
    path_boost_weight: float(Bound::Ge(0.0), Some(2.0)),
    lexical_enabled: boolean,
    lexical_weight: float(Bound::Ge(0.0), Some(4.0)),
    lexical_top_k: int(1, Some(200)),
    ident_enabled: boolean,
    ident_weight: float(Bound::Ge(0.0), Some(4.0)),
    ident_top_k: int(1, Some(100)),
    ident_max_per_path: int(1, Some(20)),
    ident_timeout_seconds: float(Bound::Gt(0.0), None),
    ident_ready_wait_seconds: float(Bound::Ge(0.0), None),
    intent_classification_enabled: boolean,
    intent_provider_enabled: boolean,
    intent_provider_base_url: string,
    intent_provider_api_key: string,
    intent_provider_model: string,
    intent_provider_timeout_seconds: float(Bound::Ge(0.1), Some(30.0)),
    intent_provider_min_confidence: float(Bound::Ge(0.0), Some(1.0)),
    intent_provider_cache_size: int(0, Some(65536)),
});

group!(RedisSettings, "REDIS_", {
    url: string,
    queue_name: string,
});

group!(WorkerSettings, "WORKER_", {
    enabled: boolean,
    concurrency: int(1, Some(32)),
    max_retries: int(1, Some(10)),
});

group!(LogSettings, "LOG_", {
    file_enabled: boolean,
    file_path: opt_string,
    rotation: string,
    retention: string,
    format_json: boolean,
    level: string,
});

group!(MonitoringSettings, "MONITORING_", {
    enabled: boolean,
    flush_interval_seconds: float(Bound::Gt(0.0), None),
    flush_max_buffer: int(1, None),
    resource_sample_interval_seconds: float(Bound::Gt(0.0), None),
    retention_days: int(1, None),
    cleanup_interval_seconds: float(Bound::Gt(0.0), None),
    retrieval_audit_enabled: boolean,
    store_query_text: boolean,
});

group!(MemorySettings, "OCE_", {
    vector_quant_paths: boolean,
    sqlite_idle_release_secs: int(0, None),
});

group!(NetworkSettings, "OCE_", {
    http2: boolean,
    http_pool_idle_secs: int(1, Some(3600)),
    http_tcp_keepalive_secs: int(0, Some(7200)),
    http_connect_timeout_seconds: float(Bound::Ge(0.0), Some(600.0)),
    http2_keepalive_secs: int(0, Some(3600)),
    model_warmup: boolean,
    model_warmup_idle_secs: int(5, Some(3600)),
});

/// 把环境变量逐字段灌进一个配置组。
fn fill_group<G: Group>(group: &mut G, vars: &HashMap<String, String>) -> Result<(), ConfigError> {
    for field in G::FIELDS {
        let var = format!("{}{}", G::PREFIX, field.to_ascii_uppercase());
        if let Some(raw) = vars.get(&var) {
            if let Some(Err(message)) = group.set_field(field, raw) {
                return Err(ConfigError::Invalid { var, message });
            }
        }
    }
    Ok(())
}

/// 供热改复用：对一个配置组设置单个字段。
pub(crate) fn set_group_field<G: Group>(
    group: &mut G,
    name: &str,
    raw: &str,
) -> Option<Parsed<()>> {
    group.set_field(name, raw)
}

#[cfg(test)]
pub(crate) fn group_fields<G: Group>() -> &'static [&'static str] {
    G::FIELDS
}

// ---------------------------------------------------------------------------
// .env 读取
// ---------------------------------------------------------------------------

/// 读取单个 `.env` 文件；文件不存在返回空表。键统一转大写。
///
/// 解析错误只报告文件与行号：dotenvy 的 `LineParse` 文本含整行原文（可能是密钥），不能外泄。
pub(crate) fn read_dotenv_file(path: &Path) -> Result<HashMap<String, String>, ConfigError> {
    let mut out = HashMap::new();
    if !path.is_file() {
        return Ok(out);
    }
    let env_file_err = |message: String| ConfigError::EnvFile {
        path: path.display().to_string(),
        message,
    };
    let iter =
        dotenvy::from_path_iter(path).map_err(|e| env_file_err(sanitize_dotenv_error(&e, path)))?;
    for item in iter {
        let (k, v) = item.map_err(|e| env_file_err(sanitize_dotenv_error(&e, path)))?;
        out.insert(k.to_ascii_uppercase(), v);
    }
    Ok(out)
}

/// 生成不含配置原文的错误描述；`LineParse` 反查原文所在行号后丢弃原文。
fn sanitize_dotenv_error(err: &dotenvy::Error, path: &Path) -> String {
    match err {
        dotenvy::Error::LineParse(text, _) => {
            let line = std::fs::read_to_string(path).ok().and_then(|content| {
                content
                    .lines()
                    .position(|l| l.trim() == text.trim())
                    .map(|i| i + 1)
            });
            match line {
                Some(n) => format!("syntax error at line {n}"),
                None => "syntax error".to_string(),
            }
        }
        dotenvy::Error::Io(e) => format!("io error: {}", e.kind()),
        _ => "unreadable env file".to_string(),
    }
}

/// 进程环境变量名统一转大写（pydantic-settings 大小写不敏感）。
/// 同名冲突时已是大写的原始变量优先，保证结果与遍历顺序无关。
pub(crate) fn normalize_env_keys(env: HashMap<String, String>) -> HashMap<String, String> {
    let mut out: HashMap<String, String> = HashMap::with_capacity(env.len());
    let mut exact: Vec<(String, String)> = Vec::new();
    for (k, v) in env {
        let up = k.to_ascii_uppercase();
        if up == k {
            exact.push((up, v));
        } else {
            out.entry(up).or_insert(v);
        }
    }
    out.extend(exact);
    out
}

fn dotenv_disabled(process_env: &HashMap<String, String>) -> bool {
    process_env
        .get(DISABLE_DOTENV_ENV)
        .is_some_and(|v| parse_bool(v).unwrap_or(false))
}

/// 合并 CWD 的 `.env` / `.env.local` 与进程环境，进程环境优先。
pub(crate) fn collect_vars_from(
    process_env: HashMap<String, String>,
    dir: &Path,
) -> Result<HashMap<String, String>, ConfigError> {
    let process_env = normalize_env_keys(process_env);
    let mut vars = HashMap::new();
    if !dotenv_disabled(&process_env) {
        vars.extend(read_dotenv_file(&dir.join(".env"))?);
        vars.extend(read_dotenv_file(&dir.join(".env.local"))?);
    }
    vars.extend(process_env);
    Ok(vars)
}

impl Settings {
    /// 读进程环境变量 + CWD 下 `.env` / `.env.local`（进程环境优先；`.env.local` 覆盖 `.env`）。
    pub fn load() -> Result<Settings, ConfigError> {
        let cwd = std::env::current_dir().map_err(|e| ConfigError::EnvFile {
            path: ".".into(),
            message: e.to_string(),
        })?;
        let vars = collect_vars_from(std::env::vars().collect(), &cwd)?;
        Self::from_vars(&vars)
    }

    /// 从给定变量表构造（不读任何环境，便于测试）；键需为完整大写环境变量名。
    pub fn from_vars(vars: &HashMap<String, String>) -> Result<Settings, ConfigError> {
        let mut s = Settings::defaults();
        for (field, target) in [
            ("API_KEY", &mut s.api_key),
            ("ADMIN_API_KEY", &mut s.admin_api_key),
            ("CORS_ORIGINS", &mut s.cors_origins),
        ] {
            if let Some(v) = vars.get(field) {
                *target = v.clone();
            }
        }
        fill_group(&mut s.database, vars)?;
        fill_group(&mut s.milvus, vars)?;
        fill_group(&mut s.embedding, vars)?;
        fill_group(&mut s.rerank, vars)?;
        fill_group(&mut s.llm, vars)?;
        fill_group(&mut s.chunking, vars)?;
        fill_group(&mut s.retrieval, vars)?;
        fill_group(&mut s.redis, vars)?;
        fill_group(&mut s.worker, vars)?;
        fill_group(&mut s.log, vars)?;
        fill_group(&mut s.monitoring, vars)?;
        fill_group(&mut s.memory, vars)?;
        fill_group(&mut s.network, vars)?;
        s.validate()?;
        Ok(s)
    }

    /// 启动期硬校验：向量维度必须与 Milvus 一致；切块重叠必须小于块大小。
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.embedding.dimensions != self.milvus.dense_dim {
            return Err(ConfigError::Inconsistent(format!(
                "EMBED_DIMENSIONS must equal MILVUS_DENSE_DIM (got embed={}, milvus={})",
                self.embedding.dimensions, self.milvus.dense_dim
            )));
        }
        if self.chunking.recursive_overlap >= self.chunking.recursive_size {
            return Err(ConfigError::Inconsistent(format!(
                "CHUNK_RECURSIVE_OVERLAP must be < CHUNK_RECURSIVE_SIZE (got overlap={}, size={})",
                self.chunking.recursive_overlap, self.chunking.recursive_size
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn defaults_when_empty() {
        let s = Settings::from_vars(&HashMap::new()).unwrap();
        assert_eq!(s.api_key, "sk-opencontextengine");
        assert_eq!(s.retrieval.default_top_k, 30);
        assert_eq!(s.embedding.dimensions, 1024);
        assert_eq!(s.cors_origins, "https://oce-ai.github.io");
        assert!(s.worker.enabled);
        // RERANK_MIN_KEEP 默认关闭：无代码线索的问题结果不能因补足而变多。
        assert_eq!(s.rerank.min_keep, 0);
        // 结果确定性：分数取整 3 位 + 进程内缓存默认开启。
        assert_eq!(s.rerank.score_precision, 3);
        assert_eq!(s.rerank.cache_size, 512);
        assert_eq!(s.rerank.cache_ttl_seconds, 600.0);
        // 多目标问题按子问题重排默认开启，每个子问题保底前 3 名。
        assert!(s.rerank.split_targets);
        assert_eq!(s.rerank.split_reserve, 3);
        let s = Settings::from_vars(&vars(&[
            ("RERANK_SCORE_PRECISION", "2"),
            ("RERANK_CACHE_SIZE", "0"),
            ("RERANK_CACHE_TTL_SECONDS", "30"),
            ("RERANK_SPLIT_TARGETS", "false"),
            ("RERANK_SPLIT_RESERVE", "0"),
        ]))
        .unwrap();
        assert_eq!(s.rerank.score_precision, 2);
        assert_eq!(s.rerank.cache_size, 0);
        assert_eq!(s.rerank.cache_ttl_seconds, 30.0);
        assert!(!s.rerank.split_targets);
        assert_eq!(s.rerank.split_reserve, 0);
        let s = Settings::from_vars(&vars(&[
            ("RERANK_SPLIT_TARGETS", "on"),
            ("RERANK_SPLIT_RESERVE", "10"),
        ]))
        .unwrap();
        assert!(s.rerank.split_targets);
        assert_eq!(s.rerank.split_reserve, 10);
        for (var, raw) in [
            ("RERANK_SPLIT_RESERVE", "11"),
            ("RERANK_SPLIT_RESERVE", "-1"),
            ("RERANK_SPLIT_TARGETS", "maybe"),
        ] {
            let err = Settings::from_vars(&vars(&[(var, raw)])).unwrap_err();
            assert!(err.to_string().contains(var), "{var}={raw}: {err}");
        }
    }

    #[test]
    fn rerank_input_settings() {
        // 默认保持此前的行为：按 32000 字符预算裁剪。
        let s = Settings::from_vars(&HashMap::new()).unwrap();
        assert_eq!(s.rerank.input_mode, "chars");
        assert_eq!(s.rerank.input_char_budget, 32_000);
        assert_eq!(s.rerank.input_token_budget, 8_000);
        assert_eq!(
            (s.rerank.input_min_doc_tokens, s.rerank.input_max_doc_tokens),
            (64, 512)
        );
        assert_eq!(s.rerank.input_window_lines, 4);
        assert_eq!(s.rerank.input_fallback, "head");
        let s = Settings::from_vars(&vars(&[
            ("RERANK_INPUT_MODE", " Evidence "),
            ("RERANK_INPUT_CHAR_BUDGET", "24000"),
            ("RERANK_INPUT_TOKEN_BUDGET", "6000"),
            ("RERANK_INPUT_MIN_DOC_TOKENS", "96"),
            ("RERANK_INPUT_MAX_DOC_TOKENS", "256"),
            ("RERANK_INPUT_WINDOW_LINES", "0"),
            ("RERANK_INPUT_FALLBACK", "HEAD_TAIL"),
        ]))
        .unwrap();
        assert_eq!(s.rerank.input_mode, "evidence");
        assert_eq!(s.rerank.input_char_budget, 24_000);
        assert_eq!(s.rerank.input_token_budget, 6_000);
        assert_eq!(
            (s.rerank.input_min_doc_tokens, s.rerank.input_max_doc_tokens),
            (96, 256)
        );
        assert_eq!(s.rerank.input_window_lines, 0);
        assert_eq!(s.rerank.input_fallback, "head_tail");
        let s = Settings::from_vars(&vars(&[("RERANK_INPUT_FALLBACK", "prefix")])).unwrap();
        assert_eq!(s.rerank.input_fallback, "prefix");
        for (var, raw) in [
            ("RERANK_INPUT_MODE", "tokens"),
            ("RERANK_INPUT_FALLBACK", "tail"),
            ("RERANK_INPUT_TOKEN_BUDGET", "100"),
            ("RERANK_INPUT_MIN_DOC_TOKENS", "8"),
            ("RERANK_INPUT_WINDOW_LINES", "51"),
        ] {
            let err = Settings::from_vars(&vars(&[(var, raw)])).unwrap_err();
            assert!(err.to_string().contains(var), "{var}={raw}: {err}");
        }
        let err = Settings::from_vars(&vars(&[("RERANK_INPUT_MODE", "x")])).unwrap_err();
        assert!(
            err.to_string()
                .contains("Input should be 'chars' or 'evidence'"),
            "{err}"
        );
        let err = Settings::from_vars(&vars(&[("RERANK_INPUT_FALLBACK", "x")])).unwrap_err();
        assert!(
            err.to_string()
                .contains("Input should be 'head', 'head_tail' or 'prefix'"),
            "{err}"
        );
    }

    #[test]
    fn env_overrides() {
        let s = Settings::from_vars(&vars(&[
            ("API_KEY", "k"),
            ("ADMIN_API_KEY", "adm"),
            ("DB_URL", "sqlite+aiosqlite:///x.db"),
            ("RETRIEVAL_DEFAULT_TOP_K", "50"),
            ("RETRIEVAL_VECTOR_THRESHOLD", "0.25"),
            ("RERANK_TOP_N", "20"),
            ("EMBED_API_KEY", "ek"),
            ("MONITORING_RETENTION_DAYS", "7"),
            ("LOG_LEVEL", "DEBUG"),
            ("MILVUS_TOKEN", "tok"),
        ]))
        .unwrap();
        assert_eq!(s.api_key, "k");
        assert_eq!(s.effective_admin_key(), "adm");
        assert_eq!(s.database.url, "sqlite+aiosqlite:///x.db");
        assert_eq!(s.retrieval.default_top_k, 50);
        assert_eq!(s.retrieval.vector_threshold, 0.25);
        assert_eq!(s.rerank.top_n, 20);
        assert_eq!(s.embedding.api_key.as_deref(), Some("ek"));
        assert_eq!(s.monitoring.retention_days, 7);
        assert_eq!(s.log.level, "DEBUG");
        assert_eq!(s.milvus.token.as_deref(), Some("tok"));
    }

    #[test]
    fn bool_parsing() {
        for t in ["true", "TRUE", "1", "yes", "On", "t", "Y"] {
            let s =
                Settings::from_vars(&vars(&[("WORKER_ENABLED", "x"), ("LLM_RERANK_ENABLED", t)]));
            // WORKER_ENABLED=x 非法
            assert!(s.is_err());
            let s = Settings::from_vars(&vars(&[("LLM_RERANK_ENABLED", t)])).unwrap();
            assert!(s.llm.rerank_enabled, "{t}");
        }
        for f in ["false", "False", "0", "no", "OFF", "f", "N"] {
            let s = Settings::from_vars(&vars(&[("WORKER_ENABLED", f)])).unwrap();
            assert!(!s.worker.enabled, "{f}");
        }
    }

    #[test]
    fn range_errors_name_the_variable() {
        let cases = [
            ("RETRIEVAL_DEFAULT_TOP_K", "0"),
            ("RETRIEVAL_DEFAULT_TOP_K", "201"),
            ("RETRIEVAL_DEFAULT_TOP_K", "abc"),
            ("RETRIEVAL_QUERY_FACET_WEIGHT", "0"),
            ("RETRIEVAL_INTENT_PROVIDER_TIMEOUT_SECONDS", "0.05"),
            ("RERANK_MIN_SCORE", "1.5"),
            ("EMBED_TIMEOUT_SECONDS", "0"),
            ("MILVUS_HNSW_M", "3"),
            ("WORKER_CONCURRENCY", "33"),
            ("LLM_SNIPPET_CHARS", "100"),
        ];
        for (var, val) in cases {
            let err = Settings::from_vars(&vars(&[(var, val)])).unwrap_err();
            assert!(err.to_string().contains(var), "{var}={val}: {err}");
        }
    }

    /// 大检索范围的受限 exact 默认关闭；四个开关都能从环境变量读，越界时报出变量名。
    #[test]
    fn exact_large_scope_settings_default_off_and_parse() {
        let s = Settings::from_vars(&vars(&[])).unwrap();
        assert_eq!(s.retrieval.exact_max_scope_blobs, 2_000);
        assert_eq!(s.retrieval.exact_large_scope_blobs, 0);
        assert_eq!(s.retrieval.exact_large_scope_max_hits, 5);
        assert_eq!(s.retrieval.exact_large_scope_max_definitions, 8);
        assert_eq!(s.retrieval.exact_large_scope_weight, 1.0);
        let s = Settings::from_vars(&vars(&[
            ("RETRIEVAL_EXACT_LARGE_SCOPE_BLOBS", "20000"),
            ("RETRIEVAL_EXACT_LARGE_SCOPE_MAX_HITS", "3"),
            ("RETRIEVAL_EXACT_LARGE_SCOPE_MAX_DEFINITIONS", "12"),
            ("RETRIEVAL_EXACT_LARGE_SCOPE_WEIGHT", "0.5"),
        ]))
        .unwrap();
        assert_eq!(s.retrieval.exact_large_scope_blobs, 20_000);
        assert_eq!(s.retrieval.exact_large_scope_max_hits, 3);
        assert_eq!(s.retrieval.exact_large_scope_max_definitions, 12);
        assert_eq!(s.retrieval.exact_large_scope_weight, 0.5);
        for (var, raw) in [
            ("RETRIEVAL_EXACT_LARGE_SCOPE_BLOBS", "-1"),
            ("RETRIEVAL_EXACT_LARGE_SCOPE_MAX_HITS", "0"),
            ("RETRIEVAL_EXACT_LARGE_SCOPE_MAX_HITS", "31"),
            ("RETRIEVAL_EXACT_LARGE_SCOPE_MAX_DEFINITIONS", "0"),
            ("RETRIEVAL_EXACT_LARGE_SCOPE_WEIGHT", "-0.1"),
            ("RETRIEVAL_EXACT_LARGE_SCOPE_WEIGHT", "4.5"),
        ] {
            let err = Settings::from_vars(&vars(&[(var, raw)])).unwrap_err();
            assert!(err.to_string().contains(var), "{var}={raw}: {err}");
        }
    }

    #[test]
    fn embed_tpm_settings_default_off_and_parse() {
        let s = Settings::from_vars(&vars(&[])).unwrap();
        assert_eq!(s.embedding.tpm_limit, 0);
        assert_eq!(s.embedding.tpm_burst_tokens, 0);
        assert!(!s.embedding.tpm_optimistic_start);
        let s = Settings::from_vars(&vars(&[
            ("EMBED_TPM_LIMIT", "1200000"),
            ("EMBED_TPM_BURST_TOKENS", "200000"),
            ("EMBED_TPM_OPTIMISTIC_START", "true"),
        ]))
        .unwrap();
        assert_eq!(s.embedding.tpm_limit, 1_200_000);
        assert_eq!(s.embedding.tpm_burst_tokens, 200_000);
        assert!(s.embedding.tpm_optimistic_start);
        assert!(Settings::from_vars(&vars(&[("EMBED_TPM_LIMIT", "-1")])).is_err());
    }

    #[test]
    fn embed_chunk_batch_size_default_and_range() {
        let s = Settings::from_vars(&vars(&[])).unwrap();
        assert_eq!(s.embedding.chunk_batch_size, 64);
        let s = Settings::from_vars(&vars(&[("EMBED_CHUNK_BATCH_SIZE", "100")])).unwrap();
        assert_eq!(s.embedding.chunk_batch_size, 100);
        for raw in ["0", "1025", "x"] {
            let err = Settings::from_vars(&vars(&[("EMBED_CHUNK_BATCH_SIZE", raw)])).unwrap_err();
            assert!(
                err.to_string().contains("EMBED_CHUNK_BATCH_SIZE"),
                "{raw}: {err}"
            );
        }
    }

    #[test]
    fn embed_sync_group_concurrency_default_and_range() {
        let s = Settings::from_vars(&vars(&[])).unwrap();
        assert_eq!(s.embedding.sync_group_concurrency, 2);
        let s = Settings::from_vars(&vars(&[("EMBED_SYNC_GROUP_CONCURRENCY", "3")])).unwrap();
        assert_eq!(s.embedding.sync_group_concurrency, 3);
        for raw in ["0", "17", "x"] {
            let err =
                Settings::from_vars(&vars(&[("EMBED_SYNC_GROUP_CONCURRENCY", raw)])).unwrap_err();
            assert!(
                err.to_string().contains("EMBED_SYNC_GROUP_CONCURRENCY"),
                "{raw}: {err}"
            );
        }
    }

    #[test]
    fn memory_switches_default_and_parse() {
        let s = Settings::from_vars(&vars(&[])).unwrap();
        assert!(s.memory.vector_quant_paths);
        assert_eq!(s.memory.sqlite_idle_release_secs, 30);
        assert_eq!(
            s.memory.sqlite_idle_release(),
            Some(std::time::Duration::from_secs(30))
        );
        let s = Settings::from_vars(&vars(&[
            ("OCE_VECTOR_QUANT_PATHS", "off"),
            ("OCE_SQLITE_IDLE_RELEASE_SECS", "0"),
        ]))
        .unwrap();
        assert!(!s.memory.vector_quant_paths);
        assert_eq!(s.memory.sqlite_idle_release(), None);
        let s = Settings::from_vars(&vars(&[("OCE_SQLITE_IDLE_RELEASE_SECS", "5")])).unwrap();
        assert_eq!(
            s.memory.sqlite_idle_release(),
            Some(std::time::Duration::from_secs(5))
        );
        for (var, raw) in [
            ("OCE_VECTOR_QUANT_PATHS", "maybe"),
            ("OCE_SQLITE_IDLE_RELEASE_SECS", "-1"),
            ("OCE_SQLITE_IDLE_RELEASE_SECS", "x"),
        ] {
            let err = Settings::from_vars(&vars(&[(var, raw)])).unwrap_err();
            assert!(err.to_string().contains(var), "{var}={raw}: {err}");
        }
    }

    #[test]
    fn query_hedge_defaults_off_and_parses() {
        let s = Settings::from_vars(&vars(&[])).unwrap();
        assert_eq!(s.embedding.query_hedge_ms, 0, "对冲默认关闭");
        let s = Settings::from_vars(&vars(&[("EMBED_QUERY_HEDGE_MS", "250")])).unwrap();
        assert_eq!(s.embedding.query_hedge_ms, 250);
        for raw in ["-1", "60001", "x"] {
            let err = Settings::from_vars(&vars(&[("EMBED_QUERY_HEDGE_MS", raw)])).unwrap_err();
            assert!(
                err.to_string().contains("EMBED_QUERY_HEDGE_MS"),
                "{raw}: {err}"
            );
        }
    }

    #[test]
    fn query_deadlines_default_off_and_parse() {
        let s = Settings::from_vars(&vars(&[])).unwrap();
        assert_eq!(
            (s.embedding.query_deadline_ms, s.rerank.deadline_ms),
            (0, 0)
        );
        let s = Settings::from_vars(&vars(&[
            ("EMBED_QUERY_DEADLINE_MS", "1200"),
            ("RERANK_DEADLINE_MS", "2000"),
        ]))
        .unwrap();
        assert_eq!(
            (s.embedding.query_deadline_ms, s.rerank.deadline_ms),
            (1200, 2000)
        );
        for (var, raw) in [
            ("EMBED_QUERY_DEADLINE_MS", "-1"),
            ("RERANK_DEADLINE_MS", "600001"),
        ] {
            let err = Settings::from_vars(&vars(&[(var, raw)])).unwrap_err();
            assert!(err.to_string().contains(var), "{var}={raw}: {err}");
        }
    }

    #[test]
    fn network_switches_default_and_parse() {
        let s = Settings::from_vars(&vars(&[])).unwrap();
        assert!(!s.network.http2, "默认只协商 HTTP/1.1");
        assert_eq!(s.network.http_pool_idle_secs, 90);
        assert_eq!(s.network.http_tcp_keepalive_secs, 15);
        assert_eq!(s.network.http_connect_timeout_seconds, 10.0);
        assert_eq!(s.network.http2_keepalive_secs, 0);
        assert!(!s.network.model_warmup, "预热默认关闭");
        assert_eq!(s.network.model_warmup_idle_secs, 45);
        let s = Settings::from_vars(&vars(&[
            ("OCE_HTTP2", "on"),
            ("OCE_HTTP_POOL_IDLE_SECS", "300"),
            ("OCE_HTTP_TCP_KEEPALIVE_SECS", "0"),
            ("OCE_HTTP_CONNECT_TIMEOUT_SECONDS", "2.5"),
            ("OCE_HTTP2_KEEPALIVE_SECS", "30"),
            ("OCE_MODEL_WARMUP", "true"),
            ("OCE_MODEL_WARMUP_IDLE_SECS", "20"),
        ]))
        .unwrap();
        assert!(s.network.http2);
        assert_eq!(s.network.http_pool_idle_secs, 300);
        assert_eq!(s.network.http_tcp_keepalive_secs, 0);
        assert_eq!(s.network.http_connect_timeout_seconds, 2.5);
        assert_eq!(s.network.http2_keepalive_secs, 30);
        assert!(s.network.model_warmup);
        assert_eq!(s.network.model_warmup_idle_secs, 20);
        for (var, raw) in [
            ("OCE_HTTP2", "maybe"),
            ("OCE_HTTP_POOL_IDLE_SECS", "0"),
            ("OCE_HTTP_CONNECT_TIMEOUT_SECONDS", "-1"),
            ("OCE_MODEL_WARMUP", "x"),
            ("OCE_MODEL_WARMUP_IDLE_SECS", "4"),
        ] {
            let err = Settings::from_vars(&vars(&[(var, raw)])).unwrap_err();
            assert!(err.to_string().contains(var), "{var}={raw}: {err}");
        }
    }

    #[test]
    fn dimension_mismatch_rejected() {
        let err = Settings::from_vars(&vars(&[("EMBED_DIMENSIONS", "768")])).unwrap_err();
        assert!(matches!(err, ConfigError::Inconsistent(_)));
        assert!(err.to_string().contains("MILVUS_DENSE_DIM"));
        let ok = Settings::from_vars(&vars(&[
            ("EMBED_DIMENSIONS", "768"),
            ("MILVUS_DENSE_DIM", "768"),
        ]));
        assert!(ok.is_ok());
    }

    #[test]
    fn chunk_overlap_must_be_smaller() {
        let err = Settings::from_vars(&vars(&[
            ("CHUNK_RECURSIVE_SIZE", "100"),
            ("CHUNK_RECURSIVE_OVERLAP", "100"),
        ]))
        .unwrap_err();
        assert!(err.to_string().contains("CHUNK_RECURSIVE_OVERLAP"));
    }

    #[test]
    fn dotenv_priority_and_disable() {
        let dir = std::env::temp_dir().join(format!("oce-config-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(".env"),
            "API_KEY=from_env\nREDIS_QUEUE_NAME=q_env\nLOG_LEVEL=WARNING\n",
        )
        .unwrap();
        std::fs::write(
            dir.join(".env.local"),
            "API_KEY=from_local\nLOG_LEVEL=ERROR\n",
        )
        .unwrap();

        let merged = collect_vars_from(vars(&[("LOG_LEVEL", "DEBUG")]), &dir).unwrap();
        let s = Settings::from_vars(&merged).unwrap();
        assert_eq!(s.api_key, "from_local"); // .env.local 覆盖 .env
        assert_eq!(s.redis.queue_name, "q_env");
        assert_eq!(s.log.level, "DEBUG"); // 进程环境优先

        let merged = collect_vars_from(vars(&[(DISABLE_DOTENV_ENV, "1")]), &dir).unwrap();
        let s = Settings::from_vars(&merged).unwrap();
        assert_eq!(s.api_key, "sk-opencontextengine");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn process_env_keys_are_case_insensitive() {
        let merged = collect_vars_from(
            vars(&[("api_key", "lower"), ("Admin_Api_Key", "adm")]),
            Path::new("/nonexistent-oce-dir"),
        )
        .unwrap();
        let s = Settings::from_vars(&merged).unwrap();
        assert_eq!(s.api_key, "lower");
        assert_eq!(s.admin_api_key, "adm");
        // 真实环境（即便小写）仍高于 dotenv。
        let dir = std::env::temp_dir().join(format!("oce-config-case-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(".env"), "API_KEY=file\n").unwrap();
        let merged = collect_vars_from(vars(&[("api_key", "proc")]), &dir).unwrap();
        assert_eq!(merged["API_KEY"], "proc");
        // 同时存在大写与小写时大写优先。
        let n = normalize_env_keys(vars(&[("api_key", "a"), ("API_KEY", "b")]));
        assert_eq!(n["API_KEY"], "b");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dotenv_parse_error_does_not_leak_line() {
        let dir = std::env::temp_dir().join(format!("oce-config-leak-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(".env");
        std::fs::write(&path, "LOG_LEVEL=INFO\nEMBED_API_KEY=\"sk-secret-value\n").unwrap();
        let err = read_dotenv_file(&path).unwrap_err().to_string();
        assert!(!err.contains("sk-secret"), "{err}");
        assert!(err.contains(".env") && err.contains("line 2"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
