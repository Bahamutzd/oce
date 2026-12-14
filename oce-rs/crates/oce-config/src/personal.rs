//! 个人模式（对应 Python `cli.py` 的 `_local_defaults` / `_load_personal_env` / `_init`
//! 与 `env_template.render_env_template("personal")`）。

use std::collections::HashMap;
use std::path::Path;

use crate::loader::{ConfigError, collect_vars_from, read_dotenv_file};
use crate::settings::Settings;

/// 个人模式自动注入的默认值：SQLite + 嵌入式向量文件 + 关闭后台 worker。
pub fn personal_defaults(data_dir: &Path) -> Vec<(String, String)> {
    vec![
        (
            "DB_URL".into(),
            // 与 Python `(data_dir / "oce.db").as_posix()` 一致：URL 内统一正斜杠
            // （Windows 的 `C:\x\oce.db` → `C:/x/oce.db`）。
            format!(
                "sqlite+aiosqlite:///{}",
                data_dir.join("oce.db").to_string_lossy().replace('\\', "/")
            ),
        ),
        (
            "MILVUS_ENDPOINT".into(),
            data_dir
                .join("oce_vectors.db")
                .to_string_lossy()
                .into_owned(),
        ),
        ("WORKER_ENABLED".into(), "false".into()),
    ]
}

impl Settings {
    /// 个人模式加载。优先级（低到高）：CWD `.env`/`.env.local` < 个人默认值 < `<data_dir>/.env`
    /// < 进程环境 < `--env-file`（显式指定，覆盖进程环境；指定后不再读 `<data_dir>/.env`）。
    pub fn load_personal(
        data_dir: &Path,
        env_file: Option<&Path>,
    ) -> Result<Settings, ConfigError> {
        let cwd = std::env::current_dir().map_err(|e| ConfigError::EnvFile {
            path: ".".into(),
            message: e.to_string(),
        })?;
        Self::load_personal_from(std::env::vars().collect(), &cwd, data_dir, env_file)
    }

    pub(crate) fn load_personal_from(
        process_env: HashMap<String, String>,
        cwd: &Path,
        data_dir: &Path,
        env_file: Option<&Path>,
    ) -> Result<Settings, ConfigError> {
        let process_env = crate::loader::normalize_env_keys(process_env);
        // 与 Python 一致：CWD dotenv（pydantic 读取）< 个人默认值（os.environ.setdefault）
        // < <data_dir>/.env（override=False 先于 setdefault 注入）< 真实环境 < --env-file（override=True）。
        let mut vars: HashMap<String, String> = collect_vars_from(
            // 只借用其 dotenv 开关与文件读取逻辑，进程环境稍后单独叠加。
            process_env
                .get(crate::loader::DISABLE_DOTENV_ENV)
                .map(|v| {
                    HashMap::from([(crate::loader::DISABLE_DOTENV_ENV.to_string(), v.clone())])
                })
                .unwrap_or_default(),
            cwd,
        )?;
        vars.extend(personal_defaults(data_dir));
        // 指定 --env-file 时不再读取 <data_dir>/.env（Python `_load_personal_env` 直接返回）。
        if env_file.is_none() {
            vars.extend(read_dotenv_file(&data_dir.join(".env"))?);
        }
        vars.extend(process_env);
        if let Some(path) = env_file {
            if !path.is_file() {
                return Err(ConfigError::EnvFile {
                    path: path.display().to_string(),
                    message: "env file not found".into(),
                });
            }
            vars.extend(read_dotenv_file(path)?);
        }
        Settings::from_vars(&vars)
    }
}

/// `oce init` 写入 `<data_dir>/.env` 的内容：Tier 1 展开，其余常用项与高级项注释掉。
/// 个人模式的 DB / Milvus / Redis / worker 由启动时自动注入，故不出现在模板里。
pub fn render_env_template_personal() -> String {
    r#"# ==================== OpenContextEngine 个人模式配置 ====================
# 由 oce init 自动生成。展开的项填好即可启动，其余按需取消注释。
# 个人模式无需 PostgreSQL / Milvus 服务 / Redis：oce serve 自动注入 SQLite、
# 嵌入式向量文件路径并关闭后台 worker，故这些连接项不出现在此。

# ======================== API 与访问控制 ========================

# 数据面 Bearer key；个人模式用与客户端约定的固定值
API_KEY=sk-opencontextengine
# Admin 接口密钥；空则回落 API_KEY，一旦配置则 admin 接口只认此 key
# ADMIN_API_KEY=
# 允许访问 API 的浏览器来源，逗号分隔；默认放行官方 admin 面板，设为空则关闭 CORS
# CORS_ORIGINS=https://oce-ai.github.io

# ======================== 嵌入模型（必填） ========================

# 嵌入服务地址（OpenAI 兼容 /v1/embeddings）
# EMBED_ENDPOINT=http://127.0.0.1:8994/v1/embeddings
# 嵌入服务 API Key（必须配置，或通过 /admin/credentials 添加 embed 凭据）
EMBED_API_KEY=your_embedding_api_key_here
# 嵌入模型名
# EMBED_MODEL=f2llm-v2-0.6b
# 向量维度；必须与 MILVUS_DENSE_DIM 一致，改动需重建索引
# EMBED_DIMENSIONS=1024
# MILVUS_DENSE_DIM=1024
# 单请求文本数
# EMBED_MAX_BATCH_SIZE=32
# 请求超时秒数
# EMBED_TIMEOUT_SECONDS=60
# 可选 HTTP 代理
# EMBED_PROXY=

# ======================== 重排模型 ========================

# 是否启用重排模型
# RERANK_ENABLED=true
# RERANK_ENDPOINT=http://127.0.0.1:8994/v1/rerank
# 空值时复用 EMBED_API_KEY
# RERANK_API_KEY=
# RERANK_MODEL=jina-reranker-v3.5
# 重排返回数
# RERANK_TOP_N=10
# 最低重排分
# RERANK_MIN_SCORE=0.05
# 重排分数保留的小数位数（取整后再排序与比较最低重排分，消除远端模型分数的细微波动）
# RERANK_SCORE_PRECISION=3
# 重排结果进程内缓存条数与存活秒数（候选不变时同一问题结果逐位一致）；0 = 关闭
# RERANK_CACHE_SIZE=512
# RERANK_CACHE_TTL_SECONDS=600
# 多目标问题（如「SM4 和 BCrypt 的实现在哪里」）按子问题分别重排，每个片段取最高分
# RERANK_SPLIT_TARGETS=true
# 每个子问题保证进入结果的前几名；0 = 不保底
# RERANK_SPLIT_RESERVE=3
# 送给重排模型的文档裁剪方式：chars = 总字符预算均分、超长片段只留开头；
# evidence = 总 token 预算均分，超长片段保留路径行号、开头声明与问题线索命中处的上下文窗口
# RERANK_INPUT_MODE=chars
# chars 模式的总字符预算
# RERANK_INPUT_CHAR_BUDGET=32000
# evidence 模式的总 token 预算（粗估）与单个片段的 token 下限 / 上限
# RERANK_INPUT_TOKEN_BUDGET=8000
# RERANK_INPUT_MIN_DOC_TOKENS=64
# RERANK_INPUT_MAX_DOC_TOKENS=512
# evidence 模式命中行前后各保留的行数
# RERANK_INPUT_WINDOW_LINES=4
# evidence 模式片段里没有问题线索时：head = 跳过导入行后的开头；head_tail = 开头 + 结尾；prefix = 原样开头
# RERANK_INPUT_FALLBACK=head

# ======================== LLM（可选：语义重排 / 查询改写 / 意图判定） ========================

# 是否启用 LLM 语义重排
# LLM_RERANK_ENABLED=false
# LLM_BASE_URL=https://api.siliconflow.cn/v1
# LLM_API_KEY=your_llm_api_key_here
# LLM_MODEL=Qwen/Qwen2.5-7B-Instruct
# LLM API HTTP 代理
# LLM_PROXY=
# LLM 接口 TPM 上限，>0 时客户端排队，0 不限流
# LLM_TPM_LIMIT=0

# ======================== 检索（高级调优，均有默认值） ========================

# 向量召回条数
# RETRIEVAL_DEFAULT_TOP_K=30
# 最终返回条数
# RETRIEVAL_FINAL_SELECT_K=10
# 返回代码总字符预算（硬限制）
# RETRIEVAL_MAX_CONTEXT_CHARS=32000
# 单文件最多返回片段数
# RETRIEVAL_MAX_CHUNKS_PER_PATH=2
# 是否启用 LLM 查询改写（需配置 LLM_API_KEY）
# RETRIEVAL_QUERY_REWRITE_ENABLED=false
# 改写方式：expand（多角度改写）/ translate（非英文问题译成英文检索句，纯 ASCII 问题不调 LLM）
# RETRIEVAL_QUERY_REWRITE_MODE=expand
# 是否启用路径索引（文件名查询增强）
# RETRIEVAL_PATH_INDEX_ENABLED=true
# 允许调用外部意图判定源；无任何凭据时降级为纯规则
# RETRIEVAL_INTENT_PROVIDER_ENABLED=true

# ======================== 日志 ========================

# 日志级别（WARNING/INFO/DEBUG）
# LOG_LEVEL=INFO
# 是否写日志文件
# LOG_FILE_ENABLED=true
# 是否使用 JSON 格式（便于日志采集）
# LOG_FORMAT_JSON=false

# ======================== 监控 ========================

# 是否启用监控采集与落库
# MONITORING_ENABLED=true
# 监控数据保留天数
# MONITORING_RETENTION_DAYS=30
# 检索审计是否存储 query 原文（隐私敏感部署应关闭）
# MONITORING_STORE_QUERY_TEXT=true
"#
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("oce-personal-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn defaults_shape() {
        let d = personal_defaults(Path::new("/data/oce"));
        assert_eq!(
            d[0],
            (
                "DB_URL".into(),
                "sqlite+aiosqlite:////data/oce/oce.db".into()
            )
        );
        // 向量库文件是普通文件路径，保持平台原生分隔符。
        let vectors = Path::new("/data/oce").join("oce_vectors.db");
        assert_eq!(
            d[1],
            ("MILVUS_ENDPOINT".into(), vectors.display().to_string())
        );
        assert_eq!(d[2], ("WORKER_ENABLED".into(), "false".into()));
    }

    #[test]
    fn db_url_uses_forward_slashes_for_unix_and_windows_paths() {
        let unix = personal_defaults(Path::new("/data/oce"));
        assert_eq!(unix[0].1, "sqlite+aiosqlite:////data/oce/oce.db");
        // Windows 形式用字符串路径构造，不依赖当前平台。
        let win = personal_defaults(Path::new(r"C:\Users\x\.oce\data"));
        assert_eq!(win[0].1, "sqlite+aiosqlite:///C:/Users/x/.oce/data/oce.db");
    }

    #[test]
    fn template_is_loadable_and_expected_keys() {
        let t = render_env_template_personal();
        assert!(t.contains("API_KEY=sk-opencontextengine"));
        assert!(t.contains("EMBED_API_KEY="));
        // 把所有注释项取消注释后，整份模板必须能通过校验。
        let uncommented: HashMap<String, String> = t
            .lines()
            .map(|l| l.trim_start_matches("# "))
            .filter_map(|l| l.split_once('='))
            .filter(|(k, _)| k.chars().all(|c| c.is_ascii_uppercase() || c == '_'))
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .filter(|(_, v)| !v.is_empty())
            .collect();
        Settings::from_vars(&uncommented).unwrap();
    }

    #[test]
    fn personal_layers() {
        let data = tmp("data");
        let cwd = tmp("cwd");
        std::fs::write(
            cwd.join(".env"),
            "LOG_LEVEL=WARNING\nREDIS_QUEUE_NAME=cwdq\n",
        )
        .unwrap();
        std::fs::write(data.join(".env"), "API_KEY=file_key\nLOG_LEVEL=ERROR\n").unwrap();
        let env_file = data.join("explicit.env");
        std::fs::write(&env_file, "API_KEY=explicit\n").unwrap();

        let process: HashMap<String, String> =
            HashMap::from([("API_KEY".to_string(), "proc".to_string())]);
        let s = Settings::load_personal_from(process.clone(), &cwd, &data, None).unwrap();
        assert_eq!(s.api_key, "proc"); // 进程环境 > data_dir/.env
        assert_eq!(s.log.level, "ERROR"); // data_dir/.env > CWD .env
        assert_eq!(s.redis.queue_name, "cwdq");
        assert!(!s.worker.enabled);
        assert!(s.database.url.starts_with("sqlite+aiosqlite:///"));

        let s = Settings::load_personal_from(process, &cwd, &data, Some(&env_file)).unwrap();
        assert_eq!(s.api_key, "explicit"); // --env-file 覆盖进程环境

        let missing = data.join("nope.env");
        assert!(Settings::load_personal_from(HashMap::new(), &cwd, &data, Some(&missing)).is_err());
        let _ = std::fs::remove_dir_all(&data);
        let _ = std::fs::remove_dir_all(&cwd);
    }

    #[test]
    fn personal_defaults_beat_cwd_dotenv() {
        let data = tmp("pd-data");
        let cwd = tmp("pd-cwd");
        std::fs::write(
            cwd.join(".env"),
            "DB_URL=postgresql+asyncpg://x/y\nMILVUS_ENDPOINT=http://milvus:19530\nWORKER_ENABLED=true\n",
        )
        .unwrap();
        let s = Settings::load_personal_from(HashMap::new(), &cwd, &data, None).unwrap();
        assert!(s.database.url.starts_with("sqlite+aiosqlite:///"));
        assert_eq!(
            s.milvus.endpoint,
            data.join("oce_vectors.db").to_string_lossy()
        );
        assert!(!s.worker.enabled);
        // 个人 .env 与真实环境（小写名）仍可覆盖默认值。
        std::fs::write(data.join(".env"), "WORKER_ENABLED=true\n").unwrap();
        let s = Settings::load_personal_from(
            HashMap::from([("db_url".to_string(), "sqlite+aiosqlite:///z.db".to_string())]),
            &cwd,
            &data,
            None,
        )
        .unwrap();
        assert!(s.worker.enabled);
        assert_eq!(s.database.url, "sqlite+aiosqlite:///z.db");
        let _ = std::fs::remove_dir_all(&data);
        let _ = std::fs::remove_dir_all(&cwd);
    }

    #[test]
    fn env_file_skips_data_dir_dotenv() {
        let data = tmp("ef-data");
        let cwd = tmp("ef-cwd");
        // 默认文件既有旧值又有语法错误：指定 --env-file 后都不应生效。
        std::fs::write(data.join(".env"), "API_KEY=old\nBROKEN=\"unterminated\n").unwrap();
        let ef = data.join("x.env");
        std::fs::write(&ef, "LOG_LEVEL=DEBUG\n").unwrap();
        let s = Settings::load_personal_from(HashMap::new(), &cwd, &data, Some(&ef)).unwrap();
        assert_eq!(s.api_key, "sk-opencontextengine");
        assert_eq!(s.log.level, "DEBUG");
        let _ = std::fs::remove_dir_all(&data);
        let _ = std::fs::remove_dir_all(&cwd);
    }

    /// 内存开关写在个人模式 `.env` 或 `--env-file` 里同样生效（原先由各 crate 直接读进程环境，文件里的值被忽略）。
    #[test]
    fn memory_switches_from_env_files() {
        let data = tmp("mem-data");
        let cwd = tmp("mem-cwd");
        std::fs::write(
            data.join(".env"),
            "OCE_VECTOR_QUANT_PATHS=off\nOCE_SQLITE_IDLE_RELEASE_SECS=0\n",
        )
        .unwrap();
        let s = Settings::load_personal_from(HashMap::new(), &cwd, &data, None).unwrap();
        assert!(!s.memory.vector_quant_paths);
        assert_eq!(s.memory.sqlite_idle_release(), None);
        let ef = data.join("x.env");
        std::fs::write(&ef, "OCE_SQLITE_IDLE_RELEASE_SECS=7\n").unwrap();
        let s = Settings::load_personal_from(HashMap::new(), &cwd, &data, Some(&ef)).unwrap();
        assert!(s.memory.vector_quant_paths, "--env-file 不读 data_dir/.env");
        assert_eq!(s.memory.sqlite_idle_release_secs, 7);
        let _ = std::fs::remove_dir_all(&data);
        let _ = std::fs::remove_dir_all(&cwd);
    }
}
