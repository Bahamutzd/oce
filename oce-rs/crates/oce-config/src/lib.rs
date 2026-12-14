//! 配置加载：环境变量 / `.env` / 个人模式默认值、范围校验、L0 热改。

pub mod hot;
pub mod loader;
pub mod personal;
pub mod settings;

pub use hot::{
    HOT_FLAG_FIELDS, HOT_MILVUS_FIELDS, HOT_RERANK_FIELDS, HOT_RETRIEVAL_FIELDS, HotConfigError,
    apply_hot_patch, effective_snapshot,
};
pub use loader::{ConfigError, DISABLE_DOTENV_ENV};
pub use personal::{personal_defaults, render_env_template_personal};
pub use settings::{
    ChunkingSettings, DatabaseSettings, EmbeddingSettings, GcSettings, LLMSettings, LogSettings,
    MaintenanceSettings, MemorySettings, MilvusSettings, MonitoringSettings, NetworkSettings,
    RedisSettings,
    RerankSettings, RetrievalSettings, Settings, WorkerSettings,
};
