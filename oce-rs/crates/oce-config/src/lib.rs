//! 配置加载：环境变量 / `.env` / 个人模式默认值、范围校验。

pub mod settings;

pub use settings::{
    ChunkingSettings, DatabaseSettings, EmbeddingSettings, LLMSettings, LogSettings,
    MilvusSettings, MonitoringSettings, RedisSettings, RerankSettings, RetrievalSettings,
    Settings, WorkerSettings,
};
