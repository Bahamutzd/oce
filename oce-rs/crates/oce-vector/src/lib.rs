//! 向量索引：Milvus REST v2（服务模式）与嵌入式 SQLite 向量（个人模式，替代 Milvus Lite）。
//!
//! 对应 Python `infrastructure/milvus3`。两种后端都同时实现
//! `SearchStore` / `VectorIndex` / `PathSearchStore`，由 [`open_vector_backend`] 按配置选择。

mod content_state;
mod embedded;
mod kernel;
mod milvus;
mod scan_queue;
mod table;

use std::path::PathBuf;
use std::sync::Arc;

use oce_config::MilvusSettings;
use oce_core::OceResult;
use oce_core::ports::{PathSearchStore, SearchStore, VectorIndex};

pub use content_state::{
    VectorDowngradeCheck, inspect_for_downgrade, read_content_state, verify_vector_matches_meta,
};
pub use embedded::{ContentOptions, EmbeddedVectorStore, VacuumGate};
pub use milvus::MilvusRestStore;

/// 一个后端同时提供的三个端口。
#[derive(Clone)]
pub struct VectorBackend {
    pub search: Arc<dyn SearchStore>,
    pub index: Arc<dyn VectorIndex>,
    pub paths: Arc<dyn PathSearchStore>,
    /// 嵌入式后端的具体句柄（拉起 / 停止正文迁移等生命周期操作用）；Milvus 为 `None`。
    pub embedded: Option<Arc<EmbeddedVectorStore>>,
}

/// `settings.is_remote()` 走 Milvus REST（并确保集合就绪）；否则 `endpoint` 视为本地文件路径走嵌入式。
/// `quant_paths`：嵌入式向量库的路径表是否维护 int8 粗排副本（配置 `OCE_VECTOR_QUANT_PATHS`，Milvus 不适用）。
pub async fn open_vector_backend(
    settings: &MilvusSettings,
    quant_paths: bool,
) -> OceResult<VectorBackend> {
    open_vector_backend_with(settings, quant_paths, ContentOptions::default()).await
}

/// 同 [`open_vector_backend`]，另指定嵌入式向量库 chunk 正文的存放方式（装配层传入：元数据库是 SQLite 文件时的
/// 路径、`OCE_VECTOR_DEDUP_CONTENT` 与 `OCE_VECTOR_VACUUM_AFTER_DEDUP`）。Milvus 不适用，忽略。
pub async fn open_vector_backend_with(
    settings: &MilvusSettings,
    quant_paths: bool,
    content: ContentOptions,
) -> OceResult<VectorBackend> {
    if settings.is_remote() {
        let store = Arc::new(MilvusRestStore::new(settings)?);
        store.ensure_collections().await?;
        Ok(VectorBackend {
            search: store.clone(),
            index: store.clone(),
            paths: store,
            embedded: None,
        })
    } else {
        let path = PathBuf::from(&settings.endpoint);
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).map_err(|e| {
                oce_core::OceError::Infrastructure(format!("创建向量库目录失败 {parent:?}: {e}"))
            })?;
        }
        let store = Arc::new(
            EmbeddedVectorStore::open_with_content(&path, settings.dense_dim, quant_paths, content)
                .await?,
        );
        Ok(VectorBackend {
            search: store.clone(),
            index: store.clone(),
            paths: store.clone(),
            embedded: Some(store),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn factory_opens_embedded_and_creates_parent_dir() {
        let dir = tempfile::tempdir().unwrap();
        let settings = MilvusSettings {
            endpoint: dir.path().join("a/b/vec.db").to_string_lossy().into_owned(),
            dense_dim: 4,
            ..Default::default()
        };
        let backend = open_vector_backend(&settings, true).await.unwrap();
        let stat = backend.index.stats().await.unwrap();
        assert_eq!(stat.mode, "embedded");
    }

    /// 路径表 int8 副本由调用方显式指定（装配层传入配置值），不再读进程环境。
    #[tokio::test]
    async fn factory_applies_explicit_path_quant_switch() {
        if !crate::kernel::quant_enabled() {
            // 全局关闭 int8（`OCE_VECTOR_QUANT=off`）时两张表都没有粗排副本，这里无从区分。
            return;
        }
        for quant_paths in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let settings = MilvusSettings {
                endpoint: dir.path().join("vec.db").to_string_lossy().into_owned(),
                dense_dim: 4,
                ..Default::default()
            };
            let backend = open_vector_backend(&settings, quant_paths).await.unwrap();
            let stat = backend.index.stats().await.unwrap();
            let memory = |i: usize| stat.collections[i].memory.clone().unwrap();
            assert!(memory(0).quant, "chunk 表不受影响");
            assert_eq!(memory(1).quant, quant_paths);
        }
    }
}
