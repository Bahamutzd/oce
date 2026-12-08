//! 向量索引：Milvus REST v2（服务模式）与嵌入式 SQLite 向量（个人模式，替代 Milvus Lite）。
//!
//! 对应 Python `infrastructure/milvus3`。两种后端都同时实现
//! `SearchStore` / `VectorIndex` / `PathSearchStore`，由 [`open_vector_backend`] 按配置选择。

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

pub use embedded::EmbeddedVectorStore;
pub use milvus::MilvusRestStore;

/// 一个后端同时提供的三个端口。
#[derive(Clone)]
pub struct VectorBackend {
    pub search: Arc<dyn SearchStore>,
    pub index: Arc<dyn VectorIndex>,
    pub paths: Arc<dyn PathSearchStore>,
}

/// `settings.is_remote()` 走 Milvus REST（并确保集合就绪）；否则 `endpoint` 视为本地文件路径走嵌入式。
pub async fn open_vector_backend(settings: &MilvusSettings) -> OceResult<VectorBackend> {
    if settings.is_remote() {
        let store = Arc::new(MilvusRestStore::new(settings)?);
        store.ensure_collections().await?;
        Ok(VectorBackend {
            search: store.clone(),
            index: store.clone(),
            paths: store,
        })
    } else {
        let path = PathBuf::from(&settings.endpoint);
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).map_err(|e| {
                oce_core::OceError::Infrastructure(format!("创建向量库目录失败 {parent:?}: {e}"))
            })?;
        }
        let store = Arc::new(EmbeddedVectorStore::open(&path, settings.dense_dim).await?);
        Ok(VectorBackend {
            search: store.clone(),
            index: store.clone(),
            paths: store,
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
        let backend = open_vector_backend(&settings).await.unwrap();
        let stat = backend.index.stats().await.unwrap();
        assert_eq!(stat.mode, "embedded");
    }
}
