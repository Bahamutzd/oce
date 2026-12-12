//! 内存开关经配置显式下发：`memory.vector_quant_paths`（`OCE_VECTOR_QUANT_PATHS`）决定嵌入式向量库路径表的
//! int8 副本，`memory.sqlite_idle_release_secs`（`OCE_SQLITE_IDLE_RELEASE_SECS`）设定进程级 SQLite 空闲释放节奏。
//! 原先两者由各 crate 直接读进程环境，写在个人模式 `.env` / `--env-file` 里不生效。
//!
//! 单独一个测试二进制：空闲释放节奏是进程级配置，与别的装配测试并行会互相覆盖。

use std::path::Path;
use std::time::Duration;

use oce_app::{BuildOptions, Container};
use oce_config::Settings;

const DIM: usize = 16;

fn settings_for(dir: &Path) -> Settings {
    let mut s = Settings::defaults();
    s.database.url = format!("sqlite+aiosqlite:///{}", dir.join("oce.db").display());
    s.milvus.endpoint = dir.join("oce_vectors.db").to_string_lossy().into_owned();
    s.milvus.dense_dim = DIM;
    s.embedding.dimensions = DIM;
    // 装配期间不访问模型服务；给一个不可达的地址即可。
    s.embedding.endpoint = "http://127.0.0.1:9/v1/embeddings".into();
    s.embedding.api_key = Some("sk-test".into());
    s.worker.enabled = false;
    s.monitoring.enabled = false;
    s.retrieval.intent_provider_enabled = false;
    s.validate().unwrap();
    s
}

/// 路径表与 chunk 表是否维护 int8 粗排副本（存储报表里的向量表分项）。
async fn table_quant(container: &Container) -> (bool, bool) {
    let report = container.admin.storage_report().await.unwrap();
    let vector = report.vector.unwrap();
    let quant = |i: usize| vector.collections[i].memory.as_ref().unwrap().quant;
    (quant(0), quant(1))
}

#[tokio::test]
async fn container_applies_memory_settings_explicitly() {
    // 默认：路径表与 chunk 表一致（都随 `OCE_VECTOR_QUANT`），空闲释放 30 秒。
    let dir = tempfile::tempdir().unwrap();
    let container = Container::build_with(
        settings_for(dir.path()),
        Some(dir.path().to_path_buf()),
        BuildOptions::default(),
    )
    .await
    .unwrap();
    let (chunks, paths) = table_quant(&container).await;
    assert_eq!(paths, chunks);
    assert_eq!(
        oce_alloc::sqlite_idle_release(),
        Some(Duration::from_secs(30))
    );
    container.shutdown().await;

    // 配置关闭：路径表没有 int8 副本、空闲释放关闭，进程环境里没有这两个变量也生效。
    let dir = tempfile::tempdir().unwrap();
    let mut settings = settings_for(dir.path());
    settings.memory.vector_quant_paths = false;
    settings.memory.sqlite_idle_release_secs = 0;
    let container = Container::build_with(
        settings,
        Some(dir.path().to_path_buf()),
        BuildOptions::default(),
    )
    .await
    .unwrap();
    let (_, paths) = table_quant(&container).await;
    assert!(!paths);
    assert_eq!(oce_alloc::sqlite_idle_release(), None);
    container.shutdown().await;
}
