//! 回退到旧二进制的流程端到端（README「回退到旧版本」）：SQLite 临时文件库 + 嵌入式向量库 + 注入的确定性嵌入器。
//!
//! 默认开启正文去重时建索引 → 降级被拒（旧版本会读到空正文）→ 关闭去重重启、等正文补回（`local`）→ 预演、执行降级 →
//! 旧二进制的迁移器（0001–0007）在降级后的库上通过 → 再升级回本版本照常启动。

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use oce_app::downgrade::downgrade;
use oce_app::{BlobUpload, BuildOptions, Container};
use oce_config::Settings;
use oce_core::OceResult;
use oce_core::ports::Embedder;
use oce_db::DbPool;

const DIM: usize = 8;

/// 按字节散列的确定性向量：同一文本恒得同一向量，不访问网络。
struct HashEmbedder;

fn vector(text: &str) -> Vec<f32> {
    let mut v = [0f32; DIM];
    for (i, b) in text.bytes().enumerate() {
        v[i % DIM] += f32::from(b) / 255.0 + 0.01;
    }
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-6);
    v.iter().map(|x| x / norm).collect()
}

#[async_trait]
impl Embedder for HashEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|t| vector(t)).collect())
    }

    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        Ok(vector(text))
    }
}

fn settings(dir: &Path, dedup: bool) -> Settings {
    let mut s = Settings::defaults();
    s.database.url = format!("sqlite+aiosqlite:///{}", dir.join("oce.db").display());
    s.milvus.endpoint = vectors_db(dir).to_string_lossy().into_owned();
    s.milvus.dense_dim = DIM;
    s.embedding.dimensions = DIM;
    // 不会被调用：嵌入走注入的 embedder。
    s.embedding.endpoint = "http://127.0.0.1:9/v1/embeddings".into();
    s.rerank.enabled = false;
    s.retrieval.intent_provider_enabled = false;
    s.worker.enabled = false;
    s.monitoring.enabled = false;
    s.gc.auto_interval_hours = 0;
    s.memory.vector_dedup_content = dedup;
    s
}

fn vectors_db(dir: &Path) -> PathBuf {
    dir.join("oce_vectors.db")
}

async fn build(dir: &Path, dedup: bool) -> Container {
    let container = Container::build_with(
        settings(dir, dedup),
        Some(dir.to_path_buf()),
        BuildOptions {
            embedder: Some(Arc::new(HashEmbedder)),
            ..BuildOptions::default()
        },
    )
    .await
    .unwrap();
    container.start().await.unwrap();
    container
}

async fn content_state(c: &Container) -> String {
    c.admin
        .storage_report()
        .await
        .unwrap()
        .vector
        .unwrap()
        .content
        .unwrap()
        .state
}

/// 等后台正文迁移把状态推进到 `want`。
async fn wait_state(c: &Container, want: &str) {
    for _ in 0..600 {
        if content_state(c).await == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("正文存放状态没有变成 {want}: {}", content_state(c).await);
}

/// 向量库里 (正文为空的行数, 总行数)。
async fn vector_rows(dir: &Path) -> (i64, i64) {
    let url = format!("sqlite+aiosqlite:///{}", vectors_db(dir).display());
    let pool = oce_db::connect(&url, 1, 0).await.unwrap();
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!()
    };
    let empty: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM chunks WHERE content = ''")
        .fetch_one(sqlite)
        .await
        .unwrap();
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM chunks")
        .fetch_one(sqlite)
        .await
        .unwrap();
    pool.close().await;
    (empty, total)
}

/// 旧二进制（0001–0007）的迁移器：把 oce-db 里版本 ≤ 7 的 SQLite 迁移文件拷到 `dir` 再按目录加载。
async fn legacy_migrator(dir: &Path) -> sqlx::migrate::Migrator {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../oce-db/migrations/sqlite");
    std::fs::create_dir_all(dir).unwrap();
    for entry in std::fs::read_dir(&src).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        let version = name.split('_').next().and_then(|v| v.parse::<i64>().ok());
        if version.is_some_and(|v| v <= oce_db::LEGACY_SCHEMA_VERSION) {
            std::fs::copy(entry.path(), dir.join(&name)).unwrap();
        }
    }
    sqlx::migrate::Migrator::new(dir.to_path_buf())
        .await
        .unwrap()
}

fn files() -> Vec<BlobUpload> {
    (0..3)
        .map(|i| BlobUpload {
            path: format!("pkg/mod_{i}.py"),
            content: format!(
                "def handler_{i}(request):\n    \"\"\"Handle request {i}.\"\"\"\n    return request.value + {i}\n"
            ),
        })
        .collect()
}

#[tokio::test]
async fn rollback_procedure_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();

    // 1. 本版本默认去重：新写入的向量行不带正文。
    let c = build(root, true).await;
    wait_state(&c, "meta").await;
    let names = c
        .retrieval
        .batch_upload(files(), None)
        .await
        .unwrap()
        .blob_names;
    let token = c
        .retrieval
        .checkpoint(None, names, vec![])
        .await
        .unwrap()
        .new_checkpoint_id;
    c.shutdown().await;
    drop(c);
    let (empty, total) = vector_rows(root).await;
    assert!(
        total > 0 && empty == total,
        "去重后正文不在向量库: {empty}/{total}"
    );

    // 2. 正文不在向量库时：预演给出阻止原因，执行被拒、不改库。
    let s = settings(root, true);
    let plan = downgrade(&s, false).await.unwrap();
    assert_eq!(plan.vector_content_state.as_deref(), Some("meta"));
    let blocker = plan.blocker.expect("应被阻止");
    assert!(blocker.contains("OCE_VECTOR_DEDUP_CONTENT=0"), "{blocker}");
    assert!(!plan.db.applied && !plan.db.statements.is_empty());
    let err = downgrade(&s, true).await.unwrap_err();
    assert!(err.to_string().contains("local"), "{err}");
    assert_eq!(downgrade(&s, false).await.unwrap().db.from_version, Some(8));

    // 3. 关闭去重重启：后台把正文补回向量库，状态回到 local。
    let c = build(root, false).await;
    wait_state(&c, "local").await;
    c.shutdown().await;
    drop(c);
    let (empty, total) = vector_rows(root).await;
    assert_eq!(empty, 0, "正文已全部补回（共 {total} 行）");

    // 4. 预演再执行。
    let s = settings(root, false);
    let plan = downgrade(&s, false).await.unwrap();
    assert!(plan.blocker.is_none(), "{:?}", plan.blocker);
    assert_eq!(plan.vector_content_state.as_deref(), Some("local"));
    assert!(!plan.db.applied);
    let statements = plan.db.statements.join("; ");
    assert!(
        statements.contains("DROP COLUMN last_used_at")
            && statements.contains("DELETE FROM _sqlx_migrations WHERE version = 8")
            && statements.contains("DROP INDEX IF EXISTS ix_symbol_occurrences_content_hash"),
        "{statements}"
    );
    let done = downgrade(&s, true).await.unwrap();
    assert!(done.db.applied);
    assert_eq!(done.db.statements, plan.db.statements);
    assert!(downgrade(&s, true).await.unwrap().db.statements.is_empty());

    // 5. 旧二进制启动时的迁移检查通过（不再 VersionMissing(8)），数据都在。
    let migrations = root.join("legacy-migrations");
    let legacy = legacy_migrator(&migrations).await;
    let pool = oce_db::connect(&s.database.url, 1, 0).await.unwrap();
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!()
    };
    legacy.run(sqlite).await.unwrap();
    let max: Option<i64> = sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations")
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(max, Some(oce_db::LEGACY_SCHEMA_VERSION));
    let (chains, blobs): (i64, i64) =
        sqlx::query_as("SELECT (SELECT COUNT(*) FROM chains), (SELECT COUNT(*) FROM blobs)")
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!((chains, blobs), (1, 3));
    pool.close().await;

    // 6. 再升级回本版本：迁移 0008 重新应用，旧 checkpoint 照常可用。
    let c = build(root, false).await;
    c.retrieval
        .retrieve("handler request", Some(token), vec![], vec![])
        .await
        .unwrap();
    c.shutdown().await;
}

/// 降级前实际检查向量库：有有效索引的元数据库找不到向量文件、或向量库里有空正文行（即使记录的状态是 local）都拒绝。
#[tokio::test]
async fn downgrade_inspects_vector_file_for_real() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let c = build(root, false).await;
    let names = c
        .retrieval
        .batch_upload(files(), None)
        .await
        .unwrap()
        .blob_names;
    c.retrieval.checkpoint(None, names, vec![]).await.unwrap();
    c.shutdown().await;
    drop(c);
    let s = settings(root, false);
    let ok = downgrade(&s, false).await.unwrap();
    assert!(ok.blocker.is_none(), "{:?}", ok.blocker);
    assert!(ok.db.has_chunks);

    // 向量库文件找不到（MILVUS_ENDPOINT 指错 / 文件丢失）：不能当成 local。
    let file = vectors_db(root);
    let moved = root.join("moved.db");
    std::fs::rename(&file, &moved).unwrap();
    let plan = downgrade(&s, false).await.unwrap();
    assert!(
        plan.blocker
            .as_deref()
            .unwrap()
            .contains("找不到向量库文件")
    );
    assert!(!file.exists(), "预演不创建文件");
    let err = downgrade(&s, true).await.unwrap_err();
    assert!(err.to_string().contains("找不到向量库文件"), "{err}");
    std::fs::rename(&moved, &file).unwrap();

    // 配错向量库路径：正常启动会建出一个空向量库（状态 local、没有空正文行），旧版本启动后 dense 索引为空。
    // 必须拒绝（元数据库有就绪切块的 blob，向量库里没有对应向量）。
    let sidecars = |from: &Path, to: &Path| {
        for suffix in ["", "-wal", "-shm"] {
            let (a, b) = (
                format!("{}{suffix}", from.display()),
                format!("{}{suffix}", to.display()),
            );
            if Path::new(&a).exists() {
                std::fs::rename(a, b).unwrap();
            }
        }
    };
    sidecars(&file, &moved);
    let url = format!("sqlite+aiosqlite:///{}", file.display());
    let pool = oce_db::connect(&url, 1, 0).await.unwrap();
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!()
    };
    sqlx::query("CREATE TABLE chunks (chunk_id TEXT PRIMARY KEY, blob_name TEXT NOT NULL, content TEXT NOT NULL)")
        .execute(sqlite)
        .await
        .unwrap();
    pool.close().await;
    let plan = downgrade(&s, false).await.unwrap();
    assert!(
        plan.blocker.as_deref().unwrap_or("").contains("覆盖率"),
        "{:?}",
        plan.blocker
    );
    let err = downgrade(&s, true).await.unwrap_err();
    assert!(err.to_string().contains("覆盖率"), "{err}");
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", file.display()));
    }
    sidecars(&moved, &file);

    // 记录的状态是 local，但有空正文行（历史错误状态）：同样拒绝，且不改元数据库。
    let url = format!("sqlite+aiosqlite:///{}", file.display());
    let pool = oce_db::connect(&url, 1, 0).await.unwrap();
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!()
    };
    sqlx::query("UPDATE chunks SET content = '' WHERE rowid = (SELECT MIN(rowid) FROM chunks)")
        .execute(sqlite)
        .await
        .unwrap();
    pool.close().await;
    let plan = downgrade(&s, false).await.unwrap();
    assert!(plan.blocker.as_deref().unwrap().contains("正文为空"));
    let err = downgrade(&s, true).await.unwrap_err();
    assert!(err.to_string().contains("正文为空"), "{err}");
    assert_eq!(downgrade(&s, false).await.unwrap().db.from_version, Some(8));
}
