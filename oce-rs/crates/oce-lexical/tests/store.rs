//! `SqlLexicalSearchStore` 针对 SQLite 临时库的集成测试：惰性重建、指纹失效、范围过滤。

use std::sync::atomic::{AtomicU64, Ordering};

use oce_db::DbPool;
use oce_lexical::{LexicalSearchStore, SqlLexicalSearchStore};

static SEQ: AtomicU64 = AtomicU64::new(0);

async fn sqlite_pool() -> DbPool {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!("oce-lexical-test-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite+aiosqlite:///{}", path.display());
    oce_db::connect_and_migrate(&url, 4, 0).await.unwrap()
}

async fn insert_chunk(pool: &DbPool, blob: &str, path: &str, hash: &str, content: &str) {
    let DbPool::Sqlite(pool) = pool else {
        panic!("测试只用 SQLite");
    };
    sqlx::query(
        "INSERT OR IGNORE INTO blobs (blob_name, path, last_seen, created_at) VALUES (?, ?, 't', 't')",
    )
    .bind(blob)
    .bind(path)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT OR IGNORE INTO chunks (content_hash, content, content_size, created_at) VALUES (?, ?, ?, 't')",
    )
    .bind(hash)
    .bind(content)
    .bind(i64::try_from(content.len()).unwrap())
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO blob_chunks (blob_name, content_hash, start_line, end_line, chunk_index) VALUES (?, ?, 1, 5, 0)",
    )
    .bind(blob)
    .bind(hash)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn rebuilds_lazily_when_chunks_change_and_filters_scope() {
    let pool = sqlite_pool().await;
    let store = SqlLexicalSearchStore::new(pool.clone());
    let scope = vec!["b1".to_owned(), "b2".to_owned()];

    // 空库：不报错，返回空。
    assert!(
        store
            .search_lexical("signal", &scope, 5)
            .await
            .unwrap()
            .is_empty()
    );

    insert_chunk(
        &pool,
        "b1",
        "src/signals.py",
        "h1",
        "class Namespace: signal registry",
    )
    .await;
    let hits = store
        .search_lexical("signal registry", &scope, 5)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].path, "src/signals.py");
    assert_eq!(hits[0].content_hash, "h1");

    // 新增 chunk 后指纹变化，索引自动重建；范围外的 blob 不返回。
    insert_chunk(
        &pool,
        "b2",
        "pyproject.toml",
        "h2",
        "[project] name = \"flask\"",
    )
    .await;
    insert_chunk(&pool, "b3", "other.py", "h3", "signal registry elsewhere").await;
    let hits = store.search_lexical("pyproject", &scope, 5).await.unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].blob_name, "b2");
    let names: Vec<String> = store
        .search_lexical("signal registry", &scope, 5)
        .await
        .unwrap()
        .into_iter()
        .map(|h| h.blob_name)
        .collect();
    assert_eq!(names, vec!["b1"]);
}
