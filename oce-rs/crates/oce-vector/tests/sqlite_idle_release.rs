//! 空闲释放 SQLite 连接缓存：用进程级 `sqlite3_memory_used` 测出释放前后的变化。
//!
//! 单独一个测试二进制、只有这一个用例：`sqlite3_memory_used` 是进程级计数，和别的测试并行会互相干扰。

use std::time::Duration;

use oce_core::ports::{SearchStore, VectorIndex, VectorItem};
use oce_core::search::SearchHit;
use oce_vector::EmbeddedVectorStore;

fn vec_of(seed: usize, dim: usize) -> Vec<f32> {
    (0..dim)
        .map(|i| ((i * 2_654_435_761 + seed * 40_503) % 2001) as f32 / 1000.0 - 1.0)
        .collect()
}

fn key(h: &SearchHit) -> (String, String, String, u64) {
    (
        h.blob_name.clone(),
        h.path.clone(),
        h.content.clone(),
        h.score.to_bits(),
    )
}

fn used() -> i64 {
    oce_alloc::sqlite_memory().used_bytes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_release_returns_sqlite_cache_memory() {
    oce_alloc::set_sqlite_idle_release(Some(Duration::from_millis(800)));
    let dir = tempfile::tempdir().unwrap();
    let dim = 256;
    let store =
        EmbeddedVectorStore::open_with_opts(dir.path().join("v.db"), dim, true, true, false)
            .await
            .unwrap();
    let base = used();
    // 约 3000 行 × (1 KiB 向量 + 2 KiB 正文)：写连接页缓存（预算 16 MiB）涨到约 10 MiB。
    let body = "x".repeat(2048);
    for batch in 0..30 {
        let items: Vec<VectorItem> = (0..100)
            .map(|i| {
                let n = batch * 100 + i;
                VectorItem {
                    chunk_id: format!("chunk-{n:05}"),
                    content_hash: format!("hash-{n:05}"),
                    content: format!("{n} {body}"),
                    blob_name: format!("{:064x}", n % 300),
                    path: format!("src/f{n}.rs"),
                    start_line: 1,
                    end_line: 2,
                    dense_vector: vec_of(n, dim),
                    embed_key: None,
                }
            })
            .collect();
        store.upsert(&items).await.unwrap();
    }
    let query = vec_of(77, dim);
    let before: Vec<_> = store
        .search("", &query, None, 20, -2.0)
        .await
        .unwrap()
        .iter()
        .map(key)
        .collect();
    let filled = used();
    let grown = filled - base;
    println!("SQLite 内存：基线 {base}，写入与回读后 {filled}（+{grown}）");
    assert!(
        grown >= 4 << 20,
        "写入后 SQLite 页缓存应明显增长：{base} -> {filled}"
    );

    // 静默 0.8 秒后后台任务释放（写连接 shrink_memory、只读连接池收缩）；最多等 15 秒。
    let mut now = filled;
    for _ in 0..150 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        now = used();
        if filled - now >= grown / 2 {
            break;
        }
    }
    println!("SQLite 内存：空闲释放后 {now}（-{}）", filled - now);
    assert!(
        filled - now >= grown / 2,
        "空闲释放应归还至少一半新增的 SQLite 内存：{filled} -> {now}"
    );

    // 释放不改变检索结果（分数位模式、正文回读都一致）。
    let after: Vec<_> = store
        .search("", &query, None, 20, -2.0)
        .await
        .unwrap()
        .iter()
        .map(key)
        .collect();
    assert_eq!(before, after);
}
