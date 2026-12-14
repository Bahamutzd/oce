//! 真实 Milvus 集成测试：设置 `OCE_TEST_MILVUS_URL`（如 http://127.0.0.1:19530）时运行，未设置则跳过。
//! 每个测试使用带随机后缀的集合名，结束时删除，互不干扰。

use std::sync::atomic::{AtomicU64, Ordering};

use oce_config::MilvusSettings;
use oce_core::ports::{PathDoc, PathSearchStore, SearchStore, VectorIndex, VectorItem};
use oce_vector::MilvusRestStore;
use serde_json::json;

const DIM: usize = 16;

fn milvus_url() -> Option<String> {
    std::env::var("OCE_TEST_MILVUS_URL")
        .ok()
        .filter(|s| !s.is_empty())
}

/// 确定性伪随机向量（LCG），同一 seed 总得到同一向量，已归一化。
fn vector(seed: u64) -> Vec<f32> {
    const A: u64 = 6364136223846793005;
    const C: u64 = 1442695040888963407;
    let mut x = seed.wrapping_mul(A).wrapping_add(C);
    let mut v: Vec<f32> = (0..DIM)
        .map(|_| {
            x = x.wrapping_mul(A).wrapping_add(C);
            ((x >> 33) as f32 / (1u64 << 31) as f32) - 0.5
        })
        .collect();
    let norm = v.iter().map(|a| a * a).sum::<f32>().sqrt().max(1e-6);
    v.iter_mut().for_each(|a| *a /= norm);
    v
}

fn blob(i: usize) -> String {
    format!("{i:064x}")
}

fn item(blob_idx: usize, k: usize) -> VectorItem {
    let seed = (blob_idx * 10 + k) as u64;
    VectorItem {
        chunk_id: format!("{:060x}{k:04x}", blob_idx),
        content_hash: format!("h{seed}"),
        content: format!("内容 {blob_idx}/{k}"),
        blob_name: blob(blob_idx),
        path: format!("src/f{blob_idx}.rs"),
        start_line: 1 + k as u32,
        end_line: 10 + k as u32,
        dense_vector: vector(seed),
        embed_key: None,
    }
}

struct Harness {
    store: MilvusRestStore,
    http: reqwest::Client,
    base: String,
    collections: [String; 2],
}

impl Harness {
    async fn new(url: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let tag = format!(
            "{}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis()),
            N.fetch_add(1, Ordering::Relaxed)
        );
        let settings = MilvusSettings {
            endpoint: url.to_owned(),
            token: std::env::var("OCE_TEST_MILVUS_TOKEN").ok(),
            collection_name: format!("oce_it_chunks_{tag}"),
            path_collection_name: format!("oce_it_paths_{tag}"),
            dense_dim: DIM,
            ..Default::default()
        };
        let collections = [
            settings.collection_name.clone(),
            settings.path_collection_name.clone(),
        ];
        let store = MilvusRestStore::new(&settings).unwrap();
        store.ensure_collections().await.unwrap();
        Self {
            store,
            http: reqwest::Client::new(),
            base: url.trim_end_matches('/').to_owned(),
            collections,
        }
    }

    async fn drop_all(&self) {
        for c in &self.collections {
            let _ = self
                .http
                .post(format!("{}/v2/vectordb/collections/drop", self.base))
                .json(&json!({"collectionName": c}))
                .send()
                .await;
        }
    }
}

/// 每个测试一个独立集合；无论断言是否失败都清理集合。
macro_rules! milvus_test {
    ($name:ident, |$h:ident| $body:block) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            let Some(url) = milvus_url() else {
                eprintln!("跳过：未设置 OCE_TEST_MILVUS_URL");
                return;
            };
            let harness = std::sync::Arc::new(Harness::new(&url).await);
            let inner = harness.clone();
            let result = tokio::spawn(async move {
                let $h = inner;
                $body
            })
            .await;
            harness.drop_all().await;
            if let Err(e) = result {
                std::panic::resume_unwind(e.into_panic());
            }
        }
    };
}

milvus_test!(upsert_overwrite_search_and_threshold, |h| {
    let items: Vec<VectorItem> = (0..20).map(|i| item(i, 0)).collect();
    h.store.upsert(&items).await.unwrap();
    // 写后立即可读（Strong 一致性）。
    let hits = h
        .store
        .search("q", &vector(30), None, 5, -1.0)
        .await
        .unwrap();
    assert_eq!(hits.len(), 5);
    assert_eq!(hits[0].blob_name, blob(3));
    assert_eq!(hits[0].path, "src/f3.rs");
    assert_eq!((hits[0].start_line, hits[0].end_line), (1, 10));
    assert!(
        hits[0].score > 0.99,
        "同向量余弦应约为 1：{}",
        hits[0].score
    );
    assert!(hits.windows(2).all(|w| w[0].score >= w[1].score));

    // 相同 chunk_id 覆盖：内容与向量改变。
    let mut changed = item(3, 0);
    changed.content = "覆盖后的内容".into();
    changed.dense_vector = vector(9999);
    h.store.upsert(&[changed]).await.unwrap();
    let hits = h
        .store
        .search("q", &vector(9999), None, 1, -1.0)
        .await
        .unwrap();
    assert_eq!(hits[0].content, "覆盖后的内容");
    assert_eq!(hits[0].blob_name, blob(3));
    let all = h
        .store
        .search("q", &vector(30), None, 50, -1.0)
        .await
        .unwrap();
    assert_eq!(all.len(), 20, "覆盖不应产生重复行");

    // 阈值：高阈值只剩最近邻。
    let hits = h
        .store
        .search("q", &vector(9999), None, 20, 0.999)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].blob_name, blob(3));
});

milvus_test!(search_batch_matches_single, |h| {
    let items: Vec<VectorItem> = (0..30).map(|i| item(i, 0)).collect();
    h.store.upsert(&items).await.unwrap();
    let queries: Vec<(String, Vec<f32>)> = [0u64, 50, 120, 290]
        .iter()
        .map(|s| (format!("q{s}"), vector(*s)))
        .collect();
    let batch = h.store.search_batch(&queries, None, 3, -1.0).await.unwrap();
    assert_eq!(batch.len(), 4);
    for ((q, v), got) in queries.iter().zip(&batch) {
        let single = h.store.search(q, v, None, 3, -1.0).await.unwrap();
        let a: Vec<_> = got.iter().map(|x| x.blob_name.clone()).collect();
        let b: Vec<_> = single.iter().map(|x| x.blob_name.clone()).collect();
        assert_eq!(a, b);
    }
    assert_eq!(batch[0][0].blob_name, blob(0));
    assert_eq!(batch[1][0].blob_name, blob(5));
});

milvus_test!(scope_filters_empty_small_and_delete, |h| {
    let items: Vec<VectorItem> = (0..40).flat_map(|i| [item(i, 0), item(i, 1)]).collect();
    h.store.upsert(&items).await.unwrap();
    let q = vector(0);

    // 空 scope：不返回任何结果。
    assert!(
        h.store
            .search("q", &q, Some(&[]), 10, -1.0)
            .await
            .unwrap()
            .is_empty()
    );

    // 小 scope：只会命中集合内 blob，即使全局最近邻在集合外。
    let scope = vec![blob(7), blob(8), blob(9)];
    let hits = h
        .store
        .search("q", &q, Some(&scope), 10, -1.0)
        .await
        .unwrap();
    assert_eq!(hits.len(), 6);
    assert!(hits.iter().all(|x| scope.contains(&x.blob_name)));

    // 删除：scope 内被删 blob 不再出现；重复删除幂等。
    h.store.delete(&[blob(7)]).await.unwrap();
    h.store.delete(&[blob(7)]).await.unwrap();
    let hits = h
        .store
        .search("q", &q, Some(&scope), 10, -1.0)
        .await
        .unwrap();
    assert_eq!(hits.len(), 4);
    assert!(hits.iter().all(|x| x.blob_name != blob(7)));
    h.store.delete(&[]).await.unwrap();
});

milvus_test!(stats_and_path_collection, |h| {
    let items: Vec<VectorItem> = (0..10).map(|i| item(i, 0)).collect();
    h.store.upsert(&items).await.unwrap();
    let docs: Vec<PathDoc> = (0..12)
        .map(|i| PathDoc {
            path_id: format!("{}:src/p{i}.rs", blob(i)),
            blob_name: blob(i),
            path: format!("src/p{i}.rs"),
            path_document: format!("src p{i} rs"),
            path_vector: vector(500 + i as u64),
            embed_key: None,
        })
        .collect();
    assert_eq!(h.store.insert(&docs).await.unwrap(), 12);
    // 同 path_id 再写一次是覆盖。
    h.store.insert(&docs[..3]).await.unwrap();

    let hits = h.store.search_paths(&vector(505), None, 3).await.unwrap();
    assert_eq!(hits[0].path, "src/p5.rs");
    assert_eq!(hits[0].blob_name, blob(5));
    let scoped = h
        .store
        .search_paths(&vector(505), Some(&[blob(1), blob(2)]), 5)
        .await
        .unwrap();
    assert_eq!(scoped.len(), 2);
    assert!(
        h.store
            .search_paths(&vector(505), Some(&[]), 5)
            .await
            .unwrap()
            .is_empty()
    );

    h.store.delete_by_blob_names(&[blob(5)]).await.unwrap();
    let hits = h.store.search_paths(&vector(505), None, 20).await.unwrap();
    assert_eq!(hits.len(), 11);

    // stats 反映行数（统计有延迟，轮询等待）。
    let mut rows = (0, 0);
    for _ in 0..40 {
        let st = h.store.stats().await.unwrap();
        assert_eq!(st.mode, "remote");
        assert!(st.error.is_none(), "{:?}", st.error);
        rows = (
            st.collections.first().map_or(0, |c| c.rows),
            st.collections.get(1).map_or(0, |c| c.rows),
        );
        if rows == (10, 11) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    assert_eq!(rows, (10, 11));
});

milvus_test!(large_scope_951_and_20000_blobs, |h| {
    let total = 3000;
    let items: Vec<VectorItem> = (0..total).map(|i| item(i, 0)).collect();
    for batch in items.chunks(500) {
        h.store.upsert(batch).await.unwrap();
    }
    let q = vector(0);
    // 951 个 blob 的 scope：命中全部落在 scope 内，且 Top-1 是 scope 内真正的最近邻。
    let scope: Vec<String> = (0..951).map(|i| blob(i * 3 % total)).collect();
    let hits = h
        .store
        .search("q", &q, Some(&scope), 10, -1.0)
        .await
        .unwrap();
    assert_eq!(hits.len(), 10);
    assert!(hits.iter().all(|x| scope.contains(&x.blob_name)));
    let best = scope
        .iter()
        .map(|b| {
            let i = usize::from_str_radix(b, 16).unwrap_or(0);
            let v = vector((i * 10) as u64);
            (v.iter().zip(&q).map(|(a, b)| a * b).sum::<f32>(), b.clone())
        })
        .max_by(|a, b| a.0.total_cmp(&b.0))
        .unwrap();
    assert_eq!(hits[0].blob_name, best.1);

    // 2 万个 blob 名（含库中不存在的）：结果仍只能来自 scope。
    let big: Vec<String> = (0..20_000).map(|i| blob(i * 7 % 30_000)).collect();
    let big_set: std::collections::HashSet<&String> = big.iter().collect();
    let hits = h.store.search("q", &q, Some(&big), 10, -1.0).await.unwrap();
    assert_eq!(hits.len(), 10);
    assert!(hits.iter().all(|x| big_set.contains(&x.blob_name)));
    // scope 覆盖全库时应与不过滤一致。
    let all_in: Vec<String> = (0..total).map(blob).collect();
    let full = h
        .store
        .search("q", &q, Some(&all_in), 10, -1.0)
        .await
        .unwrap();
    let none = h.store.search("q", &q, None, 10, -1.0).await.unwrap();
    assert_eq!(
        full.iter().map(|x| &x.blob_name).collect::<Vec<_>>(),
        none.iter().map(|x| &x.blob_name).collect::<Vec<_>>()
    );
});
