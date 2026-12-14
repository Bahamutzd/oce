//! int8 粗排 + f32 精排 vs 精确扫描：top-30 召回率与单请求延迟（同一进程、同一批数据，背靠背）。
//!
//! 环境变量：`ROWS`（默认 165270）、`DIM`（默认 1024）、`QUERIES`（默认 40）、`CLUSTERS`（默认 0=纯随机；
//! >0 时向量 = 簇中心 + 噪声，更接近真实语义向量“有近邻簇”的分布）。输出一行 JSON。

use std::time::Instant;

use oce_core::ports::{SearchStore, VectorItem};
use oce_vector::EmbeddedVectorStore;

struct Rng(u64);
impl Rng {
    fn next_f32(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 40) as f32 / (1u64 << 24) as f32) * 2.0 - 1.0
    }
    fn vec(&mut self, dim: usize) -> Vec<f32> {
        (0..dim).map(|_| self.next_f32()).collect()
    }
}

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn blob(n: usize) -> String {
    format!("{n:064x}")
}

async fn timed(s: &EmbeddedVectorStore, qs: &[Vec<f32>]) -> (Vec<Vec<String>>, f64) {
    let mut out = Vec::new();
    let mut lat = Vec::new();
    for q in qs {
        let t = Instant::now();
        let hits = s.search("", q, None, 30, 0.0).await.expect("search");
        lat.push(t.elapsed().as_secs_f64() * 1000.0);
        out.push(hits.into_iter().map(|h| h.content).collect());
    }
    lat.sort_by(f64::total_cmp);
    (out, lat[lat.len() / 2])
}

#[tokio::main]
async fn main() {
    let rows: usize = env("ROWS", 165_270);
    let dim: usize = env("DIM", 1024);
    let nq: usize = env("QUERIES", 40);
    let clusters: usize = env("CLUSTERS", 0);
    let dir = std::env::temp_dir().join(format!("vrecall-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("mkdir");
    let exact = EmbeddedVectorStore::open_with(dir.join("e.db"), dim, false)
        .await
        .expect("open");
    let quant = EmbeddedVectorStore::open_with(dir.join("q.db"), dim, true)
        .await
        .expect("open");
    let mut rng = Rng(7);
    let centers: Vec<Vec<f32>> = (0..clusters).map(|_| rng.vec(dim)).collect();
    let gen_vec = |rng: &mut Rng| -> Vec<f32> {
        if centers.is_empty() {
            rng.vec(dim)
        } else {
            let c = &centers[(rng.next_f32().to_bits() as usize) % centers.len()];
            c.iter().map(|x| x + 0.6 * rng.next_f32()).collect()
        }
    };
    for start in (0..rows).step_by(8192) {
        let items: Vec<VectorItem> = (start..(start + 8192).min(rows))
            .map(|i| VectorItem {
                chunk_id: format!("{i:064x}"),
                content_hash: String::new(),
                content: format!("c{i}"),
                blob_name: blob(i / 8),
                path: String::new(),
                start_line: 1,
                end_line: 1,
                dense_vector: gen_vec(&mut rng),
                embed_key: None,
            })
            .collect();
        exact.insert_memory_only(items.clone());
        quant.insert_memory_only(items);
    }
    let qs: Vec<Vec<f32>> = (0..nq).map(|_| gen_vec(&mut rng)).collect();
    let _ = timed(&exact, &qs[..2]).await;
    let _ = timed(&quant, &qs[..2]).await;
    let (want, exact_p50) = timed(&exact, &qs).await;
    let (got, quant_p50) = timed(&quant, &qs).await;
    let (mut hit, mut total) = (0usize, 0usize);
    let mut worst = 1.0f64;
    for (w, g) in want.iter().zip(&got) {
        let set: std::collections::HashSet<_> = w.iter().collect();
        let h = g.iter().filter(|x| set.contains(x)).count();
        worst = worst.min(h as f64 / w.len().max(1) as f64);
        hit += h;
        total += w.len();
    }
    let _ = std::fs::remove_dir_all(&dir);
    println!(
        "{}",
        serde_json::json!({
            "rows": rows, "dim": dim, "clusters": clusters, "queries": nq,
            "recall_at_30": hit as f64 / total as f64, "worst_query_recall": worst,
            "exact_p50_ms": exact_p50, "quant_p50_ms": quant_p50,
        })
    );
}
