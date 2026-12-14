//! 嵌入式向量库微基准（只用公开 API，优化前后的实现都能编译，便于 A/B）。
//!
//! 环境变量：`ROWS`（向量行数，默认 165270）、`DIM`（默认 1024）、`PER_BLOB`（每 blob 行数，默认 8）、
//! `CONC`（并发数，默认 8）、`SECS`（并发测量时长，默认 8）、`DIR`（落盘目录，默认系统临时目录）。
//! 输出一行 JSON：upsert 耗时、单请求 p50/p95（全库 / 全 scope / 5% scope）、批量检索、并发 qps、重新加载耗时。

use std::sync::Arc;
use std::time::{Duration, Instant};

use oce_core::ports::{SearchStore, VectorIndex, VectorItem};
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

/// 当前进程常驻内存（MB，读 /proc；非 Linux 返回 0）。
fn rss_mb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|t| {
            t.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())
        })
        .map_or(0, |kb| kb / 1024)
}

fn blob(n: usize) -> String {
    format!("{n:064x}")
}

fn pct(v: &mut [f64], q: f64) -> f64 {
    v.sort_by(f64::total_cmp);
    v[((v.len() - 1) as f64 * q).round() as usize]
}

fn ms(d: Duration) -> f64 {
    (d.as_secs_f64() * 1e4).round() / 10.0
}

async fn single(
    s: &EmbeddedVectorStore,
    queries: &[Vec<f32>],
    scope: Option<&[String]>,
    iters: usize,
) -> (f64, f64) {
    let mut lat = Vec::new();
    for i in 0..iters {
        let t = Instant::now();
        let hits = s
            .search("", &queries[i % queries.len()], scope, 30, 0.0)
            .await
            .expect("search");
        std::hint::black_box(hits);
        lat.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    (pct(&mut lat, 0.5), pct(&mut lat, 0.95))
}

#[tokio::main]
async fn main() {
    let rows: usize = env("ROWS", 165_270);
    let dim: usize = env("DIM", 1024);
    let per_blob: usize = env("PER_BLOB", 8);
    let conc: usize = env("CONC", 8);
    // 额外填充的正文字节数（模拟真实 chunk 正文大小，用来观察正文是否常驻对内存与延迟的影响）。
    let content_bytes: usize = env("CONTENT_BYTES", 0);
    let secs: u64 = env("SECS", 8);
    let dir = match std::env::var("DIR") {
        Ok(d) => std::path::PathBuf::from(d),
        Err(_) => std::env::temp_dir().join(format!("vbench-{}", std::process::id())),
    };
    std::fs::create_dir_all(&dir).expect("mkdir");
    let path = dir.join("v.db");
    let _ = std::fs::remove_file(&path);

    let s = EmbeddedVectorStore::open(&path, dim).await.expect("open");
    let mut rng = Rng(42);
    let n_blobs = rows.div_ceil(per_blob);
    let t = Instant::now();
    let mut done = 0;
    while done < rows {
        let n = 64.min(rows - done);
        let items: Vec<VectorItem> = (done..done + n)
            .map(|i| VectorItem {
                chunk_id: format!("{i:064x}"),
                content_hash: format!("{:064x}", i * 7),
                content: format!("fn item_{i}() {{ /* 一段代码内容 */ }}")
                    + &"x".repeat(content_bytes),
                blob_name: blob(i / per_blob),
                path: format!("src/m{}/f{i}.rs", i % 97),
                start_line: 1,
                end_line: 20,
                dense_vector: rng.vec(dim),
                embed_key: None,
            })
            .collect();
        s.upsert(&items).await.expect("upsert");
        done += n;
    }
    let upsert_total = t.elapsed();

    let queries: Vec<Vec<f32>> = (0..16).map(|_| rng.vec(dim)).collect();
    let all_blobs: Vec<String> = (0..n_blobs).map(blob).collect();
    let small: Vec<String> = (0..n_blobs).step_by(20).map(blob).collect();
    let _ = single(&s, &queries, None, 2).await; // 预热
    let (full_p50, full_p95) = single(&s, &queries, None, 20).await;
    let (all_p50, all_p95) = single(&s, &queries, Some(&all_blobs), 20).await;
    let (small_p50, small_p95) = single(&s, &queries, Some(&small), 20).await;
    let one: Vec<String> = vec![blob(0)];
    let (one_p50, _) = single(&s, &queries, Some(&one), 20).await;

    // 批量：4 条查询一次扫描 vs 逐条。
    let batch_q: Vec<(String, Vec<f32>)> = queries[..4]
        .iter()
        .map(|v| (String::new(), v.clone()))
        .collect();
    let t = Instant::now();
    for _ in 0..5 {
        std::hint::black_box(
            s.search_batch(&batch_q, Some(&all_blobs), 30, 0.0)
                .await
                .expect("batch"),
        );
    }
    let batch4 = t.elapsed().as_secs_f64() * 200.0;
    let t = Instant::now();
    for _ in 0..5 {
        for (_, v) in &batch_q {
            std::hint::black_box(s.search("", v, Some(&all_blobs), 30, 0.0).await.expect("s"));
        }
    }
    let seq4 = t.elapsed().as_secs_f64() * 200.0;

    // 并发：conc 个任务，各自循环检索（全 scope），统计总 qps 与延迟分布。
    let s = Arc::new(s);
    let scope = Arc::new(all_blobs);
    let queries = Arc::new(queries);
    let deadline = Instant::now() + Duration::from_secs(secs);
    let t0 = Instant::now();
    let tasks: Vec<_> = (0..conc)
        .map(|w| {
            let (s, scope, queries) = (s.clone(), scope.clone(), queries.clone());
            tokio::spawn(async move {
                let mut lat = Vec::new();
                let mut i = w;
                while Instant::now() < deadline {
                    let t = Instant::now();
                    let h = s
                        .search("", &queries[i % queries.len()], Some(&scope), 30, 0.0)
                        .await
                        .expect("search");
                    std::hint::black_box(h);
                    lat.push(t.elapsed().as_secs_f64() * 1000.0);
                    i += 1;
                }
                lat
            })
        })
        .collect();
    let mut lat = Vec::new();
    for t in tasks {
        lat.extend(t.await.expect("join"));
    }
    let qps = lat.len() as f64 / t0.elapsed().as_secs_f64();
    let (c_p50, c_p95, c_p99) = (pct(&mut lat, 0.5), pct(&mut lat, 0.95), pct(&mut lat, 0.99));
    // 单请求 p99：全库检索 200 次。
    let mut single_lat = Vec::new();
    for i in 0..200 {
        let t = Instant::now();
        let h = s
            .search("", &queries[i % queries.len()], None, 30, 0.0)
            .await
            .expect("search");
        std::hint::black_box(h);
        single_lat.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let (s_p50, s_p99) = (pct(&mut single_lat, 0.5), pct(&mut single_lat, 0.99));

    drop(s);
    let probe = queries.clone();
    let t = Instant::now();
    let reopened = EmbeddedVectorStore::open(&path, dim).await.expect("reopen");
    let load = t.elapsed();
    // 重启后常驻内存（加载完立刻读，随后检索一批再读，看回读正文是否留下额外占用）。
    let rss_after_load = rss_mb();
    for i in 0..50 {
        let _ = reopened
            .search("", &probe[i % probe.len()], None, 30, 0.0)
            .await;
    }
    let rss_after_search = rss_mb();
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);

    println!(
        "{}",
        serde_json::json!({
            "rows": rows, "dim": dim, "upsert_s": (upsert_total.as_secs_f64() * 100.0).round() / 100.0,
            "upsert_rows_per_s": (rows as f64 / upsert_total.as_secs_f64()).round(),
            "full_scan_p50_ms": full_p50, "full_scan_p95_ms": full_p95,
            "scope_all_p50_ms": all_p50, "scope_all_p95_ms": all_p95,
            "scope_1blob_p50_ms": one_p50, "scope_5pct_p50_ms": small_p50, "scope_5pct_p95_ms": small_p95,
            "batch4_ms": batch4, "seq4_ms": seq4,
            "conc": conc, "conc_qps": (qps * 100.0).round() / 100.0, "conc_p50_ms": c_p50, "conc_p95_ms": c_p95,
            "load_ms": ms(load), "content_bytes": content_bytes,
            "single_p50_ms": s_p50, "single_p99_ms": s_p99, "conc_p99_ms": c_p99,
            "rss_after_load_mb": rss_after_load, "rss_after_search_mb": rss_after_search,
        })
    );
}
