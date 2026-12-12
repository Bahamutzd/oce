//! 索引/检索性能基准：进程内装配 SQLite 文件库 + 嵌入式向量库 + 零延迟确定性 embedder，
//! 排除网络与模型耗时，只测我们自己的代码。结果以一行 JSON 打到 stdout，进度与明细走 stderr。

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use clap::{Args, Parser, Subcommand};
use oce_app::{BlobUpload, BuildOptions, Container, compute_blob_name};
use oce_config::{MemorySettings, Settings};
use oce_core::OceResult;
use oce_core::metrics::{
    ApiCallRecord, MetricsSink, ResourceSampleRecord, RetrievalMetricRecord, TokenUsageRecord,
};
use oce_core::ports::Embedder;
use serde_json::{Value, json};
use tracing::Subscriber;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;

const MAX_FILE_BYTES: u64 = 512 * 1024;

#[derive(Parser)]
#[command(name = "oce-perf", about = "OCE 索引/检索性能基准")]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Args, Clone)]
struct Common {
    /// 仓库目录（git 仓库用 `git ls-files`，否则递归遍历）。
    #[arg(long)]
    repo: PathBuf,
    /// 复制份数；>1 时路径加 `copyK/` 前缀并追加一行注释使 blob 不同。
    #[arg(long, default_value_t = 1)]
    scale: usize,
    /// 每次 batch_upload 的文件数。
    #[arg(long, default_value_t = 20)]
    batch: usize,
    /// 上传并发（同时进行的 batch_upload 数）。
    #[arg(long, default_value_t = 1)]
    concurrency: usize,
    /// 数据目录；默认临时目录（用完删除）。
    #[arg(long)]
    data_dir: Option<PathBuf>,
}

#[derive(Subcommand)]
enum Cmd {
    /// 只测索引。
    Index(Common),
    /// 先索引，再测检索。
    Search {
        #[command(flatten)]
        common: Common,
        /// 评测题 jsonl（取 query 字段）。
        #[arg(long)]
        queries: PathBuf,
        /// 检索并发。
        #[arg(long = "search-concurrency", default_value_t = 8)]
        search_concurrency: usize,
        /// 每种工作集方式把全部题目重复跑几遍。
        #[arg(long, default_value_t = 3)]
        iterations: usize,
        /// 数据目录里已有同一语料的索引时跳过索引阶段（配合 `--data-dir`，便于对检索单独剖析）。
        #[arg(long)]
        reuse_index: bool,
    },
}

// ---------------------------------------------------------------- embedder

/// 进程内零延迟确定性嵌入器（特征哈希）；维度与 `milvus.dense_dim` 一致。
struct HashEmbedder {
    dim: usize,
}

#[async_trait]
impl Embedder for HashEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        Ok(texts
            .iter()
            .map(|t| oce_fake_model::embed(t, self.dim))
            .collect())
    }

    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        Ok(oce_fake_model::embed(text, self.dim))
    }
}

// ---------------------------------------------------------------- 指标收集

/// 收集检索审计记录（`RetrievalApi::retrieve` 只返回文本，阶段耗时只能从 sink 拿）。
#[derive(Default)]
struct AuditSink {
    records: Mutex<Vec<RetrievalMetricRecord>>,
}

impl MetricsSink for AuditSink {
    fn record_api_call(&self, _: ApiCallRecord) {}
    fn record_token_usage(&self, _: TokenUsageRecord) {}
    fn record_resource_sample(&self, _: ResourceSampleRecord) {}
    fn record_retrieval(&self, record: RetrievalMetricRecord) {
        if let Ok(mut records) = self.records.lock() {
            records.push(record);
        }
    }
}

// ---------------------------------------------------------------- span 计时

type SpanTotals = Arc<Mutex<BTreeMap<&'static str, (u64, Duration)>>>;

struct StartedAt(Instant);

/// 统计 `idx.*` span 从创建到关闭的墙钟时间（跨并发任务求和，所以可能超过总耗时）。
struct SpanTimer {
    totals: SpanTotals,
}

impl<S> Layer<S> for SpanTimer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(
        &self,
        _attrs: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        ctx: Context<'_, S>,
    ) {
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(StartedAt(Instant::now()));
        }
    }

    fn on_close(&self, id: tracing::span::Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else { return };
        let name = span.name();
        if !name.starts_with("idx.") {
            return;
        }
        let Some(started) = span.extensions().get::<StartedAt>().map(|s| s.0) else {
            return;
        };
        if let Ok(mut totals) = self.totals.lock() {
            let entry = totals.entry(name).or_insert((0, Duration::ZERO));
            entry.0 += 1;
            entry.1 += started.elapsed();
        }
    }
}

// ---------------------------------------------------------------- 语料

fn load_files(repo: &Path) -> Vec<(String, String)> {
    let listed = Command::new("git")
        .arg("-C")
        .arg(repo)
        .arg("ls-files")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .map(str::to_owned)
                .collect::<Vec<_>>()
        });
    let names = listed.unwrap_or_else(|| walk(repo, repo));
    let mut files = Vec::new();
    for name in names {
        let path = repo.join(&name);
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        if !meta.is_file() || meta.len() > MAX_FILE_BYTES {
            continue;
        }
        let Ok(content) = std::fs::read_to_string(&path) else {
            continue;
        };
        if !content.contains('\0') && !content.trim().is_empty() {
            files.push((name, content));
        }
    }
    files
}

fn walk(root: &Path, dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.file_name().is_some_and(|n| n == ".git") {
            continue;
        }
        if path.is_dir() {
            out.extend(walk(root, &path));
        } else if let Ok(rel) = path.strip_prefix(root) {
            out.push(rel.to_string_lossy().into_owned());
        }
    }
    out
}

fn scaled(files: &[(String, String)], scale: usize) -> Vec<BlobUpload> {
    if scale <= 1 {
        return files
            .iter()
            .map(|(p, c)| BlobUpload {
                path: p.clone(),
                content: c.clone(),
            })
            .collect();
    }
    let mut out = Vec::with_capacity(files.len() * scale);
    for k in 0..scale {
        for (p, c) in files {
            out.push(BlobUpload {
                path: format!("copy{k}/{p}"),
                content: format!("{c}\n// perf copy {k}\n"),
            });
        }
    }
    out
}

// ---------------------------------------------------------------- 装配

struct Env {
    container: Container,
    sink: Arc<AuditSink>,
    /// 生效的内存开关（输出里记录，A/B 时据此核对）。
    memory: MemorySettings,
    /// 路径表实际是否有 int8 副本（全局 OCE_VECTOR_QUANT 且路径开关）。
    vector_quant_paths_effective: bool,
    _tmp: Option<tempfile::TempDir>,
}

/// 基准程序支持的内存开关环境变量（名字与服务配置相同）。
const MEMORY_ENV: [&str; 2] = ["OCE_VECTOR_QUANT_PATHS", "OCE_SQLITE_IDLE_RELEASE_SECS"];

/// 从进程环境解析内存开关，走 oce-config 的解析与校验（非法值报错，与服务启动一致）。
/// 服务装配不再读进程环境（值可能来自 `.env` / `--env-file`，由配置加载器统一读取）；基准程序用
/// `Settings::defaults()` 装配，所以要在这里显式解析，A/B 时用环境变量切换才会生效。
fn memory_from_env() -> Result<MemorySettings, String> {
    let vars: HashMap<String, String> = MEMORY_ENV
        .iter()
        .filter_map(|k| std::env::var(k).ok().map(|v| ((*k).to_owned(), v)))
        .collect();
    Settings::from_vars(&vars)
        .map(|s| s.memory)
        .map_err(|e| e.to_string())
}

async fn build_env(data_dir: Option<&PathBuf>) -> Result<Env, String> {
    let (tmp, dir) = match data_dir {
        Some(d) => {
            std::fs::create_dir_all(d).map_err(|e| e.to_string())?;
            (None, d.clone())
        }
        None => {
            let t = tempfile::tempdir().map_err(|e| e.to_string())?;
            let p = t.path().to_path_buf();
            (Some(t), p)
        }
    };
    let mut s = Settings::defaults();
    s.database.url = format!("sqlite+aiosqlite:///{}", dir.join("oce.db").display());
    s.milvus.endpoint = dir.join("oce_vectors.db").to_string_lossy().into_owned();
    s.embedding.api_key = Some("perf".into());
    s.embedding.dimensions = s.milvus.dense_dim;
    s.worker.enabled = false;
    s.monitoring.enabled = false;
    // 关闭所有外呼：rerank / LLM / 意图 provider / 查询改写。
    s.rerank.enabled = false;
    s.llm.rerank_enabled = false;
    s.retrieval.intent_provider_enabled = false;
    s.retrieval.query_rewrite_enabled = false;
    s.memory = memory_from_env()?;
    // 路径表实际是否有 int8 副本还取决于全局开关 OCE_VECTOR_QUANT（向量库按「全局 且 路径」生效），
    // 这里同时记下实际生效值，免得 A/B 记录与运行模式不符。
    let vector_quant = std::env::var("OCE_VECTOR_QUANT")
        .map_or(true, |v| !matches!(v.as_str(), "off" | "0" | "false"));
    eprintln!(
        "memory: vector_quant={} vector_quant_paths={} (effective={}) sqlite_idle_release_secs={}",
        vector_quant,
        s.memory.vector_quant_paths,
        vector_quant && s.memory.vector_quant_paths,
        s.memory.sqlite_idle_release_secs
    );
    let memory = s.memory.clone();
    let vector_quant_paths_effective = vector_quant && memory.vector_quant_paths;
    s.validate().map_err(|e| e.to_string())?;
    let dim = s.milvus.dense_dim;
    let sink = Arc::new(AuditSink::default());
    let options = BuildOptions {
        embedder: Some(Arc::new(HashEmbedder { dim })),
        metrics_sink: Some(sink.clone()),
        ..BuildOptions::default()
    };
    let container = Container::build_with(s, Some(dir), options)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Env {
        container,
        sink,
        memory,
        vector_quant_paths_effective,
        _tmp: tmp,
    })
}

// ---------------------------------------------------------------- 索引

struct IndexOutcome {
    summary: Value,
    blob_names: Vec<String>,
}

async fn run_index(
    env: &Env,
    uploads: Vec<BlobUpload>,
    common: &Common,
    totals: &SpanTotals,
) -> Result<IndexOutcome, String> {
    let batches: Vec<Vec<BlobUpload>> = uploads
        .chunks(common.batch.max(1))
        .map(<[BlobUpload]>::to_vec)
        .collect();
    let batches = Arc::new(batches);
    let next = Arc::new(AtomicUsize::new(0));
    let names = Arc::new(Mutex::new(vec![Vec::<String>::new(); batches.len()]));
    let api = env.container.retrieval.clone();
    if let Ok(mut t) = totals.lock() {
        t.clear();
    }
    let start = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..common.concurrency.max(1) {
        let (api, batches, next, names) =
            (api.clone(), batches.clone(), next.clone(), names.clone());
        tasks.push(tokio::spawn(async move {
            loop {
                let i = next.fetch_add(1, Ordering::SeqCst);
                let Some(batch) = batches.get(i) else {
                    return Ok::<(), String>(());
                };
                let result = api
                    .batch_upload(batch.clone(), None)
                    .await
                    .map_err(|e| e.to_string())?;
                if let Ok(mut n) = names.lock() {
                    n[i] = result.blob_names;
                }
            }
        }));
    }
    for t in tasks {
        t.await.map_err(|e| e.to_string())??;
    }
    let elapsed = start.elapsed().as_secs_f64();
    let blob_names: Vec<String> = names.lock().map_err(|e| e.to_string())?.concat();
    if blob_names.len() != uploads.len() {
        return Err("batch_upload 返回的 blob 数与上传数不一致".into());
    }
    let expected = compute_blob_name(&uploads[0].path, &uploads[0].content);
    if blob_names[0] != expected {
        return Err("batch_upload 返回的 blob 名与预期不符".into());
    }
    let (chunks, vector_rows) = count_chunks(env).await;
    let stage_ms: serde_json::Map<String, Value> = totals
        .lock()
        .map_err(|e| e.to_string())?
        .iter()
        .map(|(name, (count, total))| {
            (
                (*name).to_owned(),
                json!({"count": count, "total_ms": round1(total.as_secs_f64() * 1000.0)}),
            )
        })
        .collect();
    Ok(IndexOutcome {
        summary: json!({
            "files": uploads.len(),
            "chunks": chunks,
            "elapsed_s": round3(elapsed),
            "files_per_s": round1(uploads.len() as f64 / elapsed),
            // chunk 按内容寻址去重；向量行按 (blob, chunk) 计，才是检索实际扫描的规模。
            "vector_rows": vector_rows,
            "chunks_per_s": round1(chunks as f64 / elapsed),
            "vector_rows_per_s": round1(vector_rows as f64 / elapsed),
            "stages": stage_ms,
        }),
        blob_names,
    })
}

/// (去重后的 chunk 数, blob-chunk 关联数)，取自监控读模型的索引盘点；取不到时为 -1。
async fn count_chunks(env: &Env) -> (i64, i64) {
    let Ok(report) = env.container.admin.index_inventory().await else {
        return (-1, -1);
    };
    let value = serde_json::to_value(&report).unwrap_or(Value::Null);
    (
        find_i64(&value, "chunk_total").unwrap_or(-1),
        find_i64(&value, "blob_chunk_links").unwrap_or(-1),
    )
}

fn find_i64(value: &Value, key: &str) -> Option<i64> {
    match value {
        Value::Object(map) => map
            .get(key)
            .and_then(Value::as_i64)
            .or_else(|| map.values().find_map(|v| find_i64(v, key))),
        _ => None,
    }
}

// ---------------------------------------------------------------- 检索

fn load_queries(path: &Path) -> Result<Vec<String>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let v: Value = serde_json::from_str(line).map_err(|e| e.to_string())?;
        if let Some(q) = v.get("query").and_then(Value::as_str) {
            out.push(q.to_owned());
        }
    }
    Ok(out)
}

fn pct(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * q).round() as usize;
    round3(sorted[idx.min(sorted.len() - 1)])
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

/// `mode`：`added` 用 added_blobs 声明工作集；`checkpoint` 用 checkpoint 声明。
/// 诊断开关：慢请求阈值（毫秒）。
fn trace_slow_ms() -> Option<f64> {
    std::env::var("OCE_PERF_TRACE_SLOW_MS")
        .ok()
        .and_then(|v| v.parse().ok())
}

/// 最近一条检索审计：(管线总耗时 ms, 各阶段耗时)。
fn sink_last(sink: &AuditSink) -> Option<(i64, Vec<(String, i64)>)> {
    let records = sink.records.lock().ok()?;
    records.last().map(|r| (r.total_ms, r.stages.clone()))
}

async fn run_search_mode(
    env: &Env,
    mode: &str,
    blob_names: &[String],
    queries: &[String],
    concurrency: usize,
    iterations: usize,
) -> Result<Value, String> {
    let api = env.container.retrieval.clone();
    let (checkpoint, added) = if mode == "checkpoint" {
        let cp = api
            .checkpoint(None, blob_names.to_vec(), Vec::new())
            .await
            .map_err(|e| e.to_string())?;
        (Some(cp.new_checkpoint_id), Vec::new())
    } else {
        (None, blob_names.to_vec())
    };
    let checkpoint = Arc::new(checkpoint);
    let added = Arc::new(added);
    // 预热：不计入统计。
    for q in queries.iter().take(5) {
        api.retrieve(q, (*checkpoint).clone(), (*added).clone(), Vec::new())
            .await
            .map_err(|e| e.to_string())?;
    }
    if let Ok(mut r) = env.sink.records.lock() {
        r.clear();
    }
    let work: Arc<Vec<String>> = Arc::new(
        (0..iterations.max(1))
            .flat_map(|_| queries.iter().cloned())
            .collect(),
    );
    let next = Arc::new(AtomicUsize::new(0));
    let lat = Arc::new(Mutex::new(Vec::<f64>::with_capacity(work.len())));
    let errors = Arc::new(AtomicUsize::new(0));
    let start = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..concurrency.max(1) {
        let sink = env.sink.clone();
        let (api, work, next, lat, errors, checkpoint, added) = (
            api.clone(),
            work.clone(),
            next.clone(),
            lat.clone(),
            errors.clone(),
            checkpoint.clone(),
            added.clone(),
        );
        tasks.push(tokio::spawn(async move {
            loop {
                let i = next.fetch_add(1, Ordering::SeqCst);
                let Some(q) = work.get(i) else { return };
                let t = Instant::now();
                let r = api
                    .retrieve(q, (*checkpoint).clone(), (*added).clone(), Vec::new())
                    .await;
                let ms = t.elapsed().as_secs_f64() * 1000.0;
                // 诊断：OCE_PERF_TRACE_SLOW_MS=<阈值> 时打印慢请求（单并发下审计记录与请求一一对应）。
                if let Some(threshold) = trace_slow_ms() {
                    if ms >= threshold {
                        let audit = sink_last(&sink);
                        eprintln!(
                            "slow request {ms:.1}ms (pipeline {:?}ms) stages={:?} query={q:?}",
                            audit.as_ref().map(|a| a.0),
                            audit.map(|a| a.1).unwrap_or_default()
                        );
                    }
                }
                if r.is_ok() {
                    if let Ok(mut l) = lat.lock() {
                        l.push(ms);
                    }
                } else {
                    errors.fetch_add(1, Ordering::SeqCst);
                }
            }
        }));
    }
    for t in tasks {
        t.await.map_err(|e| e.to_string())?;
    }
    let wall = start.elapsed().as_secs_f64();
    let mut lat = lat.lock().map_err(|e| e.to_string())?.clone();
    lat.sort_by(f64::total_cmp);
    let mut stage_sum: BTreeMap<String, i64> = BTreeMap::new();
    let (mut hits, mut total_ms, mut n) = (0i64, 0i64, 0i64);
    if let Ok(records) = env.sink.records.lock() {
        for r in records.iter() {
            n += 1;
            hits += i64::from(r.hit_count);
            total_ms += r.total_ms;
            for (name, ms) in &r.stages {
                *stage_sum.entry(name.clone()).or_default() += ms;
            }
        }
    }
    // 审计阶段耗时是整毫秒，亚毫秒阶段被截成 0；均值按全部记录数摊。
    let stages: serde_json::Map<String, Value> = stage_sum
        .iter()
        .map(|(k, sum)| (k.clone(), json!(round3(*sum as f64 / n.max(1) as f64))))
        .collect();
    Ok(json!({
        "mode": mode,
        "requests": lat.len(),
        "errors": errors.load(Ordering::SeqCst),
        "qps": round1(lat.len() as f64 / wall),
        "p50_ms": pct(&lat, 0.50),
        "p95_ms": pct(&lat, 0.95),
        "p99_ms": pct(&lat, 0.99),
        "max_ms": lat.last().map_or(0.0, |v| round3(*v)),
        "audit_mean_total_ms": round3(total_ms as f64 / n.max(1) as f64),
        "audit_mean_hits": round3(hits as f64 / n.max(1) as f64),
        "audit_stage_mean_ms": stages,
    }))
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let totals: SpanTotals = Arc::default();
    tracing_subscriber::registry()
        .with(SpanTimer {
            totals: totals.clone(),
        })
        .init();
    if let Err(e) = run(cli, totals).await {
        eprintln!("oce-perf 失败: {e}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli, totals: SpanTotals) -> Result<(), String> {
    let (common, search) = match cli.command {
        Cmd::Index(c) => (c, None),
        Cmd::Search {
            common,
            queries,
            search_concurrency,
            iterations,
            reuse_index,
        } => (
            common,
            Some((queries, search_concurrency, iterations, reuse_index)),
        ),
    };
    let corpus_start = Instant::now();
    let files = load_files(&common.repo);
    let uploads = scaled(&files, common.scale);
    eprintln!(
        "corpus_ms={:.0}",
        corpus_start.elapsed().as_secs_f64() * 1000.0
    );
    if uploads.is_empty() {
        return Err("仓库里没有可索引的文件".into());
    }
    eprintln!(
        "语料: {} 个原始文件 x scale {} = {} 个 blob",
        files.len(),
        common.scale,
        uploads.len()
    );
    let env_start = Instant::now();
    let env = build_env(common.data_dir.as_ref()).await?;
    // 装配（含向量库启动加载与迁移）耗时：已有索引的数据目录上主要是向量加载。
    let env_build_ms = round1(env_start.elapsed().as_secs_f64() * 1000.0);
    eprintln!("env_build_ms={env_build_ms}");
    let reuse = search.as_ref().is_some_and(|s| s.3);
    let index = if reuse {
        let blob_names = uploads
            .iter()
            .map(|u| compute_blob_name(&u.path, &u.content))
            .collect();
        IndexOutcome {
            summary: Value::Null,
            blob_names,
        }
    } else {
        run_index(&env, uploads, &common, &totals).await?
    };
    let mut out = json!({
        "command": if search.is_some() { "search" } else { "index" },
        "repo": common.repo.file_name().map(|n| n.to_string_lossy().into_owned()),
        "scale": common.scale,
        "batch": common.batch,
        "index_concurrency": common.concurrency,
        "env_build_ms": env_build_ms,
        "memory": env.memory,
        "vector_quant_paths_effective": env.vector_quant_paths_effective,
        "index": index.summary,
    });
    if let Some((queries, concurrency, iterations, _)) = search {
        let queries = load_queries(&queries)?;
        let mut modes = Vec::new();
        for mode in ["added", "checkpoint"] {
            let r = run_search_mode(
                &env,
                mode,
                &index.blob_names,
                &queries,
                concurrency,
                iterations,
            )
            .await?;
            eprintln!("{r}");
            modes.push(r);
        }
        out["search_concurrency"] = json!(concurrency);
        out["iterations"] = json!(iterations);
        out["queries"] = json!(queries.len());
        out["search"] = Value::Array(modes);
    }
    println!("{out}");
    env.container.shutdown().await;
    Ok(())
}
