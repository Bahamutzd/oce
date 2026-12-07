//! 嵌入式向量存储：SQLite 文件持久化 + 内存暴力 cosine 检索。
//!
//! 向量在内存里保存 L2 归一化后的副本（检索即点积），SQLite 里保存原始向量（f32 小端）。
//! 写入顺序为「先 SQLite、后内存」，落盘失败时内存不会领先于磁盘。

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use oce_core::ports::{PathDoc, PathSearchStore, SearchStore, VectorIndex, VectorItem};
use oce_core::reports::{VectorCollectionStat, VectorStoreStat};
use oce_core::search::{PathSearchResult, SearchHit};
use oce_core::{OceError, OceResult};
use rayon::prelude::*;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row as _, SqlitePool};

const CHUNKS_TABLE: &str = "chunks";
const PATHS_TABLE: &str = "paths";
/// SQLite 绑定参数上限保守取值。
const DELETE_BATCH: usize = 500;

fn infra(context: &str, e: impl std::fmt::Display) -> OceError {
    OceError::Infrastructure(format!("{context}: {e}"))
}

// ------------------------------------------------------------------ 向量工具

fn normalized(v: &[f32]) -> Vec<f32> {
    let norm = dot(v, v).sqrt();
    if norm > 0.0 {
        v.iter().map(|x| x / norm).collect()
    } else {
        v.to_vec()
    }
}

/// 8 路累加器写法让编译器能自动向量化（单累加器的浮点求和因结合律限制无法向量化）。
fn dot(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; 8];
    let (ac, bc) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ar, br) = (ac.remainder(), bc.remainder());
    for (x, y) in ac.zip(bc) {
        for i in 0..8 {
            acc[i] += x[i] * y[i];
        }
    }
    let tail: f32 = ar.iter().zip(br).map(|(x, y)| x * y).sum();
    acc.iter().sum::<f32>() + tail
}

fn encode_vector(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn decode_vector(bytes: &[u8]) -> Vec<f32> {
    bytes
        .chunks_exact(4)
        .map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
        .collect()
}

// ------------------------------------------------------------------ 内存表

struct Row<M> {
    blob_name: String,
    vector: Vec<f32>,
    meta: M,
}

struct Table<M> {
    rows: HashMap<String, Row<M>>,
    by_blob: HashMap<String, HashSet<String>>,
}

impl<M> Default for Table<M> {
    fn default() -> Self {
        Self {
            rows: HashMap::new(),
            by_blob: HashMap::new(),
        }
    }
}

impl<M: Sync> Table<M> {
    fn upsert(&mut self, id: String, blob_name: String, vector: Vec<f32>, meta: M) {
        if let Some(old) = self.rows.get(&id) {
            if old.blob_name != blob_name {
                if let Some(set) = self.by_blob.get_mut(&old.blob_name) {
                    set.remove(&id);
                }
            }
        }
        self.by_blob
            .entry(blob_name.clone())
            .or_default()
            .insert(id.clone());
        self.rows.insert(
            id,
            Row {
                blob_name,
                vector: normalized(&vector),
                meta,
            },
        );
    }

    fn remove_blobs(&mut self, blob_names: &[String]) {
        for blob in blob_names {
            if let Some(ids) = self.by_blob.remove(blob) {
                for id in ids {
                    self.rows.remove(&id);
                }
            }
        }
    }

    /// 返回按 cosine 降序的 (分数, 主键, 行)；`allowed=Some(&[])` 返回空。
    fn top_k(
        &self,
        query: &[f32],
        allowed: Option<&[String]>,
        k: usize,
    ) -> Vec<(f32, &String, &Row<M>)> {
        if k == 0 {
            return Vec::new();
        }
        let candidates: Vec<(&String, &Row<M>)> = match allowed {
            None => self.rows.iter().collect(),
            Some(blobs) => {
                let unique: HashSet<&String> = blobs.iter().collect();
                unique
                    .into_iter()
                    .filter_map(|b| self.by_blob.get(b))
                    .flatten()
                    .filter_map(|id| self.rows.get_key_value(id))
                    .collect()
            }
        };
        let mut scored: Vec<(f32, &String, &Row<M>)> = candidates
            .into_par_iter()
            .map(|(id, row)| (dot(query, &row.vector), id, row))
            .collect();
        // 分数相同按主键排序，保证结果确定。
        let cmp = |a: &(f32, &String, &Row<M>), b: &(f32, &String, &Row<M>)| {
            b.0.total_cmp(&a.0).then_with(|| a.1.cmp(b.1))
        };
        if scored.len() > k {
            scored.select_nth_unstable_by(k - 1, cmp);
            scored.truncate(k);
        }
        scored.sort_by(cmp);
        scored
    }
}

struct ChunkMeta {
    content_hash: String,
    content: String,
    path: String,
    start_line: u32,
    end_line: u32,
}

struct PathMeta {
    path: String,
    path_document: String,
}

#[derive(Default)]
struct State {
    chunks: Table<ChunkMeta>,
    paths: Table<PathMeta>,
}

// ------------------------------------------------------------------ 存储

/// 个人模式向量存储，克隆开销为一次 `Arc` 计数。
#[derive(Clone)]
pub struct EmbeddedVectorStore {
    pool: SqlitePool,
    state: Arc<RwLock<State>>,
    /// 串行化写入，避免「SQLite 已写、内存次序相反」的交错。
    write_gate: Arc<tokio::sync::Mutex<()>>,
    path: PathBuf,
    dim: usize,
}

impl EmbeddedVectorStore {
    /// 打开（不存在则创建）SQLite 文件并把全部向量载入内存。
    pub async fn open(path: impl AsRef<Path>, dim: usize) -> OceResult<Self> {
        let path = path.as_ref().to_path_buf();
        let options = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal);
        // 单连接：写入本就串行，也避免多连接的锁竞争。
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .map_err(|e| infra("打开向量库失败", e))?;
        for ddl in [
            "CREATE TABLE IF NOT EXISTS chunks (chunk_id TEXT PRIMARY KEY, content_hash TEXT NOT NULL, \
             content TEXT NOT NULL, blob_name TEXT NOT NULL, path TEXT NOT NULL, \
             start_line INTEGER NOT NULL, end_line INTEGER NOT NULL, vector BLOB NOT NULL)",
            "CREATE INDEX IF NOT EXISTS idx_chunks_blob ON chunks(blob_name)",
            "CREATE TABLE IF NOT EXISTS paths (path_id TEXT PRIMARY KEY, blob_name TEXT NOT NULL, \
             path TEXT NOT NULL, path_document TEXT NOT NULL, vector BLOB NOT NULL)",
            "CREATE INDEX IF NOT EXISTS idx_paths_blob ON paths(blob_name)",
        ] {
            sqlx::query(ddl)
                .execute(&pool)
                .await
                .map_err(|e| infra("初始化向量库表失败", e))?;
        }
        let store = Self {
            pool,
            state: Arc::new(RwLock::new(State::default())),
            write_gate: Arc::new(tokio::sync::Mutex::new(())),
            path,
            dim,
        };
        store.load().await?;
        Ok(store)
    }

    async fn load(&self) -> OceResult<()> {
        let chunk_rows = sqlx::query(
            "SELECT chunk_id, content_hash, content, blob_name, path, start_line, end_line, vector FROM chunks",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|e| infra("加载 chunks 向量失败", e))?;
        let path_rows =
            sqlx::query("SELECT path_id, blob_name, path, path_document, vector FROM paths")
                .fetch_all(&self.pool)
                .await
                .map_err(|e| infra("加载 paths 向量失败", e))?;

        let mut state = State::default();
        let mut skipped = 0usize;
        for r in chunk_rows {
            let vector = decode_vector(&r.get::<Vec<u8>, _>("vector"));
            if vector.len() != self.dim {
                skipped += 1;
                continue;
            }
            state.chunks.upsert(
                r.get("chunk_id"),
                r.get("blob_name"),
                vector,
                ChunkMeta {
                    content_hash: r.get("content_hash"),
                    content: r.get("content"),
                    path: r.get("path"),
                    start_line: r.get::<i64, _>("start_line") as u32,
                    end_line: r.get::<i64, _>("end_line") as u32,
                },
            );
        }
        for r in path_rows {
            let vector = decode_vector(&r.get::<Vec<u8>, _>("vector"));
            if vector.len() != self.dim {
                skipped += 1;
                continue;
            }
            state.paths.upsert(
                r.get("path_id"),
                r.get("blob_name"),
                vector,
                PathMeta {
                    path: r.get("path"),
                    path_document: r.get("path_document"),
                },
            );
        }
        if skipped > 0 {
            tracing::warn!(
                skipped,
                dim = self.dim,
                "向量维度与配置不符，已跳过（可能更换了 embedding 模型）"
            );
        }
        *self
            .state
            .write()
            .map_err(|_| infra("向量库状态", "锁已中毒"))? = state;
        Ok(())
    }

    fn check_dim(&self, v: &[f32]) -> OceResult<()> {
        if v.len() != self.dim {
            return Err(OceError::Domain(format!(
                "向量维度不匹配：期望 {}，实际 {}",
                self.dim,
                v.len()
            )));
        }
        Ok(())
    }

    async fn delete_rows(&self, table: &str, blob_names: &[String]) -> OceResult<()> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| infra("开启事务失败", e))?;
        for batch in blob_names.chunks(DELETE_BATCH) {
            let marks = vec!["?"; batch.len()].join(",");
            let sql = format!("DELETE FROM {table} WHERE blob_name IN ({marks})");
            let mut q = sqlx::query(&sql);
            for b in batch {
                q = q.bind(b);
            }
            q.execute(&mut *tx)
                .await
                .map_err(|e| infra("删除向量失败", e))?;
        }
        tx.commit().await.map_err(|e| infra("提交删除失败", e))
    }

    /// 在阻塞线程里执行 CPU 密集的检索，不占用 tokio worker。
    async fn blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce(&State) -> T + Send + 'static,
    ) -> OceResult<T> {
        let state = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let guard = state.read().map_err(|_| infra("向量库状态", "锁已中毒"))?;
            Ok(f(&guard))
        })
        .await
        .map_err(|e| infra("向量检索任务失败", e))?
    }

    /// 仅测试用：绕过 SQLite 直接填充内存（性能冒烟需要 10 万条大向量）。
    #[cfg(test)]
    fn insert_memory_only(&self, items: Vec<VectorItem>) {
        if let Ok(mut st) = self.state.write() {
            for it in items {
                st.chunks.upsert(
                    it.chunk_id,
                    it.blob_name,
                    it.dense_vector,
                    ChunkMeta {
                        content_hash: it.content_hash,
                        content: it.content,
                        path: it.path,
                        start_line: it.start_line,
                        end_line: it.end_line,
                    },
                );
            }
        }
    }
}

#[async_trait]
impl SearchStore for EmbeddedVectorStore {
    async fn search(
        &self,
        _query: &str,
        query_vector: &[f32],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
        vector_threshold: f64,
    ) -> OceResult<Vec<SearchHit>> {
        if matches!(allowed_blob_names, Some([])) {
            return Ok(Vec::new());
        }
        self.check_dim(query_vector)?;
        let q = normalized(query_vector);
        let allowed = allowed_blob_names.map(<[String]>::to_vec);
        self.blocking(move |st| {
            st.chunks
                .top_k(&q, allowed.as_deref(), top_k)
                .into_iter()
                .filter(|(score, _, _)| f64::from(*score) >= vector_threshold)
                .map(|(score, _, row)| SearchHit {
                    blob_name: row.blob_name.clone(),
                    path: row.meta.path.clone(),
                    content: row.meta.content.clone(),
                    score: f64::from(score),
                    content_hash: row.meta.content_hash.clone(),
                    start_line: row.meta.start_line,
                    end_line: row.meta.end_line,
                })
                .collect()
        })
        .await
    }
}

#[async_trait]
impl VectorIndex for EmbeddedVectorStore {
    async fn upsert(&self, items: &[VectorItem]) -> OceResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        for it in items {
            self.check_dim(&it.dense_vector)?;
        }
        let _gate = self.write_gate.lock().await;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| infra("开启事务失败", e))?;
        for it in items {
            sqlx::query(
                "INSERT OR REPLACE INTO chunks \
                 (chunk_id, content_hash, content, blob_name, path, start_line, end_line, vector) \
                 VALUES (?,?,?,?,?,?,?,?)",
            )
            .bind(&it.chunk_id)
            .bind(&it.content_hash)
            .bind(&it.content)
            .bind(&it.blob_name)
            .bind(&it.path)
            .bind(i64::from(it.start_line))
            .bind(i64::from(it.end_line))
            .bind(encode_vector(&it.dense_vector))
            .execute(&mut *tx)
            .await
            .map_err(|e| infra("写入 chunk 向量失败", e))?;
        }
        tx.commit().await.map_err(|e| infra("提交写入失败", e))?;
        let mut st = self
            .state
            .write()
            .map_err(|_| infra("向量库状态", "锁已中毒"))?;
        for it in items {
            st.chunks.upsert(
                it.chunk_id.clone(),
                it.blob_name.clone(),
                it.dense_vector.clone(),
                ChunkMeta {
                    content_hash: it.content_hash.clone(),
                    content: it.content.clone(),
                    path: it.path.clone(),
                    start_line: it.start_line,
                    end_line: it.end_line,
                },
            );
        }
        Ok(())
    }

    async fn delete(&self, blob_names: &[String]) -> OceResult<()> {
        if blob_names.is_empty() {
            return Ok(());
        }
        let _gate = self.write_gate.lock().await;
        self.delete_rows(CHUNKS_TABLE, blob_names).await?;
        self.state
            .write()
            .map_err(|_| infra("向量库状态", "锁已中毒"))?
            .chunks
            .remove_blobs(blob_names);
        Ok(())
    }

    async fn stats(&self) -> OceResult<VectorStoreStat> {
        let (chunk_rows, chunk_bytes, path_rows, path_bytes) = {
            let st = self
                .state
                .read()
                .map_err(|_| infra("向量库状态", "锁已中毒"))?;
            let vec_bytes = (self.dim * 4) as i64;
            let cb: i64 = st
                .chunks
                .rows
                .iter()
                .map(|(id, r)| {
                    vec_bytes
                        + (id.len()
                            + r.blob_name.len()
                            + r.meta.content.len()
                            + r.meta.path.len()
                            + r.meta.content_hash.len()) as i64
                })
                .sum();
            let pb: i64 = st
                .paths
                .rows
                .iter()
                .map(|(id, r)| {
                    vec_bytes
                        + (id.len()
                            + r.blob_name.len()
                            + r.meta.path.len()
                            + r.meta.path_document.len()) as i64
                })
                .sum();
            (
                st.chunks.rows.len() as i64,
                cb,
                st.paths.rows.len() as i64,
                pb,
            )
        };
        let file_bytes = std::fs::metadata(&self.path)
            .map(|m| m.len() as i64)
            .unwrap_or(0);
        Ok(VectorStoreStat {
            mode: "embedded".to_owned(),
            collections: vec![
                VectorCollectionStat {
                    name: CHUNKS_TABLE.to_owned(),
                    rows: chunk_rows,
                    est_bytes: chunk_bytes,
                },
                VectorCollectionStat {
                    name: PATHS_TABLE.to_owned(),
                    rows: path_rows,
                    est_bytes: path_bytes,
                },
            ],
            file_bytes,
            error: None,
        })
    }
}

#[async_trait]
impl PathSearchStore for EmbeddedVectorStore {
    async fn search_paths(
        &self,
        query_vector: &[f32],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
    ) -> OceResult<Vec<PathSearchResult>> {
        if matches!(allowed_blob_names, Some([])) {
            return Ok(Vec::new());
        }
        self.check_dim(query_vector)?;
        let q = normalized(query_vector);
        let allowed = allowed_blob_names.map(<[String]>::to_vec);
        self.blocking(move |st| {
            st.paths
                .top_k(&q, allowed.as_deref(), top_k)
                .into_iter()
                .map(|(score, _, row)| PathSearchResult {
                    path: row.meta.path.clone(),
                    blob_name: row.blob_name.clone(),
                    score: f64::from(score),
                })
                .collect()
        })
        .await
    }

    async fn insert(&self, path_docs: &[PathDoc]) -> OceResult<usize> {
        if path_docs.is_empty() {
            return Ok(0);
        }
        for d in path_docs {
            self.check_dim(&d.path_vector)?;
        }
        let _gate = self.write_gate.lock().await;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| infra("开启事务失败", e))?;
        for d in path_docs {
            sqlx::query(
                "INSERT OR REPLACE INTO paths (path_id, blob_name, path, path_document, vector) \
                 VALUES (?,?,?,?,?)",
            )
            .bind(&d.path_id)
            .bind(&d.blob_name)
            .bind(&d.path)
            .bind(&d.path_document)
            .bind(encode_vector(&d.path_vector))
            .execute(&mut *tx)
            .await
            .map_err(|e| infra("写入路径向量失败", e))?;
        }
        tx.commit().await.map_err(|e| infra("提交写入失败", e))?;
        let mut st = self
            .state
            .write()
            .map_err(|_| infra("向量库状态", "锁已中毒"))?;
        for d in path_docs {
            st.paths.upsert(
                d.path_id.clone(),
                d.blob_name.clone(),
                d.path_vector.clone(),
                PathMeta {
                    path: d.path.clone(),
                    path_document: d.path_document.clone(),
                },
            );
        }
        Ok(path_docs.len())
    }

    async fn delete_by_blob_names(&self, blob_names: &[String]) -> OceResult<()> {
        if blob_names.is_empty() {
            return Ok(());
        }
        let _gate = self.write_gate.lock().await;
        self.delete_rows(PATHS_TABLE, blob_names).await?;
        self.state
            .write()
            .map_err(|_| infra("向量库状态", "锁已中毒"))?
            .paths
            .remove_blobs(blob_names);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    /// 确定性伪随机（xorshift），避免引入 rand 依赖。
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

    fn blob(n: usize) -> String {
        format!("{n:064x}")
    }

    fn item(id: &str, blob_name: &str, v: Vec<f32>) -> VectorItem {
        VectorItem {
            chunk_id: id.into(),
            content_hash: format!("h-{id}"),
            content: format!("content {id}"),
            blob_name: blob_name.into(),
            path: format!("src/{id}.rs"),
            start_line: 3,
            end_line: 9,
            dense_vector: v,
        }
    }

    async fn open(dir: &tempfile::TempDir, dim: usize) -> EmbeddedVectorStore {
        EmbeddedVectorStore::open(dir.path().join("v.db"), dim)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn upsert_overwrite_and_search_fields() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir, 3).await;
        let b = blob(1);
        s.upsert(&[item("c1", &b, vec![1.0, 0.0, 0.0])])
            .await
            .unwrap();
        // 同主键覆盖：向量与内容都更新，行数不增长。
        let mut again = item("c1", &b, vec![0.0, 1.0, 0.0]);
        again.content = "new".into();
        s.upsert(&[again]).await.unwrap();
        let hits = s.search("q", &[0.0, 5.0, 0.0], None, 5, 0.1).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].content, "new");
        assert!((hits[0].score - 1.0).abs() < 1e-6);
        assert_eq!((hits[0].start_line, hits[0].end_line), (3, 9));
        assert_eq!(hits[0].path, "src/c1.rs");
        assert_eq!(s.stats().await.unwrap().collections[0].rows, 1);
    }

    #[tokio::test]
    async fn delete_filter_threshold_and_empty_scope() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir, 2).await;
        let (b1, b2) = (blob(1), blob(2));
        s.upsert(&[
            item("a", &b1, vec![1.0, 0.0]),
            item("b", &b2, vec![1.0, 0.1]),
            item("c", &b2, vec![0.0, 1.0]),
        ])
        .await
        .unwrap();
        let q = [1.0, 0.0];
        assert_eq!(s.search("", &q, None, 10, -1.0).await.unwrap().len(), 3);
        assert!(
            s.search("", &q, Some(&[]), 10, -1.0)
                .await
                .unwrap()
                .is_empty()
        );
        let only_b2 = s
            .search("", &q, Some(std::slice::from_ref(&b2)), 10, -1.0)
            .await
            .unwrap();
        assert_eq!(only_b2.len(), 2);
        assert!(only_b2.iter().all(|h| h.blob_name == b2));
        // 阈值 0.5 过滤掉与查询正交的 c。
        let th = s.search("", &q, None, 10, 0.5).await.unwrap();
        assert_eq!(th.len(), 2);
        s.delete(std::slice::from_ref(&b2)).await.unwrap();
        let rest = s.search("", &q, None, 10, -1.0).await.unwrap();
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].blob_name, b1);
        assert!(
            s.search("", &q, Some(&[b2]), 10, -1.0)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn persists_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = open(&dir, 2).await;
            s.upsert(&[
                item("a", &blob(1), vec![1.0, 0.0]),
                item("b", &blob(2), vec![0.0, 1.0]),
            ])
            .await
            .unwrap();
            s.delete(&[blob(2)]).await.unwrap();
            PathSearchStore::insert(
                &s,
                &[PathDoc {
                    path_id: "p1".into(),
                    blob_name: blob(1),
                    path: "a.rs".into(),
                    path_document: "doc".into(),
                    path_vector: vec![0.0, 1.0],
                }],
            )
            .await
            .unwrap();
        }
        let s = open(&dir, 2).await;
        let hits = s.search("", &[1.0, 0.0], None, 10, 0.0).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].blob_name, blob(1));
        let paths = s.search_paths(&[0.0, 1.0], None, 5).await.unwrap();
        assert_eq!(paths.len(), 1);
        let st = s.stats().await.unwrap();
        assert_eq!(st.mode, "embedded");
        assert_eq!(st.collections[1].rows, 1);
        assert!(st.file_bytes > 0);
    }

    #[tokio::test]
    async fn top_k_matches_naive() {
        let dir = tempfile::tempdir().unwrap();
        let dim = 16;
        let s = open(&dir, dim).await;
        let mut rng = Rng(0x9E3779B97F4A7C15);
        let data: Vec<Vec<f32>> = (0..300).map(|_| rng.vec(dim)).collect();
        let items: Vec<VectorItem> = data
            .iter()
            .enumerate()
            .map(|(i, v)| item(&format!("c{i:04}"), &blob(i % 7), v.clone()))
            .collect();
        s.upsert(&items).await.unwrap();
        let q = rng.vec(dim);
        let allowed = vec![blob(1), blob(3)];
        let cos = |a: &[f32], b: &[f32]| {
            let d: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
            let na: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
            let nb: f32 = b.iter().map(|x| x * x).sum::<f32>().sqrt();
            f64::from(d / (na * nb))
        };
        let mut naive: Vec<(f64, String)> = data
            .iter()
            .enumerate()
            .filter(|(i, _)| [1, 3].contains(&(i % 7)))
            .map(|(i, v)| (cos(&q, v), format!("c{i:04}")))
            .collect();
        naive.sort_by(|a, b| b.0.total_cmp(&a.0));
        let hits = s.search("", &q, Some(&allowed), 10, -2.0).await.unwrap();
        assert_eq!(hits.len(), 10);
        for (h, (score, id)) in hits.iter().zip(&naive) {
            assert!((h.score - score).abs() < 1e-5);
            assert_eq!(h.content, format!("content {id}"));
        }
        assert!(s.search("", &q, None, 0, -2.0).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn path_search_filter_and_delete() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir, 2).await;
        let mk = |id: &str, b: String, v: Vec<f32>| PathDoc {
            path_id: id.into(),
            blob_name: b,
            path: format!("{id}.rs"),
            path_document: "d".into(),
            path_vector: v,
        };
        let n = PathSearchStore::insert(
            &s,
            &[
                mk("x", blob(1), vec![1.0, 0.0]),
                mk("y", blob(2), vec![0.9, 0.1]),
            ],
        )
        .await
        .unwrap();
        assert_eq!(n, 2);
        let all = s.search_paths(&[1.0, 0.0], None, 5).await.unwrap();
        assert_eq!(all[0].path, "x.rs");
        assert!(
            s.search_paths(&[1.0, 0.0], Some(&[]), 5)
                .await
                .unwrap()
                .is_empty()
        );
        let only = s
            .search_paths(&[1.0, 0.0], Some(&[blob(2)]), 5)
            .await
            .unwrap();
        assert_eq!(only.len(), 1);
        s.delete_by_blob_names(&[blob(1)]).await.unwrap();
        assert_eq!(s.search_paths(&[1.0, 0.0], None, 5).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn rejects_dimension_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir, 3).await;
        assert!(s.upsert(&[item("a", &blob(1), vec![1.0])]).await.is_err());
        assert!(s.search("", &[1.0], None, 1, 0.0).await.is_err());
    }

    #[tokio::test]
    async fn perf_smoke_100k_x_1024() {
        let dir = tempfile::tempdir().unwrap();
        let dim = 1024;
        let s = open(&dir, dim).await;
        let mut rng = Rng(42);
        let items: Vec<VectorItem> = (0..100_000)
            .map(|i| item(&format!("c{i}"), &blob(i % 100), rng.vec(dim)))
            .collect();
        s.insert_memory_only(items);
        let q = rng.vec(dim);
        let t = Instant::now();
        let hits = s.search("", &q, None, 50, -2.0).await.unwrap();
        println!("10 万条 x 1024 维检索一次耗时：{:?}", t.elapsed());
        assert_eq!(hits.len(), 50);
        assert!(hits.windows(2).all(|w| w[0].score >= w[1].score));
    }
}
