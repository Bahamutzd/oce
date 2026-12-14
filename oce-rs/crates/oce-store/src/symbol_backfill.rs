//! 符号存量回填的存储层：从库里已存的 chunk 正文重写 `symbol_occurrences`，不重新切块、不重新嵌入。
//!
//! 提取规则改动以后（`oce_chunk::SYMBOL_RULES_VERSION`），存量 blob 的符号还是旧规则的结果。chunk 正文就在
//! `chunks.content`（按 content_hash），出现位置在 `blob_chunks`，所以只要按 blob 重新跑一遍提取：
//! 本模块按 `blob_name` 升序分批读出 blob 快照（路径、按 chunk 顺序的正文与行区间、现有符号行），
//! 上层（持有提取规则的 oce-app）重新提取后，[`SymbolBackfillStore::rewrite_batch`] 在一个短写事务里重写这批 blob：
//! - 事务里先核对这批 blob 的 chunk 列表仍与快照一致；不一致说明期间被重新索引（新代码写入的就是新规则的符号）
//!   或被删除，跳过；
//! - 新旧符号完全相同的 blob 不写（Python、文档类文件大多如此），减少 WAL 与三个索引的维护；
//! - 游标与计数和该批的重写在同一事务里提交：停机、崩溃后从游标续跑，最多重做一批，结果幂等。
//!
//! 进度放在派生的小表 `symbol_backfill_meta`（`k` 主键、文本 `v`、整数 `n`），与 `ident_sig_*` 一样
//! `CREATE TABLE IF NOT EXISTS`、不进迁移：旧版本二进制不认识它也不受影响，可直接回退。
//! 多进程共享数据库时，表里带租约的 `lock` 行保证同一时刻只有一个回填者。

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;

use chrono::Utc;
use oce_core::symbols::SymbolOccurrence;
use oce_core::{OceError, OceResult};
use oce_db::DbPool;
use sqlx::{QueryBuilder, Row};
use tokio::sync::OnceCell;

use crate::conn::{
    self, Conn, IN_BATCH, Tx, WalCheckpointer, batches, on, pg_lock_rows, push_in_list,
    rows_per_batch, shrink, to_u32, with_pool_conn,
};

const META: &str = "symbol_backfill_meta";

/// 累加型进度计数（`n` 列），与 [`BackfillProgress`] 的同名字段对应。
const COUNTERS: [&str; 6] = [
    "processed_blobs",
    "rewritten_blobs",
    "unchanged_blobs",
    "skipped_blobs",
    "deleted_rows",
    "inserted_rows",
];

/// 一行符号的比较键：(identifier, content_hash, kind, start_line, end_line)。
type SymbolKey = (String, String, String, u32, u32);

/// 快照里的一个 chunk 出现位置（按 `chunk_index` 排序）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillChunk {
    pub content_hash: String,
    pub start_line: u32,
    pub end_line: u32,
    pub content: String,
}

/// 一个 blob 的回填快照。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillBlob {
    pub blob_name: String,
    pub path: String,
    /// 按 `chunk_index` 排序；没有 chunk（空文件、二进制、尚未切块）时为空。
    pub chunks: Vec<BackfillChunk>,
    /// 读快照时已有的符号行。
    existing: BTreeSet<SymbolKey>,
}

impl BackfillBlob {
    /// 读快照时这个 blob 已有的符号行数。
    pub fn existing_rows(&self) -> usize {
        self.existing.len()
    }

    fn chunk_keys(&self) -> Vec<(String, u32, u32)> {
        self.chunks
            .iter()
            .map(|c| (c.content_hash.clone(), c.start_line, c.end_line))
            .collect()
    }
}

/// `symbol_occurrences` 的一行（[`SymbolBackfillStore::symbol_rows`] 导出用）。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SymbolRow {
    pub blob_name: String,
    pub identifier: String,
    pub content_hash: String,
    pub kind: String,
    pub start_line: u32,
    pub end_line: u32,
}

/// 持久化的回填进度（`symbol_backfill_meta`）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackfillProgress {
    /// 库里全部 blob 已按哪个规则版本重写完。
    pub done_version: Option<i64>,
    /// 进行中（或最近一轮）的目标规则版本。
    pub target_version: Option<i64>,
    /// 进行中一轮的游标：已处理到的最后一个 blob_name（不含它之前的）。
    pub cursor: Option<String>,
    pub processed_blobs: i64,
    pub rewritten_blobs: i64,
    pub unchanged_blobs: i64,
    pub skipped_blobs: i64,
    pub deleted_rows: i64,
    pub inserted_rows: i64,
    /// 本轮开始 / 最近一次完成的时间（RFC 3339）。
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
}

/// 一批的重写结果。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BatchOutcome {
    /// 符号有变化、已重写的 blob 数。
    pub rewritten: usize,
    /// 新旧符号相同、未写的 blob 数。
    pub unchanged: usize,
    /// chunk 列表在快照之后变了（被重新索引或删除）、跳过的 blob 数。
    pub skipped: usize,
    pub deleted_rows: u64,
    pub inserted_rows: u64,
}

/// 本进程与回填锁的关系。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lease {
    /// 没有用锁（从未 `try_lock`，或已 `unlock`）：重写与完成不校验（单进程直接调用存储层的场景）。
    Unused,
    /// 持有令牌（`lock` 行的 `n`）：每次重写与完成都在同一事务里校验令牌仍是自己的。
    Held(i64),
    /// 续租时发现已被别的进程接管：之后的重写与完成一律拒绝。
    Lost,
}

/// 租约失效（被别的进程接管）时重写与完成返回的错误，上层据此停止本轮而不是重试。
pub fn is_lease_lost(error: &OceError) -> bool {
    matches!(error, OceError::Conflict(msg) if msg.starts_with(LEASE_LOST))
}

const LEASE_LOST: &str = "symbol backfill lease lost";

/// 符号回填的存储操作。构造无副作用；进度表在第一次使用时创建。
pub struct SymbolBackfillStore {
    pool: DbPool,
    table_ready: OnceCell<()>,
    checkpointer: WalCheckpointer,
    /// 本进程与回填锁的关系（见 [`Lease`]）。
    lease: std::sync::Mutex<Lease>,
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0))
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::from(d.subsec_micros()))
}

impl SymbolBackfillStore {
    pub fn new(pool: DbPool) -> Self {
        Self {
            pool,
            table_ready: OnceCell::new(),
            checkpointer: WalCheckpointer::default(),
            lease: std::sync::Mutex::new(Lease::Unused),
        }
    }

    /// 建表；只缓存成功（短暂的 SQLITE_BUSY 不让回填永久不可用）。
    async fn ensure_table(&self) -> OceResult<()> {
        self.table_ready
            .get_or_try_init(|| async {
                let sql = format!(
                    "CREATE TABLE IF NOT EXISTS {META} (k TEXT PRIMARY KEY, v TEXT, n BIGINT NOT NULL DEFAULT 0)"
                );
                match &self.pool {
                    DbPool::Sqlite(p) => sqlx::query(&sql).execute(p).await.map(|_| ()),
                    DbPool::Postgres(p) => sqlx::query(&sql).execute(p).await.map(|_| ()),
                }
                .map_err(conn::db_err)
            })
            .await
            .map(|_| ())
    }

    /// 读取持久化进度。
    pub async fn progress(&self) -> OceResult<BackfillProgress> {
        self.ensure_table().await?;
        let sql = format!("SELECT k, v, n FROM {META}");
        let rows: Vec<(String, Option<String>, i64)> = with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                let rows = sqlx::query(&sql).fetch_all(&mut *c).await?;
                let mut parsed = Vec::with_capacity(rows.len());
                for r in rows {
                    parsed.push((r.try_get("k")?, r.try_get("v")?, r.try_get("n")?));
                }
                Ok::<_, sqlx::Error>(parsed)
            })?
        });
        let mut p = BackfillProgress::default();
        for (k, v, n) in rows {
            match k.as_str() {
                "done_version" => p.done_version = Some(n),
                "target_version" => p.target_version = Some(n),
                "cursor" => p.cursor = v,
                "processed_blobs" => p.processed_blobs = n,
                "rewritten_blobs" => p.rewritten_blobs = n,
                "unchanged_blobs" => p.unchanged_blobs = n,
                "skipped_blobs" => p.skipped_blobs = n,
                "deleted_rows" => p.deleted_rows = n,
                "inserted_rows" => p.inserted_rows = n,
                "started_at" => p.started_at = v,
                "finished_at" => p.finished_at = v,
                _ => {}
            }
        }
        Ok(p)
    }

    /// 开始或续跑一轮：目标版本与进行中的一致且未要求重来时原样续跑（返回已有游标与计数）；
    /// 否则清空游标与计数、记下目标版本与开始时间。`restart` 同时清掉 `done_version`，
    /// 这样强制重跑被中断后，下次启动仍会自动续跑。
    pub async fn begin(&self, target: i64, restart: bool) -> OceResult<BackfillProgress> {
        let progress = self.progress().await?;
        if !restart && progress.target_version == Some(target) && progress.cursor.is_some() {
            return Ok(progress);
        }
        let mut keys: Vec<String> = COUNTERS.iter().map(|k| (*k).to_owned()).collect();
        keys.extend(["cursor".to_owned(), "finished_at".to_owned()]);
        if restart {
            keys.push("done_version".to_owned());
        }
        let started = Utc::now().to_rfc3339();
        with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(format!("DELETE FROM {META} WHERE k IN "));
                push_in_list(&mut qb, &keys);
                qb.build().execute(&mut *c).await?;
                let mut qb =
                    QueryBuilder::<Db>::new(format!("INSERT INTO {META} (k, v, n) VALUES "));
                qb.push("('target_version', NULL, ")
                    .push_bind(target)
                    .push("), ('started_at', ")
                    .push_bind(started.as_str())
                    .push(", 0) ON CONFLICT (k) DO UPDATE SET v = excluded.v, n = excluded.n");
                qb.build().execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        });
        self.progress().await
    }

    /// 一轮全部完成：记下已完成的规则版本与完成时间，删除游标（计数保留，作为最近一轮的记录）。
    /// 与租约校验在同一写事务里：失去回填锁的旧任务写不下完成标记。
    pub async fn finish(&self, target: i64) -> OceResult<()> {
        self.ensure_table().await?;
        let finished = Utc::now().to_rfc3339();
        let mut tx = conn::begin(&self.pool).await?;
        let result = self.finish_in(&mut tx, target, &finished).await;
        self.end_tx(tx, result).await
    }

    async fn finish_in(&self, tx: &mut Tx, target: i64, finished: &str) -> OceResult<()> {
        let mut conn = tx.conn();
        self.check_lease(&mut conn).await?;
        on!(&mut conn, |c, Db| {
            let mut qb = QueryBuilder::<Db>::new(format!("INSERT INTO {META} (k, v, n) VALUES "));
            qb.push("('done_version', NULL, ")
                .push_bind(target)
                .push("), ('finished_at', ")
                .push_bind(finished)
                .push(", 0) ON CONFLICT (k) DO UPDATE SET v = excluded.v, n = excluded.n");
            qb.build().execute(&mut *c).await?;
            sqlx::query(&format!("DELETE FROM {META} WHERE k = 'cursor'"))
                .execute(&mut *c)
                .await?;
            Ok::<_, sqlx::Error>(())
        })?;
        Ok(())
    }

    /// 结果成功就提交（SQLite 提交后排一次后台 WAL 检查点），失败就回滚并返回原错误。
    async fn end_tx<T>(&self, tx: Tx, result: OceResult<T>) -> OceResult<T> {
        match (result, tx) {
            (Ok(value), Tx::Sqlite(t)) => {
                t.commit().await.map_err(conn::db_err)?;
                self.checkpointer.after_commit(&self.pool);
                Ok(value)
            }
            (Ok(value), Tx::Pg(t)) => {
                t.commit().await.map_err(conn::db_err)?;
                Ok(value)
            }
            (Err(error), Tx::Sqlite(t)) => {
                let _ = t.rollback().await;
                Err(error)
            }
            (Err(error), Tx::Pg(t)) => {
                let _ = t.rollback().await;
                Err(error)
            }
        }
    }

    fn lease(&self) -> Lease {
        *self.lease.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn set_lease(&self, lease: Lease) {
        *self.lease.lock().unwrap_or_else(|p| p.into_inner()) = lease;
    }

    /// 在写事务里确认回填锁仍归本进程（持有令牌时）：`UPDATE ... SET n = n WHERE n = 令牌` 同时锁住锁行
    /// （PostgreSQL 行锁；SQLite 写事务本就独占），到提交为止别的进程接管不了。令牌已变（租约过期被接管）、
    /// 或续租时已发现失去所有权，返回 [`is_lease_lost`] 认得的错误，调用方回滚并停止本轮。
    async fn check_lease(&self, conn: &mut Conn<'_>) -> OceResult<()> {
        let token = match self.lease() {
            Lease::Unused => return Ok(()),
            Lease::Lost => return Err(OceError::Conflict(LEASE_LOST.to_owned())),
            Lease::Held(token) => token,
        };
        let affected = on!(conn, |c, Db| {
            let mut qb = QueryBuilder::<Db>::new(format!(
                "UPDATE {META} SET n = n WHERE k = 'lock' AND n = "
            ));
            qb.push_bind(token);
            Ok::<_, sqlx::Error>(qb.build().execute(&mut *c).await?.rows_affected())
        })?;
        if affected == 1 {
            return Ok(());
        }
        self.set_lease(Lease::Lost);
        Err(OceError::Conflict(format!(
            "{LEASE_LOST}: taken over by another process"
        )))
    }

    /// blob 总数（进度展示用）。
    pub async fn count_blobs(&self) -> OceResult<i64> {
        with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                let row = sqlx::query("SELECT CAST(COUNT(*) AS BIGINT) AS n FROM blobs")
                    .fetch_one(&mut *c)
                    .await?;
                row.try_get::<i64, _>("n")
            })
        })
    }

    /// 读取 `after` 之后（不含）按 blob_name 升序的至多 `limit` 个 blob 的快照：chunk 正文与行区间、现有符号行。
    /// 没有 chunk 的 blob 也返回（chunks 为空），游标照样越过它。返回空表示已经到底。
    pub async fn next_batch(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> OceResult<Vec<BackfillBlob>> {
        let after = after.unwrap_or("");
        let limit = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
        let heads: Vec<(String, String)> = with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                let mut qb =
                    QueryBuilder::<Db>::new("SELECT blob_name, path FROM blobs WHERE blob_name > ");
                qb.push_bind(after)
                    .push(" ORDER BY blob_name LIMIT ")
                    .push_bind(limit);
                let rows = qb.build().fetch_all(&mut *c).await?;
                let mut parsed = Vec::with_capacity(rows.len());
                for r in rows {
                    parsed.push((r.try_get("blob_name")?, r.try_get("path")?));
                }
                Ok::<_, sqlx::Error>(parsed)
            })?
        });
        if heads.is_empty() {
            return Ok(Vec::new());
        }
        let names: Vec<String> = heads.iter().map(|(n, _)| n.clone()).collect();
        let mut chunks: HashMap<String, Vec<BackfillChunk>> = HashMap::new();
        let mut existing: HashMap<String, BTreeSet<SymbolKey>> = HashMap::new();
        with_pool_conn!(&self.pool, conn, {
            for group in batches(&names, IN_BATCH) {
                let rows: Vec<(String, BackfillChunk)> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT bc.blob_name, bc.content_hash, bc.start_line, bc.end_line, c.content \
                         FROM blob_chunks bc JOIN chunks c ON c.content_hash = bc.content_hash \
                         WHERE bc.blob_name IN ",
                    );
                    push_in_list(&mut qb, group);
                    qb.push(" ORDER BY bc.blob_name, bc.chunk_index, bc.id");
                    let rows = qb.build().persistent(false).fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((
                            r.try_get::<String, _>("blob_name")?,
                            BackfillChunk {
                                content_hash: r.try_get("content_hash")?,
                                start_line: to_u32(r.try_get("start_line")?),
                                end_line: to_u32(r.try_get("end_line")?),
                                content: r.try_get("content")?,
                            },
                        ));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                for (name, chunk) in rows {
                    chunks.entry(name).or_default().push(chunk);
                }
                let rows: Vec<(String, SymbolKey)> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT blob_name, identifier, content_hash, kind, start_line, end_line \
                         FROM symbol_occurrences WHERE blob_name IN ",
                    );
                    push_in_list(&mut qb, group);
                    let rows = qb.build().persistent(false).fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((
                            r.try_get::<String, _>("blob_name")?,
                            (
                                r.try_get("identifier")?,
                                r.try_get("content_hash")?,
                                r.try_get("kind")?,
                                to_u32(r.try_get("start_line")?),
                                to_u32(r.try_get("end_line")?),
                            ),
                        ));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                for (name, key) in rows {
                    existing.entry(name).or_default().insert(key);
                }
            }
            // 正文读取量大（一批可达几 MB）：用完把这条连接的页缓存还回去。
            shrink(&mut conn).await;
        });
        Ok(heads
            .into_iter()
            .map(|(blob_name, path)| BackfillBlob {
                chunks: chunks.remove(&blob_name).unwrap_or_default(),
                existing: existing.remove(&blob_name).unwrap_or_default(),
                blob_name,
                path,
            })
            .collect())
    }

    /// 在一个短写事务里重写一批 blob 的符号并把游标推进到 `cursor`（这批里最大的 blob_name）。
    /// `batch` 的每一项是 blob 快照与按 chunk 顺序提取出的 `(content_hash, 符号)`。
    pub async fn rewrite_batch(
        &self,
        batch: &[(BackfillBlob, Vec<(String, SymbolOccurrence)>)],
        cursor: &str,
    ) -> OceResult<BatchOutcome> {
        self.ensure_table().await?;
        // 事务外先算好新符号：按 (identifier, content_hash, kind) 去重、保留首次出现的行区间，
        // 与写入路径的 `ON CONFLICT DO NOTHING`（按 chunk 顺序插入）一致。
        let planned: Vec<(&BackfillBlob, BTreeSet<SymbolKey>)> = batch
            .iter()
            .map(|(blob, symbols)| {
                let mut seen: HashSet<(&str, &str, &str)> = HashSet::new();
                let mut rows = BTreeSet::new();
                for (hash, s) in symbols {
                    if seen.insert((s.identifier.as_str(), hash.as_str(), s.kind.as_str())) {
                        rows.insert((
                            s.identifier.clone(),
                            hash.clone(),
                            s.kind.as_str().to_owned(),
                            s.start_line,
                            s.end_line,
                        ));
                    }
                }
                (blob, rows)
            })
            .collect();
        let names: Vec<String> = batch.iter().map(|(b, _)| b.blob_name.clone()).collect();
        let mut tx = conn::begin(&self.pool).await?;
        let result = self.rewrite_in(&mut tx, &planned, &names, cursor).await;
        self.end_tx(tx, result).await
    }

    async fn rewrite_in(
        &self,
        tx: &mut Tx,
        planned: &[(&BackfillBlob, BTreeSet<SymbolKey>)],
        names: &[String],
        cursor: &str,
    ) -> OceResult<BatchOutcome> {
        let mut conn = tx.conn();
        // 0. 回填锁仍归本进程：租约过期被别的进程接管后，旧任务的重写与游标一律回滚。
        self.check_lease(&mut conn).await?;
        // PostgreSQL：先按名字顺序锁住这批 blob 的父行（建索引写关联 `save_chunk_links` 同样先锁父行），
        // 下面的核对是新语句、看得到锁释放前提交的重新索引，核对之后到提交为止也不会被插队。SQLite 无操作。
        for group in batches(names, IN_BATCH) {
            pg_lock_rows(&mut conn, "blobs", "blob_name", group).await?;
        }
        // 1. 核对 chunk 列表：快照之后被重新索引或删除的 blob 跳过。
        let mut current: HashMap<String, Vec<(String, u32, u32)>> = HashMap::new();
        for group in batches(names, IN_BATCH) {
            let rows: Vec<(String, String, i64, i64)> = on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT blob_name, content_hash, start_line, end_line FROM blob_chunks WHERE blob_name IN ",
                );
                push_in_list(&mut qb, group);
                qb.push(" ORDER BY blob_name, chunk_index, id");
                let rows = qb.build().persistent(false).fetch_all(&mut *c).await?;
                let mut parsed = Vec::with_capacity(rows.len());
                for r in rows {
                    parsed.push((
                        r.try_get("blob_name")?,
                        r.try_get("content_hash")?,
                        r.try_get("start_line")?,
                        r.try_get("end_line")?,
                    ));
                }
                Ok::<_, sqlx::Error>(parsed)
            })?;
            for (name, hash, start, end) in rows {
                current
                    .entry(name)
                    .or_default()
                    .push((hash, to_u32(start), to_u32(end)));
            }
        }
        let mut outcome = BatchOutcome::default();
        let mut rewrite: Vec<(&str, &BTreeSet<SymbolKey>)> = Vec::new();
        for (blob, rows) in planned {
            let now = current.remove(&blob.blob_name).unwrap_or_default();
            if now != blob.chunk_keys() {
                outcome.skipped += 1;
            } else if *rows == blob.existing {
                outcome.unchanged += 1;
            } else {
                rewrite.push((blob.blob_name.as_str(), rows));
            }
        }
        outcome.rewritten = rewrite.len();

        // 2. 整个 blob 的符号行先删后插（与写入路径 `save_chunk_links` 相同的粒度）。
        let rewrite_names: Vec<String> = rewrite.iter().map(|(n, _)| (*n).to_owned()).collect();
        for group in batches(&rewrite_names, IN_BATCH) {
            outcome.deleted_rows += on!(&mut conn, |c, Db| {
                let mut qb =
                    QueryBuilder::<Db>::new("DELETE FROM symbol_occurrences WHERE blob_name IN ");
                push_in_list(&mut qb, group);
                Ok::<_, sqlx::Error>(qb.build().execute(&mut *c).await?.rows_affected())
            })?;
        }
        let now = Utc::now();
        let rows: Vec<(&str, &SymbolKey)> = rewrite
            .iter()
            .flat_map(|(name, rows)| rows.iter().map(move |r| (*name, r)))
            .collect();
        for group in batches(&rows, rows_per_batch(7)) {
            outcome.inserted_rows += on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "INSERT INTO symbol_occurrences (identifier, blob_name, content_hash, kind, \
                     start_line, end_line, created_at) ",
                );
                qb.push_values(
                    group.iter(),
                    |mut b, (name, (id, hash, kind, start, end))| {
                        b.push_bind(id.as_str())
                            .push_bind(*name)
                            .push_bind(hash.as_str())
                            .push_bind(kind.as_str())
                            .push_bind(i64::from(*start))
                            .push_bind(i64::from(*end))
                            .push_bind(now);
                    },
                );
                qb.push(" ON CONFLICT (identifier, blob_name, content_hash, kind) DO NOTHING");
                Ok::<_, sqlx::Error>(
                    qb.build()
                        .persistent(false)
                        .execute(&mut *c)
                        .await?
                        .rows_affected(),
                )
            })?;
        }

        // 3. 游标与计数和重写同一事务提交。
        let increments: [(&str, i64); 6] = [
            ("processed_blobs", count(planned.len())),
            ("rewritten_blobs", count(outcome.rewritten)),
            ("unchanged_blobs", count(outcome.unchanged)),
            ("skipped_blobs", count(outcome.skipped)),
            (
                "deleted_rows",
                i64::try_from(outcome.deleted_rows).unwrap_or(i64::MAX),
            ),
            (
                "inserted_rows",
                i64::try_from(outcome.inserted_rows).unwrap_or(i64::MAX),
            ),
        ];
        on!(&mut conn, |c, Db| {
            let mut qb =
                QueryBuilder::<Db>::new(format!("INSERT INTO {META} (k, v, n) VALUES ('cursor', "));
            qb.push_bind(cursor)
                .push(", 0) ON CONFLICT (k) DO UPDATE SET v = excluded.v");
            qb.build().execute(&mut *c).await?;
            let mut qb = QueryBuilder::<Db>::new(format!("INSERT INTO {META} (k, v, n) "));
            qb.push_values(increments.iter(), |mut b, (k, n)| {
                b.push_bind(*k).push("NULL").push_bind(*n);
            });
            qb.push(format!(
                " ON CONFLICT (k) DO UPDATE SET n = {META}.n + excluded.n"
            ));
            qb.build().persistent(false).execute(&mut *c).await?;
            Ok::<_, sqlx::Error>(())
        })?;
        Ok(outcome)
    }

    /// 导出若干 blob 当前的符号行（核对回填结果与诊断用），按 (blob, identifier, content_hash, kind) 排序。
    pub async fn symbol_rows(&self, blob_names: &[String]) -> OceResult<Vec<SymbolRow>> {
        let mut out: Vec<SymbolRow> = Vec::new();
        with_pool_conn!(&self.pool, conn, {
            for group in batches(blob_names, IN_BATCH) {
                let rows: Vec<SymbolRow> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT blob_name, identifier, content_hash, kind, start_line, end_line \
                         FROM symbol_occurrences WHERE blob_name IN ",
                    );
                    push_in_list(&mut qb, group);
                    let rows = qb.build().persistent(false).fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push(SymbolRow {
                            blob_name: r.try_get("blob_name")?,
                            identifier: r.try_get("identifier")?,
                            content_hash: r.try_get("content_hash")?,
                            kind: r.try_get("kind")?,
                            start_line: to_u32(r.try_get("start_line")?),
                            end_line: to_u32(r.try_get("end_line")?),
                        });
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                out.extend(rows);
            }
        });
        out.sort();
        Ok(out)
    }

    /// 取回填锁（带租约）：别的进程持有且租约未过期时返回 `false`。
    pub async fn try_lock(&self, lease: Duration) -> OceResult<bool> {
        self.ensure_table().await?;
        let lease_secs = i64::try_from(lease.as_secs().max(1)).unwrap_or(i64::MAX / 2_000_000);
        let now = now_secs();
        let token = (now + lease_secs) * 1_000_000 + now_micros();
        let affected = with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(format!(
                    "INSERT INTO {META} (k, v, n) VALUES ('lock', NULL, "
                ));
                qb.push_bind(token)
                    .push(format!(
                        ") ON CONFLICT (k) DO UPDATE SET n = excluded.n WHERE {META}.n < "
                    ))
                    .push_bind(now * 1_000_000);
                Ok::<_, sqlx::Error>(qb.build().execute(&mut *c).await?.rows_affected())
            })?
        });
        if affected == 1 {
            self.set_lease(Lease::Held(token));
            return Ok(true);
        }
        Ok(false)
    }

    /// 回填锁当前租约还剩多久到期（没有锁行返回 `None`，已过期返回 0）：抢锁失败后据此安排重试。
    pub async fn lock_expires_in(&self) -> OceResult<Option<Duration>> {
        self.ensure_table().await?;
        let n: Option<i64> = with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                let row = sqlx::query(&format!("SELECT n FROM {META} WHERE k = 'lock'"))
                    .fetch_optional(&mut *c)
                    .await?;
                row.map(|r| r.try_get::<i64, _>(0)).transpose()
            })?
        });
        Ok(n.map(|n| {
            let left = n.div_euclid(1_000_000) - now_secs();
            Duration::from_secs(u64::try_from(left.max(0)).unwrap_or(0))
        }))
    }

    /// 续租；租约已被别的进程接管时返回 `false`（调用方应停止本轮）。
    pub async fn refresh_lock(&self, lease: Duration) -> OceResult<bool> {
        let Lease::Held(token) = self.lease() else {
            return Ok(false);
        };
        let lease_secs = i64::try_from(lease.as_secs().max(1)).unwrap_or(i64::MAX / 2_000_000);
        let new_token = (now_secs() + lease_secs) * 1_000_000 + token.rem_euclid(1_000_000);
        let affected = with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(format!("UPDATE {META} SET n = "));
                qb.push_bind(new_token)
                    .push(" WHERE k = 'lock' AND n = ")
                    .push_bind(token);
                Ok::<_, sqlx::Error>(qb.build().execute(&mut *c).await?.rows_affected())
            })?
        });
        if affected == 1 {
            self.set_lease(Lease::Held(new_token));
            return Ok(true);
        }
        self.set_lease(Lease::Lost);
        Ok(false)
    }

    /// 释放本进程持有的回填锁（没有持有时无操作；失败只影响别的进程最多等一个租约）。
    pub async fn unlock(&self) {
        let held = std::mem::replace(
            &mut *self.lease.lock().unwrap_or_else(|p| p.into_inner()),
            Lease::Unused,
        );
        let Lease::Held(token) = held else { return };
        let result: OceResult<()> = async {
            with_pool_conn!(&self.pool, conn, {
                on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(format!(
                        "DELETE FROM {META} WHERE k = 'lock' AND n = "
                    ));
                    qb.push_bind(token);
                    qb.build().execute(&mut *c).await?;
                    Ok::<_, sqlx::Error>(())
                })?;
            });
            Ok(())
        }
        .await;
        if let Err(error) = result {
            tracing::debug!("释放符号回填锁失败（租约到期后自动失效）: {error}");
        }
    }
}

fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicU64, Ordering};

    use oce_core::blob::Blob;
    use oce_core::chunk::{Chunk, ChunkRef, sha256_hex};
    use oce_core::ports::{ChunkedBlobWrite, UnitOfWorkFactory};
    use oce_core::symbols::SymbolKind;

    use super::*;
    use crate::SqlUnitOfWorkFactory;

    static SEQ: AtomicU64 = AtomicU64::new(0);

    async fn file_pool() -> DbPool {
        let n = SEQ.fetch_add(1, Ordering::SeqCst);
        let path =
            std::env::temp_dir().join(format!("oce-symbol-backfill-{}-{n}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let url = format!("sqlite+aiosqlite:///{}", path.display());
        oce_db::connect_and_migrate(&url, 4, 0).await.unwrap()
    }

    fn bname(i: usize) -> String {
        sha256_hex(format!("backfill-{i}").as_bytes())
    }

    /// 测试用「新规则」：正文里每个以 `def_` 开头的词是一个定义。
    fn extract(blob: &BackfillBlob) -> Vec<(String, SymbolOccurrence)> {
        let mut out = Vec::new();
        for c in &blob.chunks {
            for word in c
                .content
                .split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
            {
                if word.starts_with("def_") {
                    out.push((
                        c.content_hash.clone(),
                        SymbolOccurrence {
                            identifier: word.to_owned(),
                            kind: SymbolKind::Definition,
                            start_line: c.start_line,
                            end_line: c.end_line,
                        },
                    ));
                }
            }
        }
        out
    }

    fn chunk(content: String, line: u32) -> Chunk {
        Chunk::new("", content, line, line, None).unwrap()
    }

    fn occ(id: &str, line: u32) -> SymbolOccurrence {
        SymbolOccurrence {
            identifier: id.to_owned(),
            kind: SymbolKind::Definition,
            start_line: line,
            end_line: line,
        }
    }

    /// `n` 个 blob，每个三个 chunk（第三个在所有 blob 间共享同一正文），外加一个没有 chunk 的 blob。
    /// 「旧规则」符号：偶数号多一个局部变量 `local_i`；5 的倍数缺 `def_beta_i`；其余与新规则相同。
    async fn seed(pool: &DbPool, n: usize) {
        let factory = SqlUnitOfWorkFactory::new(pool.clone());
        let uow = factory.begin().await.unwrap();
        for i in 0..n {
            let chunks = vec![
                chunk(format!("def_alpha_{i} local_{i}"), 1),
                chunk(format!("def_beta_{i}"), 2),
                chunk("def_shared common".to_owned(), 3),
            ];
            uow.chunks().save_many(&chunks).await.unwrap();
            let mut blob = Blob::new(bname(i), format!("src/f{i}.rs")).unwrap();
            for c in &chunks {
                blob.add_chunk(
                    ChunkRef::new(c.content_hash.clone(), c.start_line, c.end_line).unwrap(),
                );
            }
            uow.blobs().save_many(&[blob]).await.unwrap();
            let mut old = vec![
                (
                    chunks[0].content_hash.clone(),
                    occ(&format!("def_alpha_{i}"), 1),
                ),
                (chunks[2].content_hash.clone(), occ("def_shared", 3)),
            ];
            if i % 5 != 0 {
                old.push((
                    chunks[1].content_hash.clone(),
                    occ(&format!("def_beta_{i}"), 2),
                ));
            }
            if i % 2 == 0 {
                old.push((
                    chunks[0].content_hash.clone(),
                    occ(&format!("local_{i}"), 1),
                ));
            }
            uow.blobs().save_symbols(&bname(i), &old).await.unwrap();
        }
        let empty = Blob::new(bname(10_000), "assets/empty.png").unwrap();
        uow.blobs().save_many(&[empty]).await.unwrap();
        uow.commit().await.unwrap();
    }

    type Row = (String, String, String, String, i64, i64);

    async fn symbol_rows(pool: &DbPool) -> BTreeSet<Row> {
        let DbPool::Sqlite(p) = pool else {
            unreachable!()
        };
        sqlx::query_as::<_, Row>(
            "SELECT blob_name, identifier, content_hash, kind, start_line, end_line \
             FROM symbol_occurrences",
        )
        .fetch_all(p)
        .await
        .unwrap()
        .into_iter()
        .collect()
    }

    /// 与新规则一致的期望符号表。
    fn expected(n: usize) -> BTreeSet<Row> {
        let mut out = BTreeSet::new();
        for i in 0..n {
            for (id, content, line) in [
                (
                    format!("def_alpha_{i}"),
                    format!("def_alpha_{i} local_{i}"),
                    1,
                ),
                (format!("def_beta_{i}"), format!("def_beta_{i}"), 2),
                ("def_shared".to_owned(), "def_shared common".to_owned(), 3),
            ] {
                out.insert((
                    bname(i),
                    id,
                    sha256_hex(content.as_bytes()),
                    "definition".to_owned(),
                    line,
                    line,
                ));
            }
        }
        out
    }

    /// 跑一轮（`stop_after = Some(k)` 时处理 k 批后中途停下、不收尾），返回处理的批数。
    async fn run(
        store: &SymbolBackfillStore,
        target: i64,
        batch: usize,
        stop_after: Option<usize>,
    ) -> usize {
        let progress = store.begin(target, false).await.unwrap();
        let mut cursor = progress.cursor;
        let mut batches = 0;
        loop {
            if stop_after == Some(batches) {
                return batches;
            }
            let blobs = store.next_batch(cursor.as_deref(), batch).await.unwrap();
            let Some(last) = blobs.last().map(|b| b.blob_name.clone()) else {
                break;
            };
            let work: Vec<_> = blobs
                .into_iter()
                .map(|b| {
                    let s = extract(&b);
                    (b, s)
                })
                .collect();
            store.rewrite_batch(&work, &last).await.unwrap();
            cursor = Some(last);
            batches += 1;
        }
        store.finish(target).await.unwrap();
        batches
    }

    #[test]
    fn expected_hash_matches_chunk_new() {
        // 期望表用 sha256(正文) 当 content_hash：确认与 Chunk::new 一致。
        assert_eq!(chunk("x".to_owned(), 1).content_hash, sha256_hex(b"x"));
    }

    /// 分批推进、只重写有变化的 blob、结果等于新规则；强制重跑时全部判为未变化，不写任何行。
    #[tokio::test]
    async fn batches_rewrite_only_changed_blobs() {
        let pool = file_pool().await;
        seed(&pool, 25).await;
        assert_ne!(symbol_rows(&pool).await, expected(25));
        let store = SymbolBackfillStore::new(pool.clone());
        assert_eq!(store.count_blobs().await.unwrap(), 26);
        assert_eq!(run(&store, 2, 10, None).await, 3);
        assert_eq!(symbol_rows(&pool).await, expected(25));
        let p = store.progress().await.unwrap();
        assert_eq!(p.done_version, Some(2));
        assert_eq!(p.target_version, Some(2));
        assert_eq!(p.cursor, None);
        assert_eq!(p.processed_blobs, 26);
        // 有变化：13 个偶数号 + 5、15 两个奇数的 5 的倍数；其余 10 个奇数号与空 blob 不变。
        assert_eq!(
            (p.rewritten_blobs, p.unchanged_blobs, p.skipped_blobs),
            (15, 11, 0)
        );
        assert_eq!(p.inserted_rows, 15 * 3);
        // 删除的是这 15 个 blob 的全部旧行：偶数号 4 行（5 的倍数的偶数号 3 行），5、15 各 2 行。
        assert_eq!(p.deleted_rows, 10 * 4 + 3 * 3 + 2 * 2);
        assert!(p.started_at.is_some() && p.finished_at.is_some());

        // 强制重来：清掉 done_version；全部未变化，没有任何写入。
        store.begin(2, true).await.unwrap();
        assert_eq!(store.progress().await.unwrap().done_version, None);
        run(&store, 2, 7, None).await;
        let p = store.progress().await.unwrap();
        assert_eq!(
            (
                p.rewritten_blobs,
                p.unchanged_blobs,
                p.inserted_rows,
                p.deleted_rows
            ),
            (0, 26, 0, 0)
        );
        assert_eq!(p.done_version, Some(2));
        assert_eq!(symbol_rows(&pool).await, expected(25));
    }

    /// 中途停下（换一个 store 实例模拟重启）后从游标续跑：结果与一次跑完相同，计数不重复。
    /// 目标版本变了则从头开始。
    #[tokio::test]
    async fn resume_from_cursor_matches_uninterrupted_run() {
        let full = file_pool().await;
        seed(&full, 23).await;
        run(&SymbolBackfillStore::new(full.clone()), 2, 5, None).await;

        let pool = file_pool().await;
        seed(&pool, 23).await;
        let first = SymbolBackfillStore::new(pool.clone());
        assert_eq!(run(&first, 2, 5, Some(2)).await, 2);
        let mid = first.progress().await.unwrap();
        assert_eq!(mid.processed_blobs, 10);
        assert_eq!(mid.done_version, None);
        let mut names: Vec<String> = (0..23).map(bname).chain([bname(10_000)]).collect();
        names.sort();
        assert_eq!(mid.cursor.as_deref(), Some(names[9].as_str()));
        drop(first);

        let second = SymbolBackfillStore::new(pool.clone());
        let resumed = second.begin(2, false).await.unwrap();
        assert_eq!(resumed.cursor, mid.cursor);
        run(&second, 2, 5, None).await;
        assert_eq!(symbol_rows(&pool).await, symbol_rows(&full).await);
        assert_eq!(symbol_rows(&pool).await, expected(23));
        assert_eq!(second.progress().await.unwrap().processed_blobs, 24);

        // 新的目标版本：游标与计数清零，已完成的版本保留。
        let fresh = second.begin(3, false).await.unwrap();
        assert_eq!(
            (fresh.cursor, fresh.processed_blobs, fresh.target_version),
            (None, 0, Some(3))
        );
        assert_eq!(fresh.done_version, Some(2));
    }

    /// 快照之后被重新索引（chunk 列表变了）或被删除的 blob 跳过：保留重新索引写入的符号，删除的不留残行。
    #[tokio::test]
    async fn blobs_changed_after_snapshot_are_skipped() {
        let pool = file_pool().await;
        seed(&pool, 6).await;
        let store = SymbolBackfillStore::new(pool.clone());
        store.begin(2, false).await.unwrap();
        let blobs = store.next_batch(None, 100).await.unwrap();
        assert_eq!(blobs.len(), 7);
        let reindexed = bname(0);
        let deleted = bname(2);
        {
            let factory = SqlUnitOfWorkFactory::new(pool.clone());
            let uow = factory.begin().await.unwrap();
            let c = chunk("def_new_version".to_owned(), 1);
            uow.chunks()
                .save_many(std::slice::from_ref(&c))
                .await
                .unwrap();
            uow.blobs()
                .save_chunk_links(&[ChunkedBlobWrite {
                    blob_name: reindexed.clone(),
                    chunks: vec![ChunkRef::new(c.content_hash.clone(), 1, 1).unwrap()],
                    symbols: vec![(c.content_hash.clone(), occ("def_new_version", 1))],
                }])
                .await
                .unwrap();
            uow.blobs()
                .delete_many(std::slice::from_ref(&deleted))
                .await
                .unwrap();
            uow.commit().await.unwrap();
        }
        let last = blobs.last().unwrap().blob_name.clone();
        let work: Vec<_> = blobs
            .into_iter()
            .map(|b| {
                let s = extract(&b);
                (b, s)
            })
            .collect();
        let outcome = store.rewrite_batch(&work, &last).await.unwrap();
        assert_eq!(outcome.skipped, 2);
        let rows = symbol_rows(&pool).await;
        let of = |name: &str| {
            rows.iter()
                .filter(|r| r.0 == name)
                .map(|r| r.1.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(of(&reindexed), ["def_new_version"]);
        assert!(of(&deleted).is_empty());
        let mut want = expected(6);
        want.retain(|r| r.0 != reindexed && r.0 != deleted);
        let rest: BTreeSet<Row> = rows.iter().filter(|r| r.0 != reindexed).cloned().collect();
        assert_eq!(rest, want);
        assert_eq!(
            store.progress().await.unwrap().cursor.as_deref(),
            Some(last.as_str())
        );
    }

    /// 回填锁：同一时刻只有一个持有者；释放后可取；租约过期可被接管，被接管者续租失败。
    #[tokio::test]
    async fn lock_is_exclusive_and_expires() {
        let pool = file_pool().await;
        let a = SymbolBackfillStore::new(pool.clone());
        let b = SymbolBackfillStore::new(pool.clone());
        let lease = Duration::from_secs(30);
        assert!(a.try_lock(lease).await.unwrap());
        assert!(!b.try_lock(lease).await.unwrap());
        assert!(a.refresh_lock(lease).await.unwrap());
        a.unlock().await;
        assert!(b.try_lock(lease).await.unwrap());
        // 让 b 的租约过期：a 接管，b 续租失败。
        let DbPool::Sqlite(p) = &pool else {
            unreachable!()
        };
        sqlx::query("UPDATE symbol_backfill_meta SET n = 1 WHERE k = 'lock'")
            .execute(p)
            .await
            .unwrap();
        assert!(a.try_lock(lease).await.unwrap());
        assert!(!b.refresh_lock(lease).await.unwrap());
        b.unlock().await;
        assert!(a.refresh_lock(lease).await.unwrap());
    }

    /// 租约在一批进行中过期并被别的进程接管：旧持有者的重写与完成在事务里校验令牌失败，整批回滚
    /// （符号、游标、计数都不变），且之后一律拒绝；新持有者照常写入。
    #[tokio::test]
    async fn lost_lease_rolls_back_rewrite_and_finish() {
        let pool = file_pool().await;
        seed(&pool, 4).await;
        let before = symbol_rows(&pool).await;
        let old = SymbolBackfillStore::new(pool.clone());
        let new = SymbolBackfillStore::new(pool.clone());
        let lease = Duration::from_secs(30);
        assert!(old.try_lock(lease).await.unwrap());
        old.begin(2, false).await.unwrap();
        let blobs = old.next_batch(None, 100).await.unwrap();
        let last = blobs.last().unwrap().blob_name.clone();
        let work: Vec<_> = blobs
            .into_iter()
            .map(|b| {
                let s = extract(&b);
                (b, s)
            })
            .collect();
        // 让旧租约过期，新进程接管。
        let DbPool::Sqlite(p) = &pool else {
            unreachable!()
        };
        sqlx::query("UPDATE symbol_backfill_meta SET n = 1 WHERE k = 'lock'")
            .execute(p)
            .await
            .unwrap();
        assert!(new.try_lock(lease).await.unwrap());
        assert!(new.lock_expires_in().await.unwrap().unwrap() > Duration::from_secs(20));

        let err = old.rewrite_batch(&work, &last).await.unwrap_err();
        assert!(is_lease_lost(&err), "{err}");
        assert_eq!(symbol_rows(&pool).await, before, "整批回滚");
        let progress = old.progress().await.unwrap();
        assert_eq!(progress.cursor, None);
        assert_eq!(progress.processed_blobs, 0);
        let err = old.finish(2).await.unwrap_err();
        assert!(is_lease_lost(&err), "{err}");
        assert_eq!(old.progress().await.unwrap().done_version, None);
        // 失去所有权后续租同样失败，之后的写入一律拒绝。
        assert!(!old.refresh_lock(lease).await.unwrap());
        assert!(is_lease_lost(
            &old.rewrite_batch(&work, &last).await.unwrap_err()
        ));

        // 新持有者正常写入与完成。
        new.rewrite_batch(&work, &last).await.unwrap();
        new.finish(2).await.unwrap();
        assert_eq!(new.progress().await.unwrap().done_version, Some(2));
        assert_eq!(symbol_rows(&pool).await, expected(4));
        new.unlock().await;
        assert_eq!(new.lock_expires_in().await.unwrap(), None);
    }
}
