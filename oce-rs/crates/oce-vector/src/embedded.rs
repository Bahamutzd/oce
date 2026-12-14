//! 嵌入式向量存储：SQLite 文件持久化 + 内存暴力 cosine 检索。
//!
//! 向量在内存里保存 L2 归一化后的副本（检索即点积），SQLite 里保存原始向量（f32 小端）。
//! 写入顺序为「先 SQLite、后内存」，落盘失败时内存不会领先于磁盘。
//! 内存布局与扫描内核见 [`crate::table`] 与 [`crate::kernel`]。
//!
//! **schema 版本**（`PRAGMA user_version`，向量库自己管理，不走 sqlx 迁移）：
//! - 0：初版。
//! - 1：`chunks` / `paths` 各加 `embed_key BLOB` 列（嵌入输入指纹，见 `oce_core::chunk::EmbedKey`）与只覆盖
//!   非空值的部分索引，供增量建索引按指纹复用原始向量；新增 `oce_meta` 键值表记录正文存放状态。
//!   加列是 O(1) 的 `ALTER TABLE`，旧行该列为 NULL（不参与复用）；旧版本二进制仍能读写（按列名插入）。
//!
//! **正文去重**（[`ContentOptions`]）：元数据库是 SQLite 文件时，`chunks.content` 不再重复保存正文
//! （写空串），检索命中后按 `content_hash` 从元数据库 `chunks` 表回读（同样在扫描线程内同步、批量、
//! 预编译语句）。存量行由后台任务分批去掉正文（可中断、游标存在 `oce_meta`），完成后可选 VACUUM 收回磁盘；
//! 关闭开关则反向把正文补回，之后才能退回不认识这个状态的旧版本。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use oce_core::chunk::EmbedKey;
use oce_core::ports::{PathDoc, PathSearchStore, SearchStore, VectorIndex, VectorItem};
use oce_core::reports::{EmbedReuseStat, VectorCollectionStat, VectorContentStat, VectorStoreStat};
use oce_core::search::{PathSearchResult, SearchHit};
use oce_core::{OceError, OceResult};
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};

use crate::kernel::{self, RowStore as _, dot};
use crate::scan_queue::{ScanKey, ScanQueue};
use crate::table::{PreparedRow, RowMeta, Table, heap_block};

const CHUNKS_TABLE: &str = "chunks";
const PATHS_TABLE: &str = "paths";
/// SQLite 绑定参数上限保守取值。
const DELETE_BATCH: usize = 500;
/// 一条多行 INSERT 的行数（最多 9 列 × 64 = 576 个绑定参数，远低于上限）。
const INSERT_ROWS_PER_STMT: usize = 64;
/// 估算乘加次数（行数 × 维度 × 查询数）不超过此值的检索直接在调用线程内同步完成（约 1ms 量级）。
static INLINE_MAX_WORK: AtomicUsize = AtomicUsize::new(2 << 20);

fn infra(context: &str, e: impl std::fmt::Display) -> OceError {
    OceError::Infrastructure(format!("{context}: {e}"))
}

/// chunk 正文是否常驻内存。默认不常驻（检索得到 top-k 后按 chunk_id 从 SQLite 只读连接回读正文，
/// openidea 级别的库省约 45–90MB）；`OCE_VECTOR_CONTENT_RESIDENT=on` 回到常驻（行为与未引入该开关时逐位一致）。
fn content_resident() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("OCE_VECTOR_CONTENT_RESIDENT")
            .is_ok_and(|v| matches!(v.as_str(), "on" | "1" | "true"))
    })
}

/// 回读正文的 `IN (...)` 语句按固定档位取 chunk_id 个数（不足的用最后一个 id 补齐），
/// 语句形状只有这几种，预编译语句缓存能全部命中。最大档同时是单条语句的上限。
const CONTENT_IN_BUCKETS: [usize; 4] = [8, 32, 128, 512];
/// 只读连接的内存映射上限（虚拟地址，不占物理内存）。
const MMAP_SIZE: i64 = 1 << 30;
/// 空闲只读连接的保留上限。
const READER_IDLE_MAX: usize = 8;
/// 回读静默（见 `oce_alloc::sqlite_idle_release`）之后只读连接池保留的连接数：留一条免得下一次查询重新打开，
/// 其余关闭（并发回读再来时按需打开）。
const READER_IDLE_KEEP: usize = 1;
/// 写入静默这么久之后做一次 WAL 检查点（TRUNCATE），让 WAL 回收、数据落进主库。
const CHECKPOINT_QUIET: std::time::Duration = std::time::Duration::from_millis(1500);
/// WAL 文件在检查点之后保留的上限（字节）。
const JOURNAL_SIZE_LIMIT: u64 = 64 << 20;
/// 回读发现命中已被删除/改写时，重新扫描的最大次数；仍不一致则丢弃该命中。
const CONTENT_MAX_RESCANS: usize = 2;
/// 向量库自己的 schema 版本（见模块说明）。
const SCHEMA_VERSION: i64 = 1;
/// 正文迁移（去掉 / 补回）每批处理的 rowid 区间长度：一批在一个短写事务里完成，批间放开写闸。
const MIGRATE_BATCH_ROWS: i64 = 1000;
/// 批与批之间的停顿：让建索引的写入插得进来。
const MIGRATE_PAUSE: Duration = Duration::from_millis(20);
/// 迁移连续出错这么多次就停下（下次启动继续），每次出错后等 `MIGRATE_RETRY_PAUSE`。
const MIGRATE_MAX_ERRORS: usize = 3;
const MIGRATE_RETRY_PAUSE: Duration = Duration::from_secs(5);
/// 停机时等后台正文迁移收尾的上限。
const CONTENT_SHUTDOWN_WAIT: Duration = Duration::from_secs(10);
/// `oce_meta` 里的键：正文存放状态、迁移游标、去掉正文后的 VACUUM 是否还欠着。
pub(crate) const META_STATE: &str = "content_state";
const META_CURSOR: &str = "content_cursor";
const META_VACUUM: &str = "content_vacuum";
/// 旧版本留下的「补回时累计缺正文行数」键：现在以事务内实际剩余的空正文行数为准、不再累计，这里只负责清理旧键。
const META_REFILL_MISSING: &str = "content_refill_missing";
/// 向量库记录的去掉正文时所用元数据库的身份（见 [`meta_identity`]）：之后换成别的库、或新建的空库时拒绝继续。
pub(crate) const META_DB_IDENTITY: &str = "meta_db_identity";
/// 首次绑定（向量库没有身份记录且非空）时的关联核验：从向量库按 blob 抽样的上限条数。
pub(crate) const ASSOC_SAMPLE_MAX: usize = 2000;
/// 关联核验的通过比例：抽样 blob 在当前元数据库 `blobs` 里存在的比例至少这么高才确认两库配对。
/// 取 95% 的理由：真正配对的两库只会因为 GC 删了元数据而向量尚未删成、或上传竞态留下极少量孤儿（远低于 5%）；
/// 配错库（新建的空库、别的实例）比例接近 0 或随机，离 95% 很远，留 5% 余量避免合法库被误拒。
pub(crate) const ASSOC_MIN_RATIO: f64 = 0.95;
/// 启动孤儿清理的安全阈值：孤儿行占向量库总行数超过这个比例就判定为疑似配置错误（`DB_URL` / 向量库路径指错、
/// 元数据库被回滚等），拒绝清理并告警。正常 GC 留下的孤儿远低于 20%。
const SWEEP_MAX_ORPHAN_RATIO: f64 = 0.20;
/// 元数据库自己 `oce_meta` 表里的稳定实例标识（随机 UUID 形式，见 [`meta_identity`]）。
pub(crate) const META_INSTANCE_ID: &str = "instance_id";

/// 只读回读语句：按 `CONTENT_IN_BUCKETS` 的档位预先拼好（不足的用最后一个参数补齐），语句形状固定、
/// 连接上的预编译缓存全部命中。最大档同时是单条语句的参数上限。
struct InQuery {
    sql: Vec<String>,
}

impl InQuery {
    fn new(prefix: &str) -> Self {
        let sql = CONTENT_IN_BUCKETS
            .iter()
            .map(|n| format!("{prefix} ({})", vec!["?"; *n].join(",")))
            .collect();
        Self { sql }
    }
}

/// 向量库回读正文（旧方式 / 元数据库缺行时的退路）：按 chunk_id。
static LOCAL_CONTENT: LazyLock<InQuery> = LazyLock::new(|| {
    InQuery::new("SELECT chunk_id, content_hash, content FROM chunks WHERE chunk_id IN")
});
/// 元数据库回读正文：`chunks(content_hash PRIMARY KEY, content)`，内容寻址、写入后不再修改。
static META_CONTENT: LazyLock<InQuery> = LazyLock::new(|| {
    InQuery::new("SELECT content_hash, content FROM chunks WHERE content_hash IN")
});
/// 元数据库里仍登记着的 blob（补回正文时区分「孤儿行」与「缺正文的有效行」）。
static META_BLOBS: LazyLock<InQuery> =
    LazyLock::new(|| InQuery::new("SELECT blob_name FROM blobs WHERE blob_name IN"));
/// 按嵌入输入指纹取原始向量（走 `embed_key` 部分索引）。
static CHUNK_KEYS: LazyLock<InQuery> =
    LazyLock::new(|| InQuery::new("SELECT embed_key, vector FROM chunks WHERE embed_key IN"));
static PATH_KEYS: LazyLock<InQuery> =
    LazyLock::new(|| InQuery::new("SELECT embed_key, vector FROM paths WHERE embed_key IN"));

// ------------------------------------------------------------------ 启动加载

/// 逐行加载用的可复用缓冲。
struct LoadBufs {
    vector: Vec<f32>,
    q8: Vec<i8>,
}

/// 按 rowid 顺序扫描一张表（第 0/1/2 列必须是 主键/blob_name/vector）并直接追加进内存表；
/// 返回维度不符而被跳过的行数。`meta` 从第 3 列起取元数据。
fn load_table<M>(
    conn: &rusqlite::Connection,
    sql: &str,
    dim: usize,
    quant: bool,
    table: &mut Table<M>,
    bufs: &mut LoadBufs,
    meta: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<M>,
) -> rusqlite::Result<usize> {
    let mut skipped = 0usize;
    let mut stmt = conn.prepare(sql)?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        let bytes = r.get_ref(2)?.as_blob()?;
        if bytes.len() != dim * 4 {
            skipped += 1;
            continue;
        }
        // 与 `decode_normalized` 逐位相同：解码、`dot` 求范数、逐元素除。
        bufs.vector.clear();
        bufs.vector.extend(
            bytes
                .chunks_exact(4)
                .map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]])),
        );
        let norm = dot(&bufs.vector, &bufs.vector).sqrt();
        if norm > 0.0 {
            for x in &mut bufs.vector {
                *x /= norm;
            }
        }
        let scale = if quant {
            kernel::quantize_into(&bufs.vector, &mut bufs.q8)
        } else {
            bufs.q8.clear();
            0.0
        };
        table.upsert_parts(
            Arc::from(r.get_ref(0)?.as_str()?),
            Arc::from(r.get_ref(1)?.as_str()?),
            &bufs.vector,
            &bufs.q8,
            scale,
            meta(r)?,
        );
    }
    Ok(skipped)
}

/// `meta`：正文已（部分）去掉、要从元数据库取正文时的元数据库路径（只在正文常驻时用到）。
fn load_state(
    path: &Path,
    dim: usize,
    quant: TableQuant,
    f16: bool,
    resident: bool,
    meta: Option<&Path>,
) -> rusqlite::Result<(State, usize)> {
    use rusqlite::{Connection, OpenFlags};
    let mut conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let meta = meta.filter(|_| resident);
    if let Some(meta) = meta {
        // 附加库沿用本连接的只读打开方式；ATTACH 不能放在事务里。
        conn.execute(
            "ATTACH DATABASE ?1 AS meta",
            [meta.to_string_lossy().as_ref()],
        )?;
    }
    // 一个读事务覆盖两张表：chunks 与 paths 来自同一个 WAL 快照。
    let tx = conn.transaction()?;
    let mut state = State::new(dim, quant, f16);
    let mut bufs = LoadBufs {
        vector: Vec::with_capacity(dim),
        q8: Vec::with_capacity(dim),
    };
    let mut skipped = load_table(
        &tx,
        // 正文不常驻时不读 content 列（用空串占位），省掉启动时的读取与分配；正文常驻且已去重时
        // 从元数据库按 content_hash 取（元数据库缺行的退回本行留下的正文）。
        match (resident, meta.is_some()) {
            (false, _) => {
                "SELECT chunk_id, blob_name, vector, content_hash, '', path, start_line, end_line \
                 FROM chunks ORDER BY rowid"
            }
            (true, false) => {
                "SELECT chunk_id, blob_name, vector, content_hash, content, path, start_line, end_line \
                 FROM chunks ORDER BY rowid"
            }
            (true, true) => {
                "SELECT c.chunk_id, c.blob_name, c.vector, c.content_hash, COALESCE(m.content, c.content), \
                 c.path, c.start_line, c.end_line \
                 FROM main.chunks c LEFT JOIN meta.chunks m ON m.content_hash = c.content_hash \
                 ORDER BY c.rowid"
            }
        },
        dim,
        quant.chunks,
        &mut state.chunks,
        &mut bufs,
        |r| {
            Ok(ChunkMeta {
                content_hash: r.get_ref(3)?.as_str()?.into(),
                content: r.get_ref(4)?.as_str()?.into(),
                path: r.get_ref(5)?.as_str()?.into(),
                start_line: r.get::<_, i64>(6)? as u32,
                end_line: r.get::<_, i64>(7)? as u32,
            })
        },
    )?;
    // path_document 只是生成路径向量的输入，检索不读它（结果只有 path/blob_name/score），不加载进内存。
    skipped += load_table(
        &tx,
        "SELECT path_id, blob_name, vector, path FROM paths ORDER BY rowid",
        dim,
        quant.paths,
        &mut state.paths,
        &mut bufs,
        |r| {
            Ok(PathMeta {
                path: r.get_ref(3)?.as_str()?.into(),
            })
        },
    )?;
    drop(tx);
    Ok((state, skipped))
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

/// 读出 f32 小端字节并 L2 归一化；维度不符返回 `None`。一次分配、两遍扫描。
#[cfg(test)]
fn decode_normalized(bytes: &[u8], dim: usize) -> Option<Vec<f32>> {
    if bytes.len() != dim * 4 {
        return None;
    }
    let mut v = decode_vector(bytes);
    let norm = dot(&v, &v).sqrt();
    if norm > 0.0 {
        for x in &mut v {
            *x /= norm;
        }
    }
    Some(v)
}

fn encode_vector(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

/// f32 小端字节还原成向量（与 `encode_vector` 互逆，逐位不变）。
fn decode_vector(bytes: &[u8]) -> Vec<f32> {
    bytes
        .chunks_exact(4)
        .map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
        .collect()
}

/// `INSERT OR REPLACE INTO table (cols) VALUES (?,..),(?,..)`，行数相同的语句文本一致，sqlx 会复用 prepared 语句。
fn insert_sql(table: &str, cols: &[&str], rows: usize) -> String {
    let group = format!("({})", vec!["?"; cols.len()].join(","));
    format!(
        "INSERT OR REPLACE INTO {table} ({}) VALUES {}",
        cols.join(", "),
        vec![group; rows].join(",")
    )
}

// ------------------------------------------------------------------ 内存表

/// 每行常驻的 chunk 元数据。字符串写入后不再修改，用 `Box<str>`（16 字节）而不是 `String`（24 字节）：
/// 省掉每个字段的容量字，也不会有容量余量；正文不常驻时 `content` 是不分配的空串。
struct ChunkMeta {
    content_hash: Box<str>,
    content: Box<str>,
    path: Box<str>,
    start_line: u32,
    end_line: u32,
}

impl RowMeta for ChunkMeta {
    fn est_bytes(&self) -> usize {
        self.content.len() + self.path.len() + self.content_hash.len()
    }

    fn heap_bytes(&self) -> usize {
        heap_block(self.content.len())
            + heap_block(self.path.len())
            + heap_block(self.content_hash.len())
    }
}

/// 每行常驻的路径元数据：只有检索结果要返回的 `path`。`path_document`（拆词后的路径语义文档，
/// 平均约 200 字节）只是生成路径向量的输入，写进 SQLite 的同名列保留，但不常驻内存（检索与接口都不读它）。
struct PathMeta {
    path: Box<str>,
}

impl RowMeta for PathMeta {
    fn est_bytes(&self) -> usize {
        self.path.len()
    }

    fn heap_bytes(&self) -> usize {
        heap_block(self.path.len())
    }
}

struct State {
    chunks: Table<ChunkMeta>,
    paths: Table<PathMeta>,
}

/// 两张表各自是否维护 int8 粗排副本（见 `kernel::quant_enabled`、`EmbeddedVectorStore::open_with_quant_paths`）。
#[derive(Debug, Clone, Copy)]
struct TableQuant {
    chunks: bool,
    paths: bool,
}

impl TableQuant {
    fn both(on: bool) -> Self {
        Self {
            chunks: on,
            paths: on,
        }
    }
}

impl State {
    fn new(dim: usize, quant: TableQuant, f16: bool) -> Self {
        Self {
            chunks: Table::new(dim, quant.chunks, f16),
            paths: Table::new(dim, quant.paths, f16),
        }
    }
}

fn chunk_row(it: &VectorItem, quant: bool, resident: bool) -> PreparedRow<ChunkMeta> {
    PreparedRow::new(
        Arc::from(it.chunk_id.as_str()),
        Arc::from(it.blob_name.as_str()),
        normalized(&it.dense_vector),
        ChunkMeta {
            content_hash: it.content_hash.as_str().into(),
            content: if resident {
                it.content.as_str().into()
            } else {
                Box::default()
            },
            path: it.path.as_str().into(),
            start_line: it.start_line,
            end_line: it.end_line,
        },
        quant,
    )
}

fn path_row(d: &PathDoc, quant: bool) -> PreparedRow<PathMeta> {
    PreparedRow::new(
        Arc::from(d.path_id.as_str()),
        Arc::from(d.blob_name.as_str()),
        normalized(&d.path_vector),
        PathMeta {
            path: d.path.as_str().into(),
        },
        quant,
    )
}

/// `est_bytes` 保持历史口径（精排副本 + 字符串长度，blob 名按行重复计）；真实常驻分项在 `memory`。
fn table_stat<M: RowMeta>(name: &str, t: &Table<M>, dim: usize) -> VectorCollectionStat {
    let vec_bytes = dim * t.vec_elem_bytes();
    let est: usize = t
        .iter_rows()
        .map(|(id, blob, m)| vec_bytes + id.len() + blob.len() + m.est_bytes())
        .sum();
    VectorCollectionStat {
        name: name.to_owned(),
        rows: t.len() as i64,
        est_bytes: est as i64,
        memory: Some(t.memory_stat()),
    }
}

/// 在已持有读锁的状态上跑一次（多查询）chunk 检索。
fn scan_chunks(
    st: &State,
    scope: Option<&[u32]>,
    qs: &[Vec<f32>],
    dim: usize,
    top_k: usize,
    vector_threshold: f64,
    resident: bool,
) -> Vec<Vec<SearchHit>> {
    let t = &st.chunks;
    let rows = t.rowset(scope);
    kernel::search(t, &rows, qs, dim, top_k, vector_threshold)
        .into_iter()
        .map(|hits| {
            hits.into_iter()
                .map(|(score, r)| {
                    let m = t.meta(r);
                    SearchHit {
                        blob_name: t.blob_name(r).to_string(),
                        path: m.path.to_string(),
                        // 不常驻时先放 chunk_id 作占位，由 `fill_content` 回读后换成正文。
                        content: if resident {
                            m.content.to_string()
                        } else {
                            t.id(r).to_owned()
                        },
                        score: f64::from(score),
                        content_hash: m.content_hash.to_string(),
                        start_line: m.start_line,
                        end_line: m.end_line,
                    }
                })
                .collect()
        })
        .collect()
}

/// 同上，路径向量表。
fn scan_paths(
    st: &State,
    scope: Option<&[u32]>,
    qs: &[Vec<f32>],
    dim: usize,
    top_k: usize,
) -> Vec<PathSearchResult> {
    let t = &st.paths;
    let rows = t.rowset(scope);
    kernel::search(t, &rows, qs, dim, top_k, f64::NEG_INFINITY)
        .into_iter()
        .next()
        .unwrap_or_default()
        .into_iter()
        .map(|(score, r)| PathSearchResult {
            path: t.meta(r).path.to_string(),
            blob_name: t.blob_name(r).to_string(),
            score: f64::from(score),
        })
        .collect()
}

// ------------------------------------------------------------------ 正文回读

/// 同步只读连接池：回读正文在扫描所在的阻塞线程里直接完成，不经过 sqlx 的异步通道与工作线程。
/// 每个连接缓存预编译语句；只在一次查询期间持有读事务（语句跑完即复位），不会拖住 WAL 检查点。
/// 向量库与（正文去重时的）元数据库各一个。
struct ReaderPool {
    path: PathBuf,
    /// 空闲连接，末尾是最近归还的（`with` 从末尾取，空闲释放从头部关）。
    idle: Mutex<Vec<rusqlite::Connection>>,
    /// 回读活动计数（空闲判定用）：借出与归还各记一次，跨过观察周期的长回读在归还时也算活动。
    uses: AtomicU64,
    /// 正在借出的连接数：有连接在用时不释放（它们归还后才回到空闲池，此时收缩会白做）。
    borrowed: AtomicUsize,
    /// 静默中（VACUUM 期间）：新开的连接不带 mmap，归还的连接直接关闭而不回空闲池。
    /// Windows 下被映射的文件无法截短，VACUUM / 检查点收尾的截断会静默失败，文件大小不变。
    quiesced: AtomicBool,
}

/// 借出一条只读连接期间持有：drop（含回读出错、panic）时归还借出计数并记一次活动。
struct Borrow<'a>(&'a ReaderPool);

/// [`ReaderPool::quiesce`] 的守卫：drop 时解除静默。
struct Quiesced<'a>(&'a ReaderPool);

impl Drop for Quiesced<'_> {
    fn drop(&mut self) {
        self.0.quiesced.store(false, Ordering::Release);
    }
}

impl Drop for Borrow<'_> {
    fn drop(&mut self) {
        self.0.borrowed.fetch_sub(1, Ordering::AcqRel);
        self.0.uses.fetch_add(1, Ordering::Relaxed);
    }
}

impl ReaderPool {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            idle: Mutex::new(Vec::new()),
            uses: AtomicU64::new(0),
            borrowed: AtomicUsize::new(0),
            quiesced: AtomicBool::new(false),
        }
    }

    /// 进入静默：关掉全部空闲连接（释放 mmap 映射 / 文件句柄），之后新开的连接不带 mmap、归还时关闭；
    /// 等已借出的连接归还（回读是毫秒级短查询）后返回。`timeout` 内仍有借出时照常返回（只是映射可能还在）。
    /// 返回的守卫 drop 时恢复正常（回读按需重新打开带 mmap 的连接）。
    fn quiesce(&self, timeout: Duration) -> Quiesced<'_> {
        self.quiesced.store(true, Ordering::Release);
        let deadline = Instant::now() + timeout;
        loop {
            // 先关空闲连接，再看借出数：归还的连接此后一律被关闭。
            let closed: Vec<rusqlite::Connection> = self
                .idle
                .lock()
                .map(|mut idle| idle.drain(..).collect())
                .unwrap_or_default();
            drop(closed);
            if self.borrowed() == 0 || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Quiesced(self)
    }

    fn uses(&self) -> u64 {
        self.uses.load(Ordering::Relaxed)
    }

    fn borrowed(&self) -> usize {
        self.borrowed.load(Ordering::Acquire)
    }

    /// 空闲时释放：只留最近用过的 `keep` 条连接并让它们把页缓存还给分配器（`PRAGMA shrink_memory`），
    /// 其余关闭（关闭释放连接的全部内存：页缓存、预编译语句、schema、lookaside）。返回处理过的连接数。
    /// 不改变任何查询结果：下一次回读按需重新打开连接、从 OS 页缓存或 mmap 读页。
    fn release_idle(&self, keep: usize) -> usize {
        let (closed, kept) = {
            let Ok(mut idle) = self.idle.lock() else {
                return 0;
            };
            let n = idle.len().saturating_sub(keep);
            let closed: Vec<rusqlite::Connection> = idle.drain(..n).collect();
            for conn in idle.iter() {
                let _ = conn.execute_batch("PRAGMA shrink_memory");
            }
            (closed, idle.len())
        };
        // 关闭连接放在锁外，不挡并发回读。
        let touched = closed.len() + kept;
        drop(closed);
        touched
    }

    fn open(&self) -> rusqlite::Result<rusqlite::Connection> {
        use rusqlite::{Connection, OpenFlags};
        let conn = Connection::open_with_flags(
            &self.path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.pragma_update(None, "cache_size", -4096)?;
        // 内存映射读：命中行的页直接从 OS 页缓存读，免去每个连接各自的页缓存拷贝（只计入实际触碰的页）。
        if !self.quiesced.load(Ordering::Acquire) {
            let _ = conn.pragma_update(None, "mmap_size", MMAP_SIZE);
        }
        conn.set_prepared_statement_cache_capacity(16);
        Ok(conn)
    }

    fn with<T>(
        &self,
        f: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<T>,
    ) -> OceResult<T> {
        self.uses.fetch_add(1, Ordering::Relaxed);
        self.borrowed.fetch_add(1, Ordering::AcqRel);
        // 在连接放回空闲池之后才 drop（声明在 `conn` 之前），归还计数时连接已经可以被收缩。
        let _borrow = Borrow(self);
        let pooled = self
            .idle
            .lock()
            .map_err(|_| infra("只读连接池", "锁已中毒"))?
            .pop();
        let conn = match pooled {
            Some(c) => c,
            None => self
                .open()
                .map_err(|e| infra("打开向量库只读连接失败", e))?,
        };
        let out = f(&conn).map_err(|e| infra("向量库 / 元数据库只读查询失败", e));
        if out.is_ok()
            && let Ok(mut idle) = self.idle.lock()
            && idle.len() < READER_IDLE_MAX
            && !self.quiesced.load(Ordering::Acquire)
        {
            idle.push(conn);
        }
        out
    }

    /// 在一条借出的连接上跑 `q`（`... IN (...)`）：参数按档位分批补齐，每行交给 `on_row`。
    fn query_in<T: rusqlite::ToSql>(
        &self,
        q: &InQuery,
        ids: &[T],
        mut on_row: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<()>,
    ) -> OceResult<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let max = CONTENT_IN_BUCKETS[CONTENT_IN_BUCKETS.len() - 1];
        self.with(|conn| {
            for batch in ids.chunks(max) {
                let b = CONTENT_IN_BUCKETS
                    .iter()
                    .position(|n| *n >= batch.len())
                    .unwrap_or(CONTENT_IN_BUCKETS.len() - 1);
                let pad = CONTENT_IN_BUCKETS[b] - batch.len();
                let last = &batch[batch.len() - 1];
                let params = batch.iter().chain(std::iter::repeat_n(last, pad));
                let mut stmt = conn.prepare_cached(&q.sql[b])?;
                let mut rows = stmt.query(rusqlite::params_from_iter(params))?;
                while let Some(r) = rows.next()? {
                    on_row(r)?;
                }
            }
            Ok(())
        })
    }

    /// 按 chunk_id 批量回读向量库本行的正文：chunk_id → (content_hash, content)。空串（已去掉正文的行）不算有。
    fn local_contents(
        &self,
        ids: &[&str],
    ) -> OceResult<std::collections::HashMap<String, (String, String)>> {
        let mut found = std::collections::HashMap::with_capacity(ids.len());
        self.query_in(&LOCAL_CONTENT, ids, |r| {
            let content = r.get_ref(2)?.as_str()?;
            if !content.is_empty() {
                found.insert(
                    r.get_ref(0)?.as_str()?.to_owned(),
                    (r.get_ref(1)?.as_str()?.to_owned(), content.to_owned()),
                );
            }
            Ok(())
        })?;
        Ok(found)
    }

    /// 扫描结果里的 `content` 是 chunk_id 占位：按 chunk_id 批量回读正文（所有查询的候选一次查完）
    /// 并校验 content_hash。全部一致返回 `true`；缺失/不一致（含正文已去掉的空串）的命中一律从 `hits` 里剔除，
    /// 返回值 = `!有剔除 || drop_stale`，调用方据此决定是否重扫。
    fn fill(&self, hits: &mut [Vec<SearchHit>], drop_stale: bool) -> OceResult<bool> {
        let mut ids: Vec<&str> = hits.iter().flatten().map(|h| h.content.as_str()).collect();
        ids.sort_unstable();
        ids.dedup();
        if ids.is_empty() {
            return Ok(true);
        }
        let found = self.local_contents(&ids)?;
        let mut stale = false;
        for list in hits.iter_mut() {
            list.retain_mut(|h| match found.get(&h.content) {
                Some((hash, text)) if *hash == h.content_hash => {
                    h.content = text.clone();
                    true
                }
                _ => {
                    stale = true;
                    false
                }
            });
        }
        Ok(!stale || drop_stale)
    }

    /// 元数据库 `blobs` 表里登记着的名字；没有 `blobs` 表（不是 oce 的元数据库）时返回 `None`。
    fn meta_blobs(&self, names: &[&str]) -> OceResult<Option<std::collections::HashSet<String>>> {
        use rusqlite::OptionalExtension;
        let has_table = self.with(|conn| {
            conn.query_row(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'blobs'",
                [],
                |_| Ok(()),
            )
            .optional()
        })?;
        if has_table.is_none() {
            return Ok(None);
        }
        let mut found = std::collections::HashSet::with_capacity(names.len());
        self.query_in(&META_BLOBS, names, |r| {
            found.insert(r.get_ref(0)?.as_str()?.to_owned());
            Ok(())
        })?;
        Ok(Some(found))
    }

    /// 按 content_hash 从元数据库批量取正文：content_hash → content。
    fn meta_contents(
        &self,
        hashes: &[&str],
    ) -> OceResult<std::collections::HashMap<String, String>> {
        let mut found = std::collections::HashMap::with_capacity(hashes.len());
        self.query_in(&META_CONTENT, hashes, |r| {
            found.insert(
                r.get_ref(0)?.as_str()?.to_owned(),
                r.get_ref(1)?.as_str()?.to_owned(),
            );
            Ok(())
        })?;
        Ok(found)
    }
}

/// 检索命中后回读正文：正文在向量库（`local`）还是元数据库（`ctl.meta`），由当前的正文存放状态决定。
#[derive(Clone)]
struct ContentReader {
    local: Arc<ReaderPool>,
    ctl: Arc<ContentCtl>,
}

impl ContentReader {
    /// 同 [`ReaderPool::fill`]：返回值 = `!有剔除 || drop_stale`。
    fn fill(&self, hits: &mut [Vec<SearchHit>], drop_stale: bool) -> OceResult<bool> {
        match self.ctl.meta_reader() {
            Some(meta) => fill_from_meta(meta, &self.local, hits, drop_stale),
            None => self.local.fill(hits, drop_stale),
        }
    }
}

/// 正文去重后的回读：按命中的 content_hash 从元数据库批量取正文（内容寻址：hash 相同正文必然相同，
/// 与扫描时看到的元数据天然一致，不存在「读到改写后的新正文」）。元数据库里没有的 hash（孤儿行、
/// 或迁移时因不一致而保留了本行正文的少数行）退回按 chunk_id 读向量库本行；两处都没有的命中剔除并要求重扫。
fn fill_from_meta(
    meta: &ReaderPool,
    local: &ReaderPool,
    hits: &mut [Vec<SearchHit>],
    drop_stale: bool,
) -> OceResult<bool> {
    let mut hashes: Vec<&str> = hits
        .iter()
        .flatten()
        .map(|h| h.content_hash.as_str())
        .collect();
    hashes.sort_unstable();
    hashes.dedup();
    if hashes.is_empty() {
        return Ok(true);
    }
    let found = meta.meta_contents(&hashes)?;
    let mut missing: Vec<&str> = hits
        .iter()
        .flatten()
        .filter(|h| !found.contains_key(&h.content_hash))
        .map(|h| h.content.as_str())
        .collect();
    missing.sort_unstable();
    missing.dedup();
    let fallback = if missing.is_empty() {
        std::collections::HashMap::new()
    } else {
        local.local_contents(&missing)?
    };
    let mut stale = false;
    for list in hits.iter_mut() {
        list.retain_mut(|h| {
            if let Some(text) = found.get(&h.content_hash) {
                h.content = text.clone();
                return true;
            }
            match fallback.get(&h.content) {
                Some((hash, text)) if *hash == h.content_hash => {
                    h.content = text.clone();
                    true
                }
                _ => {
                    stale = true;
                    false
                }
            }
        });
    }
    Ok(!stale || drop_stale)
}

/// 一次「扫描 + 回读」。读锁只在扫描期间持有，回读与重试之间不持锁。
/// 返回 `(hits, complete)`：`complete == false` 表示回读发现磁盘与内存不一致（写入正在更新内存），
/// 调用方应让出执行权后重扫；最后一次尝试时不一致的命中直接丢弃并视为完成。
/// `after_scan` 只给测试在扫描与回读之间注入并发写入。
#[allow(clippy::too_many_arguments)]
fn scan_attempt(
    state: &RwLock<State>,
    reader: &ContentReader,
    resident: bool,
    scope: Option<&[u32]>,
    qs: &[Vec<f32>],
    dim: usize,
    top_k: usize,
    threshold: f64,
    attempt: usize,
    after_scan: &mut dyn FnMut(usize),
) -> OceResult<(Vec<Vec<SearchHit>>, bool)> {
    let mut hits = {
        let st = state.read().map_err(|_| infra("向量库状态", "锁已中毒"))?;
        scan_chunks(&st, scope, qs, dim, top_k, threshold, resident)
    };
    if resident {
        return Ok((hits, true));
    }
    after_scan(attempt);
    let ok = reader.fill(&mut hits, attempt >= CONTENT_MAX_RESCANS)?;
    Ok((hits, ok))
}

/// 阻塞线程版（合并队列的 leader、`spawn_blocking`）：扫描 + 回读，不一致时有限次重扫。
///
/// 扫描与回读之间 chunk 可能被删除或改写（写入顺序是先 SQLite 后内存，所以磁盘只会领先内存）。
/// 选择「有限次重扫、仍不一致则丢弃该命中」：重扫得到写入之后的一致视图，仍能凑满 top-k，
/// 比直接丢命中更接近常驻模式的语义；写入悬而未决超过重扫次数才降级为丢弃，
/// 绝不返回旧正文，也绝不静默返回空正文。
/// 重试之间不持读锁，并睡 1ms：写入方在 tokio worker 上，本线程是独立的阻塞线程，不会挡住它。
#[allow(clippy::too_many_arguments)]
fn scan_with_content(
    state: &RwLock<State>,
    reader: &ContentReader,
    resident: bool,
    scope: Option<&[u32]>,
    qs: &[Vec<f32>],
    dim: usize,
    top_k: usize,
    threshold: f64,
    after_scan: &mut dyn FnMut(usize),
) -> OceResult<Vec<Vec<SearchHit>>> {
    for attempt in 0.. {
        let (hits, ok) = scan_attempt(
            state, reader, resident, scope, qs, dim, top_k, threshold, attempt, after_scan,
        )?;
        if ok {
            return Ok(hits);
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    Ok(Vec::new())
}

/// 空闲判定：相邻两次观察之间活动计数没变、且上次释放之后有过活动，才需要释放；释放过一次后
/// 不再重复，直到出现新的活动。所以释放发生在最后一次活动之后一到两个观察周期之间，热查询期间不动。
struct IdleTracker {
    seen: u64,
    dirty: bool,
}

impl IdleTracker {
    fn new(now: u64) -> Self {
        Self {
            seen: now,
            dirty: false,
        }
    }

    /// 每个观察周期调用一次，返回这次是否应该释放。
    fn tick(&mut self, now: u64) -> bool {
        if now != self.seen {
            self.seen = now;
            self.dirty = true;
            return false;
        }
        std::mem::take(&mut self.dirty)
    }

    /// 这次没释放成（例如连接正忙）：下个周期再试。
    fn retry(&mut self) {
        self.dirty = true;
    }
}

/// 空闲释放用到的句柄。后台任务只持有它的弱引用：存储句柄全部释放后任务随之退出，不会拖住连接池。
struct IdleRelease {
    pool: SqlitePool,
    reader: Arc<ReaderPool>,
    /// 正文去重时元数据库的回读池（与向量库回读池各自判定静默）。
    meta_reader: Option<Arc<ReaderPool>>,
    write_epoch: Arc<AtomicU64>,
}

impl IdleRelease {
    /// 写连接把页缓存还给分配器。写连接页缓存预算 16 MiB，批量写入之后基本是满的且不会自己归还
    /// （sqlx 要等连接空闲 10 分钟才回收整条连接）。连接正忙或已被 sqlx 回收时跳过。
    async fn release_writer(&self) -> bool {
        let Some(mut conn) = self.pool.try_acquire() else {
            return false;
        };
        sqlx::query("PRAGMA shrink_memory")
            .execute(&mut *conn)
            .await
            .is_ok()
    }

    /// 后台循环：每个 `period` 观察一次写入与回读计数，各自静默一个完整周期后释放一次。
    fn spawn(self: &Arc<Self>) {
        let Some(period) = oce_alloc::sqlite_idle_release() else {
            return;
        };
        let weak = Arc::downgrade(self);
        let mut writes = IdleTracker::new(self.write_epoch.load(Ordering::Relaxed));
        let mut reads = IdleTracker::new(self.reader.uses());
        let mut meta_reads = self
            .meta_reader
            .as_ref()
            .map(|m| IdleTracker::new(m.uses()));
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(period).await;
                let Some(idle) = weak.upgrade() else { break };
                let mut released = false;
                if writes.tick(idle.write_epoch.load(Ordering::Relaxed)) {
                    if idle.release_writer().await {
                        released = true;
                    } else {
                        // 写连接此刻正被检查点或写入占用：下个周期再试。
                        writes.retry();
                    }
                }
                released |= reader_tick(&idle.reader, &mut reads);
                if let (Some(meta), Some(meta_reads)) = (&idle.meta_reader, meta_reads.as_mut()) {
                    released |= reader_tick(meta, meta_reads);
                }
                drop(idle);
                if released {
                    // SQLite 归还的页缓存回到 glibc 后仍计入 RSS：请后台整理任务择机还给系统（有防抖）。
                    oce_alloc::request_trim();
                }
            }
        });
    }
}

/// 回读一侧的一个观察周期：静默一个完整周期后释放空闲只读连接。还有借出的连接（并发回读因 SQLite 等待或调度
/// 延迟跨过了观察周期）时不释放、保留待释放标记，下个周期再试：只停在这里的话，连接随后全部归还，
/// 之后没有新查询就再也没有活动变化，空闲池会一直留着全部连接。
fn reader_tick(reader: &ReaderPool, reads: &mut IdleTracker) -> bool {
    if !reads.tick(reader.uses()) {
        return false;
    }
    if reader.borrowed() > 0 {
        reads.retry();
        return false;
    }
    reader.release_idle(READER_IDLE_KEEP) > 0
}

/// 最后一个存储句柄释放时做一次同步检查点。只读连接的存在让 SQLite 不再在「最后一个连接关闭」时
/// 顺带检查点，进程正常退出前（静默检查点还没来得及触发）靠它收回 WAL。
struct CloseGuard(PathBuf);

impl Drop for CloseGuard {
    fn drop(&mut self) {
        use rusqlite::{Connection, OpenFlags};
        if let Ok(conn) = Connection::open_with_flags(&self.0, OpenFlags::SQLITE_OPEN_READ_WRITE) {
            let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
        }
    }
}

/// 把 WAL 完整回收进主库并截断文件；失败（例如仍有读者）不影响正确性，忽略。
async fn checkpoint_truncate(pool: &SqlitePool) {
    let _ = sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .fetch_all(pool)
        .await;
}

// ------------------------------------------------------------------ 正文去重

/// chunk 正文存放方式（见模块说明「正文去重」）。默认值 = 旧行为：没有元数据库、正文留在向量库。
#[derive(Debug, Clone, Default)]
pub struct ContentOptions {
    /// 元数据库（SQLite 文件）路径：它的 `chunks(content_hash, content)` 表是正文的权威来源
    /// （内容寻址、写入后不再修改）。`None` = 没有可用的 SQLite 元数据库（PostgreSQL / 内存库），正文只能留在向量库。
    pub meta_db: Option<PathBuf>,
    /// 向量库不再重复保存正文（需要 `meta_db`）。关闭时把已经去掉的正文补回。
    pub dedup: bool,
    /// 去掉正文完成后做一次 VACUUM 收回磁盘：需要约两倍新文件大小的临时磁盘，期间暂停向量写入（检索不受影响）。
    pub vacuum: bool,
    /// `true`：打开时不自动拉起后台迁移，由调用方在合适的时机调用
    /// [`EmbeddedVectorStore::start_content_migration`]（装配层按启动顺序安排）。默认打开即开始。
    pub defer_start: bool,
    /// VACUUM 之前要求向量写入静默的时长（默认 0）：装配层设为几十秒，避开客户端重连后的首轮同步。
    pub vacuum_quiet: Duration,
}

/// 正文存放状态（持久化在 `oce_meta.content_state`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContentState {
    /// 各行都有正文（旧方式），回读读向量库。
    Local = 0,
    /// 正在分批去掉正文：新行不带正文，回读走元数据库。
    Stripping = 1,
    /// 已去掉正文。
    Meta = 2,
    /// 正在分批补回正文：新行带正文，回读仍走元数据库（还有行是空的），补完回到 `Local`。
    Refilling = 3,
}

impl ContentState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Stripping => "stripping",
            Self::Meta => "meta",
            Self::Refilling => "refilling",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        [Self::Local, Self::Stripping, Self::Meta, Self::Refilling]
            .into_iter()
            .find(|s| s.as_str() == raw)
    }

    fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Stripping,
            2 => Self::Meta,
            3 => Self::Refilling,
            _ => Self::Local,
        }
    }

    /// 新写入的行是否带正文。切换只发生在打开时（迁移完成只在「带 / 不带」相同的状态之间转换），
    /// 所以写入不会与迁移的方向打架。
    fn writes_content(self) -> bool {
        matches!(self, Self::Local | Self::Refilling)
    }

    /// 打开时按配置决定的状态：想去重就（继续）去掉，不想就（继续）补回。
    fn next(self, dedup: bool) -> Self {
        match (self, dedup) {
            (Self::Local | Self::Refilling, true) => Self::Stripping,
            (Self::Stripping | Self::Meta, false) => Self::Refilling,
            (state, _) => state,
        }
    }
}

/// 迁移与 VACUUM 的进度（存储报表 `vector.content`）。
#[derive(Default)]
struct ContentProgress {
    migrated_rows: i64,
    cursor: Option<i64>,
    cursor_end: Option<i64>,
    /// `pending`（库里欠着一次 VACUUM）| `running` | `done` | `failed` | `none`。
    vacuum: &'static str,
    last_migration_ms: Option<i64>,
    last_vacuum_ms: Option<i64>,
    vacuum_reclaimed_bytes: Option<i64>,
    last_error: Option<String>,
    /// 本进程补回正文时遇到的缺正文有效行 / 删掉的孤儿行。
    missing_rows: i64,
    orphan_rows: i64,
    /// 本次启动没有做孤儿清理的原因（身份未确认、孤儿比例超过安全阈值、清理出错等）。
    sweep_skipped: Option<String>,
}

/// 正文存放的运行时控制：当前状态、元数据库回读池与进度。
struct ContentCtl {
    /// 元数据库回读池；`None` = 没有可用的 SQLite 元数据库（此时状态必然是 `Local`）。
    meta: Option<Arc<ReaderPool>>,
    state: AtomicU8,
    /// 配置：去重 / 去掉后做 VACUUM / VACUUM 前要求的写入静默时长。
    dedup: bool,
    vacuum: bool,
    vacuum_quiet: Duration,
    /// 向量库记录的元数据库身份与当前元数据库一致（或本次刚记录）：只有这时才允许删孤儿行等破坏性清理。
    identity_confirmed: bool,
    /// 首次绑定没有通过（关联核验不过、元数据库身份写不进去等）时的原因：此时保持 `local`、不去正文、不清孤儿。
    bind_blocked: Option<String>,
    progress: Mutex<ContentProgress>,
}

impl ContentCtl {
    fn new(
        meta: Option<Arc<ReaderPool>>,
        state: ContentState,
        opts: &ContentOptions,
        identity_confirmed: bool,
        bind_blocked: Option<String>,
    ) -> Self {
        Self {
            meta,
            identity_confirmed,
            bind_blocked,
            state: AtomicU8::new(state as u8),
            dedup: opts.dedup,
            vacuum: opts.vacuum,
            vacuum_quiet: opts.vacuum_quiet,
            progress: Mutex::new(ContentProgress {
                vacuum: "none",
                ..Default::default()
            }),
        }
    }

    fn state(&self) -> ContentState {
        ContentState::from_u8(self.state.load(Ordering::Acquire))
    }

    fn set_state(&self, state: ContentState) {
        self.state.store(state as u8, Ordering::Release);
    }

    /// 回读走元数据库时返回它的连接池（状态不是 `Local` 就一定有，打开时已校验）。
    fn meta_reader(&self) -> Option<&ReaderPool> {
        (self.state() != ContentState::Local)
            .then_some(self.meta.as_deref())
            .flatten()
    }

    fn writes_content(&self) -> bool {
        self.state().writes_content()
    }

    fn progress(&self) -> std::sync::MutexGuard<'_, ContentProgress> {
        self.progress.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn stat(&self) -> VectorContentStat {
        let state = self.state();
        let p = self.progress();
        let vacuum = if p.vacuum == "pending" && !self.vacuum {
            "disabled"
        } else {
            p.vacuum
        };
        VectorContentStat {
            target: if self.dedup && self.meta.is_some() {
                "meta_db"
            } else {
                "vector_db"
            }
            .to_owned(),
            state: state.as_str().to_owned(),
            read_from: if self.meta_reader().is_some() {
                "meta_db"
            } else {
                "vector_db"
            }
            .to_owned(),
            migrated_rows: p.migrated_rows,
            cursor: p.cursor,
            cursor_end: p.cursor_end,
            vacuum: vacuum.to_owned(),
            last_migration_ms: p.last_migration_ms,
            last_vacuum_ms: p.last_vacuum_ms,
            vacuum_reclaimed_bytes: p.vacuum_reclaimed_bytes,
            last_error: p.last_error.clone(),
            missing_rows: p.missing_rows,
            orphan_rows_deleted: p.orphan_rows,
            bind_blocked: self.bind_blocked.clone(),
            sweep_skipped: p.sweep_skipped.clone(),
        }
    }
}

/// 向量库文件（含 WAL）当前字节数。
fn db_file_bytes(path: &Path) -> i64 {
    let size = |p: &Path| std::fs::metadata(p).map_or(0, |m| m.len() as i64);
    let mut wal = path.to_path_buf().into_os_string();
    wal.push("-wal");
    size(path) + size(Path::new(&wal))
}

/// 迁移 / VACUUM 用的同步读写连接（与 sqlx 写连接互斥由写闸保证，`busy_timeout` 兜住检查点等短暂的锁）。
fn open_writer(path: &Path) -> rusqlite::Result<rusqlite::Connection> {
    use rusqlite::{Connection, OpenFlags};
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_secs(30))?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "cache_size", -4096)?;
    conn.pragma_update(None, "journal_size_limit", JOURNAL_SIZE_LIMIT as i64)?;
    Ok(conn)
}

fn kv_get(conn: &rusqlite::Connection, key: &str) -> rusqlite::Result<Option<String>> {
    use rusqlite::OptionalExtension;
    conn.query_row("SELECT value FROM oce_meta WHERE key = ?1", [key], |r| {
        r.get(0)
    })
    .optional()
}

fn kv_set(conn: &rusqlite::Connection, key: &str, value: Option<&str>) -> rusqlite::Result<()> {
    match value {
        Some(v) => conn.execute(
            "INSERT OR REPLACE INTO oce_meta (key, value) VALUES (?1, ?2)",
            [key, v],
        )?,
        None => conn.execute("DELETE FROM oce_meta WHERE key = ?1", [key])?,
    };
    Ok(())
}

/// 一批迁移的结果。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct BatchResult {
    /// 去掉或补回了正文的行数。
    changed: i64,
    /// 补回时元数据库里找不到正文、blob 却仍登记在元数据库里的行（数据不一致，不能宣布补回完成）。
    missing: i64,
    /// 迁移在这一批完成（完成状态已在同一事务里写下）。
    done: bool,
    /// 补回这一遍走到了终点，但累计有缺正文的有效行：没有宣布完成，游标归零、保持 `refilling`
    /// （下次启动再补一遍）。值为累计行数。
    stalled: Option<i64>,
}

/// 迁移一批：rowid 在 `(lo, hi]` 的行，一个写事务。去掉正文只动「元数据库里同 hash 的正文与本行逐字相同」的行
/// （其余行保留本行正文，回读时作为退路）；补回只动元数据库里有的行，找不到正文的空正文行计入缺失（与游标同事务累计；
/// 孤儿行不在这里删，见 `sweep_orphans`）。`last` 时同一事务里写下完成状态——补回且事务内实际还有空正文行时
/// 不写完成，而是游标归零、保持 `refilling`：绝不在还有有效行缺正文时宣布回到 `local`。
fn migrate_batch(
    conn: &mut rusqlite::Connection,
    meta: &ReaderPool,
    from: ContentState,
    lo: i64,
    hi: i64,
    last: bool,
) -> OceResult<BatchResult> {
    let db = |e: rusqlite::Error| infra("迁移向量库正文失败", e);
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(db)?;
    let mut changed = 0i64;
    let mut missing = 0i64;
    if from == ContentState::Stripping {
        let rows: Vec<(i64, String, String)> = {
            let mut stmt = tx
                .prepare_cached(
                    "SELECT rowid, content_hash, content FROM chunks \
                     WHERE rowid > ?1 AND rowid <= ?2 AND content <> ''",
                )
                .map_err(db)?;
            stmt.query_map([lo, hi], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(db)?
                .collect::<rusqlite::Result<_>>()
                .map_err(db)?
        };
        let mut hashes: Vec<&str> = rows.iter().map(|r| r.1.as_str()).collect();
        hashes.sort_unstable();
        hashes.dedup();
        let found = meta.meta_contents(&hashes)?;
        let mut update = tx
            .prepare_cached("UPDATE chunks SET content = '' WHERE rowid = ?1")
            .map_err(db)?;
        for (rowid, hash, content) in &rows {
            if found.get(hash) == Some(content) {
                update.execute([rowid]).map_err(db)?;
                changed += 1;
            }
        }
        drop(update);
        if changed > 0 {
            // 真的去掉过正文才欠一次 VACUUM（全新的库、或各行早就不带正文时不做）。
            kv_set(&tx, META_VACUUM, Some("pending")).map_err(db)?;
        }
    } else if from == ContentState::Refilling {
        let rows: Vec<(i64, String, String)> = {
            let mut stmt = tx
                .prepare_cached(
                    "SELECT rowid, content_hash, blob_name FROM chunks \
                     WHERE rowid > ?1 AND rowid <= ?2 AND content = ''",
                )
                .map_err(db)?;
            stmt.query_map([lo, hi], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(db)?
                .collect::<rusqlite::Result<_>>()
                .map_err(db)?
        };
        let mut hashes: Vec<&str> = rows.iter().map(|r| r.1.as_str()).collect();
        hashes.sort_unstable();
        hashes.dedup();
        let found = meta.meta_contents(&hashes)?;
        let mut update = tx
            .prepare_cached("UPDATE chunks SET content = ?2 WHERE rowid = ?1")
            .map_err(db)?;
        // 元数据库里找不到正文的行一律计入缺失、不删：孤儿行（blob 已不在元数据库）由迁移开始前的
        // 孤儿清理（`sweep_orphans`，身份确认后才做，同步维护内存表）负责删除。
        for row in &rows {
            match found.get(&row.1) {
                Some(content) => {
                    update
                        .execute(rusqlite::params![row.0, content])
                        .map_err(db)?;
                    changed += 1;
                }
                None => missing += 1,
            }
        }
        drop(update);
    }
    let mut done = last;
    let mut stalled = None;
    if from == ContentState::Refilling && last {
        // 宣布回到 local 之前以事务内实际剩余的空正文行数为准（不看累计值：补回期间 GC 可能已把缺正文的行删了，
        // 累计的缺失数会过时；也不论游标之前怎么走的）。还有空正文行就保持 refilling、游标归零、下次启动重补。
        let remaining: i64 = tx
            .query_row("SELECT COUNT(*) FROM chunks WHERE content = ''", [], |r| {
                r.get(0)
            })
            .map_err(db)?;
        if remaining > 0 {
            done = false;
            stalled = Some(remaining);
            kv_set(&tx, META_CURSOR, Some("0")).map_err(db)?;
            kv_set(&tx, META_REFILL_MISSING, None).map_err(db)?;
        }
    }
    if done {
        let finished = if from == ContentState::Stripping {
            ContentState::Meta
        } else {
            ContentState::Local
        };
        kv_set(&tx, META_STATE, Some(finished.as_str())).map_err(db)?;
        kv_set(&tx, META_CURSOR, None).map_err(db)?;
        kv_set(&tx, META_REFILL_MISSING, None).map_err(db)?;
        if finished == ContentState::Local {
            kv_set(&tx, META_VACUUM, None).map_err(db)?;
        }
    } else if stalled.is_none() {
        kv_set(&tx, META_CURSOR, Some(&hi.to_string())).map_err(db)?;
    }
    tx.commit().map_err(db)?;
    Ok(BatchResult {
        changed,
        missing,
        done,
        stalled,
    })
}

/// 孤儿清理一批：`table` 里 rowid 大于 `after` 的至多 `MIGRATE_BATCH_ROWS` 行，把 blob 没有登记在元数据库
/// `blobs` 里的整个 blob 的行删掉（一个写事务），提交后（仍在写闸内）同步移出内存向量表。
/// 返回 `(下一批的起点, 本批孤儿行数（`dry` 时只数不删）, 本批扫描的行数)`，没有下一批时起点为 `None`；
/// 元数据库没有 `blobs` 表（无从判断）时什么也不删、直接结束。
fn sweep_batch(
    conn: &mut rusqlite::Connection,
    meta: &ReaderPool,
    mem: &RwLock<State>,
    table: &str,
    after: i64,
    dry: bool,
) -> OceResult<(Option<i64>, i64, i64)> {
    let db = |e: rusqlite::Error| infra("清理向量库孤儿行失败", e);
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(db)?;
    let rows: Vec<(i64, String)> = {
        let mut stmt = tx
            .prepare_cached(&format!(
                "SELECT rowid, blob_name FROM {table} WHERE rowid > ?1 ORDER BY rowid LIMIT ?2"
            ))
            .map_err(db)?;
        stmt.query_map([after, MIGRATE_BATCH_ROWS], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(db)?
            .collect::<rusqlite::Result<_>>()
            .map_err(db)?
    };
    let Some(&(next, _)) = rows.last() else {
        return Ok((None, 0, 0));
    };
    let scanned = rows.len() as i64;
    let mut names: Vec<&str> = rows.iter().map(|r| r.1.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    let Some(present) = meta.meta_blobs(&names)? else {
        return Ok((None, 0, 0));
    };
    let orphans: Vec<String> = names
        .iter()
        .filter(|n| !present.contains(**n))
        .map(|n| (*n).to_owned())
        .collect();
    let mut deleted = 0i64;
    if dry {
        // 只数孤儿行（按整个 blob 计，与真正删除的口径一致），不写库。
        let mut count = tx
            .prepare_cached(&format!(
                "SELECT COUNT(*) FROM {table} WHERE blob_name = ?1"
            ))
            .map_err(db)?;
        for name in &orphans {
            deleted += count
                .query_row([name], |r| r.get::<_, i64>(0))
                .map_err(db)?;
        }
        drop(count);
        drop(tx);
        let more = rows.len() as i64 >= MIGRATE_BATCH_ROWS;
        return Ok((more.then_some(next), deleted, scanned));
    }
    if !orphans.is_empty() {
        let mut delete = tx
            .prepare_cached(&format!("DELETE FROM {table} WHERE blob_name = ?1"))
            .map_err(db)?;
        for name in &orphans {
            deleted += delete.execute([name]).map_err(db)? as i64;
        }
        drop(delete);
    }
    tx.commit().map_err(db)?;
    if !orphans.is_empty() {
        let mut st = mem.write().unwrap_or_else(|p| p.into_inner());
        if table == CHUNKS_TABLE {
            st.chunks.remove_blobs(&orphans);
        } else {
            st.paths.remove_blobs(&orphans);
        }
        tracing::info!(
            table,
            blobs = orphans.len(),
            rows = deleted,
            "已清理向量库孤儿行"
        );
    }
    let more = rows.len() as i64 >= MIGRATE_BATCH_ROWS;
    Ok((more.then_some(next), deleted, scanned))
}

/// VACUUM 之前要等的外部条件（装配层给出，例如等启动时的符号回填跑完），见
/// [`EmbeddedVectorStore::start_content_migration`]。
pub type VacuumGate = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// 后台正文迁移任务的句柄与停机信号（[`EmbeddedVectorStore::shutdown_content_migration`]）。
#[derive(Default)]
struct ContentTask {
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// 已经拉起过（只拉起一次）。
    started: AtomicBool,
    /// 启动孤儿清理已执行过（只执行一次）。
    swept: AtomicBool,
    stop: AtomicBool,
    wake: tokio::sync::Notify,
    /// 正在 VACUUM 的连接的中断句柄：停机时中断（事务回滚，库里仍记着欠一次，下次启动再做）。
    interrupt: Mutex<Option<rusqlite::InterruptHandle>>,
}

impl ContentTask {
    fn stopping(&self) -> bool {
        self.stop.load(Ordering::Acquire)
    }

    /// 等 `d`，停机信号来了提前返回；返回是否应当继续。
    async fn pause(&self, d: Duration) -> bool {
        let notified = self.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.stopping() {
            return false;
        }
        tokio::select! {
            () = tokio::time::sleep(d) => {}
            () = notified => {}
        }
        !self.stopping()
    }

    /// 等外部条件满足，停机信号来了提前返回；返回是否应当继续。
    async fn wait_gate(&self, gate: VacuumGate) -> bool {
        let notified = self.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.stopping() {
            return false;
        }
        tokio::select! {
            () = gate => {}
            () = notified => {}
        }
        !self.stopping()
    }
}

/// 后台正文迁移：分批去掉 / 补回，去掉完成后按配置做一次 VACUUM。
/// 只持有存储的弱引用（`alive`）：存储句柄全部释放后，在下一批之前退出（游标已落盘，下次打开接着做）；
/// 停机信号（`task.stop`）同样在批与批之间生效，进行中的 VACUUM 被中断。
struct MigrationJob {
    path: PathBuf,
    /// 向量库的回读池：VACUUM 前后要关掉它的 mmap 连接（Windows 下映射会挡住截短）。
    reader: Arc<ReaderPool>,
    ctl: Arc<ContentCtl>,
    gate: Arc<tokio::sync::Mutex<()>>,
    alive: Weak<CloseGuard>,
    task: Arc<ContentTask>,
    write_epoch: Arc<AtomicU64>,
    /// VACUUM 之前要求向量写入静默这么久（避开客户端重连后的首轮同步）。
    vacuum_quiet: Duration,
    /// 内存向量表：清理孤儿时与磁盘同步维护（与正常删除路径同一把写闸之下）。
    mem: Arc<RwLock<State>>,
}

impl MigrationJob {
    /// `vacuum_gate`：VACUUM 之前先等它（例如启动时的符号回填跑完）。只在本函数里持有（不放进 `self`：
    /// 门控 future 只要求 `Send`，放进结构体会让 `&self` 跨 await 不再 `Send`）。
    async fn run(self, vacuum_gate: Option<VacuumGate>) {
        let state = self.ctl.state();
        if matches!(state, ContentState::Stripping | ContentState::Refilling) {
            let migrated = self.migrate(state).await;
            *self
                .task
                .interrupt
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = None;
            match migrated {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => {
                    tracing::warn!("向量库正文迁移暂停（下次启动继续）: {error}");
                    self.ctl.progress().last_error = Some(error.to_string());
                    return;
                }
            }
        }
        let pending = self.ctl.progress().vacuum == "pending";
        if self.ctl.state() != ContentState::Meta || !pending || !self.ctl.vacuum {
            return;
        }
        if let Some(gate) = vacuum_gate
            && !self.task.wait_gate(gate).await
        {
            return;
        }
        // 向量写入静默满 `vacuum_quiet` 才开始：VACUUM 期间写入要等它做完。
        loop {
            let seen = self.write_epoch.load(Ordering::Relaxed);
            if !self.task.pause(self.vacuum_quiet).await {
                return;
            }
            if self.write_epoch.load(Ordering::Relaxed) == seen {
                break;
            }
        }
        self.vacuum().await;
    }

    /// 孤儿清理：按 blob 在元数据库 `blobs` 里是否登记过，逐表分批删掉向量库里已没有对应 blob 的行
    /// （例如 GC 删了元数据、向量没删成就崩溃）。**只能在开始监听之前、没有并发 ingest / 嵌入时调用**
    /// （[`EmbeddedVectorStore::sweep_orphans_before_serving`]）：它绕过按 blob 的嵌入闸，并发运行会与旧嵌入完成、
    /// 重新上传形成代次错误。先只读地数一遍孤儿行占比，超过 [`SWEEP_MAX_ORPHAN_RATIO`] 判定为疑似配置错误，
    /// 拒绝清理（`Ok(Some(原因))`）。每批一个写事务、持写闸，放闸前同步维护内存向量表。
    /// 返回 `Ok(None)` = 已清理（或无需清理）；`Ok(Some(原因))` = 没有清理。
    async fn sweep_orphans(&self) -> OceResult<Option<String>> {
        let Some(meta) = self.ctl.meta.clone() else {
            return Ok(None);
        };
        let path = self.path.clone();
        let mut conn = Some(
            tokio::task::spawn_blocking(move || open_writer(&path))
                .await
                .map_err(|e| infra("清理向量库孤儿行失败", e))?
                .map_err(|e| infra("清理向量库孤儿行失败", e))?,
        );
        // 第一遍只读：数总行数与孤儿行数。第二遍才真的删。
        let (mut total, mut orphans) = (0i64, 0i64);
        for dry in [true, false] {
            if !dry {
                if total > 0 && orphans as f64 > total as f64 * SWEEP_MAX_ORPHAN_RATIO {
                    return Ok(Some(format!(
                        "孤儿行 {orphans} / {total}（{:.1}%）超过 {:.0}% 的安全阈值，疑似 DB_URL / 向量库路径配置错误或\
                         元数据库被回滚，拒绝清理（向量不删）",
                        orphans as f64 * 100.0 / total as f64,
                        SWEEP_MAX_ORPHAN_RATIO * 100.0
                    )));
                }
                if orphans == 0 {
                    return Ok(None);
                }
            }
            for table in [CHUNKS_TABLE, PATHS_TABLE] {
                let mut after = 0i64;
                loop {
                    if self.task.stopping() {
                        return Ok(Some("停机中断".to_owned()));
                    }
                    let Some(alive) = self.alive.upgrade() else {
                        return Ok(Some("存储已释放".to_owned()));
                    };
                    let gate = self.gate.clone().lock_owned().await;
                    // 取得写闸后再查一次停机标志。
                    if self.task.stopping() {
                        return Ok(Some("停机中断".to_owned()));
                    }
                    let (mut c, meta, mem) = (
                        conn.take().expect("清理连接"),
                        meta.clone(),
                        self.mem.clone(),
                    );
                    let (c, result) = tokio::task::spawn_blocking(move || {
                        let result = sweep_batch(&mut c, &meta, &mem, table, after, dry);
                        drop(gate);
                        (c, result)
                    })
                    .await
                    .map_err(|e| infra("清理向量库孤儿行失败", e))?;
                    conn = Some(c);
                    drop(alive);
                    let (next, found, scanned) = result?;
                    if dry {
                        total += scanned;
                        orphans += found;
                    } else if found > 0 && table == CHUNKS_TABLE {
                        self.ctl.progress().orphan_rows += found;
                    }
                    match next {
                        Some(n) => after = n,
                        None => break,
                    }
                }
            }
        }
        Ok(None)
    }

    /// 返回 `Ok(true)` = 迁移完成，`Ok(false)` = 存储已释放或停机、中途退出。
    async fn migrate(&self, from: ContentState) -> OceResult<bool> {
        let Some(meta) = self.ctl.meta.clone() else {
            return Err(infra("迁移向量库正文失败", "没有可用的元数据库"));
        };
        let started = Instant::now();
        let path = self.path.clone();
        let (conn, mut cursor, end) =
            tokio::task::spawn_blocking(move || -> rusqlite::Result<_> {
                let conn = open_writer(&path)?;
                let cursor = kv_get(&conn, META_CURSOR)?
                    .and_then(|v| v.parse::<i64>().ok())
                    .unwrap_or(0);
                let end: i64 =
                    conn.query_row("SELECT COALESCE(MAX(rowid), 0) FROM chunks", [], |r| {
                        r.get(0)
                    })?;
                Ok((conn, cursor, end))
            })
            .await
            .map_err(|e| infra("迁移向量库正文失败", e))?
            .map_err(|e| infra("迁移向量库正文失败", e))?;
        // 停机时中断进行中的这一批（事务回滚，游标停在上一批），不必等它写完。
        *self
            .task
            .interrupt
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(conn.get_interrupt_handle());
        {
            let mut p = self.ctl.progress();
            p.cursor = Some(cursor);
            p.cursor_end = Some(end);
        }
        tracing::info!(
            state = from.as_str(),
            cursor,
            end,
            "向量库正文迁移开始（在线、分批，可中断）"
        );
        let mut conn = Some(conn);
        let mut errors = 0usize;
        loop {
            if self.task.stopping() {
                return Ok(false);
            }
            let Some(alive) = self.alive.upgrade() else {
                return Ok(false);
            };
            let hi = (cursor + MIGRATE_BATCH_ROWS).min(end).max(cursor);
            let last = hi >= end;
            // 写闸的所有权随这一批一起进阻塞线程：外层任务被中止时，阻塞线程里的事务仍持有写闸直到结束，
            // 不会出现「写闸已放开、迁移还在写库」的交错（停机据此等写闸来确认迁移已真正停下）。
            let gate = self.gate.clone().lock_owned().await;
            let (mut c, meta) = (conn.take().expect("迁移连接"), meta.clone());
            let (c, result) = tokio::task::spawn_blocking(move || {
                let result = migrate_batch(&mut c, &meta, from, cursor, hi, last);
                drop(gate);
                (c, result)
            })
            .await
            .map_err(|e| infra("迁移向量库正文失败", e))?;
            conn = Some(c);
            match result {
                Ok(batch) => {
                    errors = 0;
                    cursor = hi;
                    let mut p = self.ctl.progress();
                    p.migrated_rows += batch.changed;
                    p.missing_rows += batch.missing;
                    p.cursor = Some(cursor);
                    if from == ContentState::Stripping && batch.changed > 0 {
                        p.vacuum = "pending";
                    }
                    if let Some(total) = batch.stalled {
                        p.missing_rows = total;
                        p.cursor = None;
                        p.cursor_end = None;
                        let message = format!(
                            "补回正文没有完成：{total} 行在元数据库里找不到正文，\
                             保持 refilling，下次启动重新补一遍（其中的孤儿向量在启动时身份确认、关联核验通过且孤儿比例不超阈值才会被清理）。请确认 DB_URL 指向原来的元数据库，\
                             或重新上传这些文件后再试"
                        );
                        p.last_error = Some(message.clone());
                        return Err(infra("迁移向量库正文失败", message));
                    }
                    if batch.done {
                        break;
                    }
                }
                Err(_) if self.task.stopping() => {
                    // 停机中断了这一批（事务已回滚，游标停在上一批），下次启动接着做。
                    return Ok(false);
                }
                Err(error) => {
                    errors += 1;
                    tracing::warn!(
                        cursor,
                        "向量库正文迁移一批失败（{errors}/{MIGRATE_MAX_ERRORS}）: {error}"
                    );
                    self.ctl.progress().last_error = Some(error.to_string());
                    if errors >= MIGRATE_MAX_ERRORS {
                        return Err(error);
                    }
                    drop(alive);
                    if !self.task.pause(MIGRATE_RETRY_PAUSE).await {
                        return Ok(false);
                    }
                    continue;
                }
            }
            drop(alive);
            if !self.task.pause(MIGRATE_PAUSE).await {
                return Ok(false);
            }
        }
        let done = if from == ContentState::Stripping {
            ContentState::Meta
        } else {
            ContentState::Local
        };
        self.ctl.set_state(done);
        let elapsed = started.elapsed();
        let migrated = {
            let mut p = self.ctl.progress();
            p.cursor = None;
            p.cursor_end = None;
            p.last_migration_ms = Some(elapsed.as_millis() as i64);
            if done == ContentState::Local {
                p.vacuum = "none";
            }
            p.migrated_rows
        };
        tracing::info!(
            state = done.as_str(),
            migrated,
            elapsed_ms = elapsed.as_millis() as u64,
            "向量库正文迁移完成"
        );
        // 迁移写进 WAL 的页并回主库、截断 WAL（有读者时做不完也无妨，之后的静默检查点会再做）。
        if let Some(conn) = conn {
            let _ = tokio::task::spawn_blocking(move || {
                conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            })
            .await;
        }
        Ok(true)
    }

    /// 去掉正文后收回磁盘：VACUUM 重建整个文件（行变短后留下的页内空洞、溢出页都收回）。
    /// 期间持有写闸（向量写入等待；检索读内存与只读连接，不受影响）；临时库走文件（`temp_store = FILE`），
    /// 不在内存里攒一份整库副本。失败或被停机中断不影响正确性，库里仍记着欠一次，下次启动再做。
    async fn vacuum(&self) {
        let Some(alive) = self.alive.upgrade() else {
            return;
        };
        self.ctl.progress().vacuum = "running";
        let before = db_file_bytes(&self.path);
        let started = Instant::now();
        tracing::info!(
            file_bytes = before,
            "向量库去掉正文后开始 VACUUM（期间暂停向量写入）"
        );
        // 同迁移批：写闸随 VACUUM 一起进阻塞线程，外层被中止也要等 VACUUM 真正结束才放开。
        let gate = self.gate.clone().lock_owned().await;
        let (path, task) = (self.path.clone(), self.task.clone());
        let reader = self.reader.clone();
        let result = tokio::task::spawn_blocking(move || -> rusqlite::Result<bool> {
            let _gate = gate;
            // VACUUM 期间（含收尾的检查点截断）回读池静默：没有映射 / 空闲句柄，新的回读用不带 mmap 的连接。
            let _quiet = reader.quiesce(Duration::from_secs(10));
            let conn = open_writer(&path)?;
            *task.interrupt.lock().unwrap_or_else(|p| p.into_inner()) =
                Some(conn.get_interrupt_handle());
            // 中断句柄登记之后再看一次停机信号：之前发出的停机不会被漏掉。
            let outcome = if task.stopping() {
                Ok(false)
            } else {
                conn.execute_batch("PRAGMA temp_store = FILE; VACUUM;")
                    .map(|()| true)
            };
            *task.interrupt.lock().unwrap_or_else(|p| p.into_inner()) = None;
            if !outcome? {
                return Ok(false);
            }
            kv_set(&conn, META_VACUUM, Some("done"))?;
            // 检查点把 VACUUM 的结果并回主库并截断：返回 busy（有读者挡住）时稍等重试，仍不成功就记日志
            // （库内容无误，只是文件暂时没缩，下次检查点会收回）。
            for attempt in 0..20 {
                let busy = conn
                    .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                        r.get::<_, i64>(0)
                    })
                    .unwrap_or(1);
                if busy == 0 {
                    break;
                }
                if attempt == 19 {
                    tracing::warn!("VACUUM 后的检查点未能截断（有读者占用），文件稍后随检查点收缩");
                } else {
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
            Ok(true)
        })
        .await;
        drop(alive);
        let elapsed = started.elapsed().as_millis() as i64;
        let after = db_file_bytes(&self.path);
        let mut p = self.ctl.progress();
        p.last_vacuum_ms = Some(elapsed);
        match result {
            Ok(Ok(true)) => {
                p.vacuum = "done";
                p.vacuum_reclaimed_bytes = Some(before - after);
                tracing::info!(before, after, elapsed_ms = elapsed, "向量库 VACUUM 完成");
            }
            Ok(Ok(false)) => p.vacuum = "pending",
            Ok(Err(_)) if self.task.stopping() => {
                p.vacuum = "pending";
                tracing::info!("停机中断了向量库 VACUUM（已回滚，下次启动再做）");
            }
            Ok(Err(error)) => {
                p.vacuum = "failed";
                p.last_error = Some(format!("VACUUM 失败: {error}"));
                tracing::warn!("向量库 VACUUM 失败（下次启动再试）: {error}");
            }
            Err(error) => {
                p.vacuum = "failed";
                p.last_error = Some(format!("VACUUM 任务失败: {error}"));
            }
        }
    }
}

/// 建表并升级到 [`SCHEMA_VERSION`]（见模块说明）。全部幂等：加列前先查列在不在，索引 `IF NOT EXISTS`。
/// 旧库第一次升级时建 `embed_key` 部分索引要顺序扫一遍表（存量行该列都是 NULL，索引本身是空的），
/// 之后每次打开只是几条元数据查询。
async fn ensure_schema(pool: &SqlitePool) -> OceResult<()> {
    let ddl = |e: sqlx::Error| infra("初始化向量库表失败", e);
    for sql in [
        "CREATE TABLE IF NOT EXISTS chunks (chunk_id TEXT PRIMARY KEY, content_hash TEXT NOT NULL, \
         content TEXT NOT NULL, blob_name TEXT NOT NULL, path TEXT NOT NULL, \
         start_line INTEGER NOT NULL, end_line INTEGER NOT NULL, vector BLOB NOT NULL, embed_key BLOB)",
        "CREATE INDEX IF NOT EXISTS idx_chunks_blob ON chunks(blob_name)",
        "CREATE TABLE IF NOT EXISTS paths (path_id TEXT PRIMARY KEY, blob_name TEXT NOT NULL, \
         path TEXT NOT NULL, path_document TEXT NOT NULL, vector BLOB NOT NULL, embed_key BLOB)",
        "CREATE INDEX IF NOT EXISTS idx_paths_blob ON paths(blob_name)",
        "CREATE TABLE IF NOT EXISTS oce_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    ] {
        sqlx::query(sql).execute(pool).await.map_err(ddl)?;
    }
    for table in [CHUNKS_TABLE, PATHS_TABLE] {
        let has: Option<i64> = sqlx::query_scalar(&format!(
            "SELECT 1 FROM pragma_table_info('{table}') WHERE name = 'embed_key'"
        ))
        .fetch_optional(pool)
        .await
        .map_err(ddl)?;
        if has.is_none() {
            sqlx::query(&format!("ALTER TABLE {table} ADD COLUMN embed_key BLOB"))
                .execute(pool)
                .await
                .map_err(ddl)?;
        }
        sqlx::query(&format!(
            "CREATE INDEX IF NOT EXISTS idx_{table}_embed_key ON {table}(embed_key) \
             WHERE embed_key IS NOT NULL"
        ))
        .execute(pool)
        .await
        .map_err(ddl)?;
    }
    sqlx::query(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))
        .execute(pool)
        .await
        .map_err(ddl)?;
    Ok(())
}

/// 元数据库的身份：元数据库自己 `oce_meta` 表里的稳定随机标识（键 `instance_id`，一次写入、之后不变；
/// 换成另一个库、或启动时新建出来的空库都不同，不依赖迁移时间）。不是 oce 的元数据库（没有 sqlx 迁移表，
/// 例如测试里的最小库）时返回 `None`。`create`：缺标识时生成并写入（读写打开、不创建文件）；
/// 不允许写（只读文件系统等）时按没有身份处理。
fn meta_identity(path: &Path, create: bool) -> OceResult<Option<String>> {
    use rusqlite::{Connection, OpenFlags, OptionalExtension};
    let err = |e: rusqlite::Error| infra("读取元数据库身份失败", e);
    let flags = if create {
        OpenFlags::SQLITE_OPEN_READ_WRITE
    } else {
        OpenFlags::SQLITE_OPEN_READ_ONLY
    } | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags).map_err(err)?;
    conn.busy_timeout(Duration::from_secs(5)).map_err(err)?;
    let exists = |name: &str| -> rusqlite::Result<bool> {
        conn.query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [name],
            |_| Ok(()),
        )
        .optional()
        .map(|v| v.is_some())
    };
    if !exists("_sqlx_migrations").map_err(err)? {
        return Ok(None);
    }
    let read = |conn: &Connection| {
        conn.query_row(
            "SELECT value FROM oce_meta WHERE key = ?1",
            [META_INSTANCE_ID],
            |r| r.get::<_, String>(0),
        )
        .optional()
    };
    if exists("oce_meta").map_err(err)? {
        if let Some(id) = read(&conn).map_err(err)? {
            return Ok(Some(id));
        }
    }
    if !create {
        return Ok(None);
    }
    let write = || -> rusqlite::Result<Option<String>> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS oce_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
        )?;
        conn.execute(
            "INSERT OR IGNORE INTO oce_meta (key, value) VALUES (?1, \
             lower(hex(randomblob(4))) || '-' || lower(hex(randomblob(2))) || '-' || \
             lower(hex(randomblob(2))) || '-' || lower(hex(randomblob(2))) || '-' || \
             lower(hex(randomblob(6))))",
            [META_INSTANCE_ID],
        )?;
        read(&conn)
    };
    match write() {
        Ok(id) => Ok(id),
        Err(e) => {
            tracing::warn!("无法在元数据库写入身份标识（按没有身份处理）: {e}");
            Ok(None)
        }
    }
}

/// 元数据库 `chunks` 表是否为空（没有这张表也算空）。
fn meta_chunks_empty(path: &Path) -> OceResult<bool> {
    use rusqlite::{Connection, OpenFlags, OptionalExtension};
    let err = |e: rusqlite::Error| infra("检查元数据库失败", e);
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(err)?;
    let has_table = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'chunks'",
            [],
            |_| Ok(()),
        )
        .optional()
        .map_err(err)?;
    if has_table.is_none() {
        return Ok(true);
    }
    let any = conn
        .query_row("SELECT 1 FROM chunks LIMIT 1", [], |_| Ok(()))
        .optional()
        .map_err(err)?;
    Ok(any.is_none())
}

/// `98b77ac` 把迁移 1 的 `installed_on` 时间戳（形如 `2026-12-13 12:34:56`）记成了身份；本版本的身份是
/// `xxxxxxxx-xxxx-...` 的十六进制 UUID，首段 8 位，不会与「四位年份开头」混淆。
pub(crate) fn is_legacy_identity(id: &str) -> bool {
    let b = id.as_bytes();
    b.len() >= 10
        && b[..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
}

/// 向量库里每张表的不同 blob 名按序均匀抽样（至多 `max` 个，分布在全表）；`chunks` 空时抽 `paths`。
/// 走 `blob_name` 索引，不读正文。
async fn sample_blobs(pool: &SqlitePool, max: usize) -> OceResult<Vec<String>> {
    let db = |e: sqlx::Error| infra("抽样向量库 blob 失败", e);
    for table in [CHUNKS_TABLE, PATHS_TABLE] {
        let names: Vec<String> =
            sqlx::query_scalar(&format!("SELECT blob_name FROM {table} GROUP BY blob_name"))
                .fetch_all(pool)
                .await
                .map_err(db)?;
        if names.is_empty() {
            continue;
        }
        let step = names.len().div_ceil(max).max(1);
        return Ok(names.into_iter().step_by(step).collect());
    }
    Ok(Vec::new())
}

/// 首次绑定：向量库没有可信的元数据库身份记录时，确认两库配对并记录当前元数据库的身份。
/// 外层 `Err` 是基础设施错误；内层 `Err(原因)` = 没有通过（调用方保持 local / 不确认身份、服务照常启动）。
/// - 向量库为空（新装）：直接绑定；
/// - 非空：抽样 blob 在当前元数据库 `blobs` 里存在的比例必须 ≥ [`ASSOC_MIN_RATIO`]；
/// - 元数据库身份生成 / 写入失败、记录身份失败：都不算绑定成功。
async fn bind_identity(pool: &SqlitePool, meta: &Path) -> OceResult<Result<(), String>> {
    let sample = sample_blobs(pool, ASSOC_SAMPLE_MAX).await?;
    if !sample.is_empty() {
        let reader = ReaderPool::new(meta.to_path_buf());
        let names: Vec<&str> = sample.iter().map(String::as_str).collect();
        let Some(present) = reader.meta_blobs(&names)? else {
            return Ok(Err(format!(
                "当前元数据库 {} 没有 blobs 表，无法核验它与非空向量库是否配对",
                meta.display()
            )));
        };
        let hit = sample
            .iter()
            .filter(|n| present.contains(n.as_str()))
            .count();
        let ratio = hit as f64 / sample.len() as f64;
        if ratio < ASSOC_MIN_RATIO {
            return Ok(Err(format!(
                "向量库非空且没有可信的元数据库身份记录，但抽样的 {} 个 blob 里只有 {hit} 个（{:.1}%）登记在当前元数据库 {} 里，\
                 低于 {:.0}% 的配对阈值——像是 DB_URL / MILVUS_ENDPOINT 指错了库；请核对路径后重启",
                sample.len(),
                ratio * 100.0,
                meta.display(),
                ASSOC_MIN_RATIO * 100.0
            )));
        }
    }
    let meta_path = meta.to_path_buf();
    let current = tokio::task::spawn_blocking(move || meta_identity(&meta_path, true))
        .await
        .map_err(|e| infra("读取元数据库身份失败", e))?;
    let current = match current {
        Ok(current) => current,
        Err(e) => return Ok(Err(format!("读取 / 写入元数据库身份失败: {e}"))),
    };
    let Some(current) = current else {
        return Ok(Err(format!(
            "无法取得或写入元数据库 {} 的身份标识（不是 OCE 的元数据库、只读或写入失败）",
            meta.display()
        )));
    };
    let recorded = sqlx::query("INSERT OR REPLACE INTO oce_meta (key, value) VALUES (?, ?)")
        .bind(META_DB_IDENTITY)
        .bind(&current)
        .execute(pool)
        .await;
    Ok(match recorded {
        Ok(_) => {
            tracing::info!(identity = %current, sampled = sample.len(), "向量库已绑定元数据库身份");
            Ok(())
        }
        Err(e) => Err(format!("记录元数据库身份失败: {e}")),
    })
}

/// 正文已经（部分）迁到元数据库时，确认现在配置的元数据库还是原来那个。返回身份是否已被确认
/// （向量库记录的身份与当前元数据库的身份一致）——只有确认过才允许任何破坏性清理（删孤儿行）：
/// - 记录过身份而现在不同：拒绝打开；
/// - 记录了身份且完全一致：放行，即使元数据库 chunks 为空（GC 清空后崩溃留下的合法空库）；
/// - 没有记录过身份（旧版本建的库）：向量库有行而元数据库 chunks 是空的拒绝打开（像是 `DB_URL` 指错、
///   新建出空库）；否则可以打开，返回未确认，由调用方做关联核验（[`bind_identity`]）后才确认。
async fn check_meta_db(
    pool: &SqlitePool,
    meta: &Path,
    stored: ContentState,
    recorded: Option<&str>,
    current: Option<&str>,
) -> OceResult<bool> {
    let refuse = |why: String| {
        Err(infra(
            "打开向量库失败",
            format!(
                "向量库的 chunk 正文已迁到元数据库（状态 {}），但{why}；请恢复原来的元数据库（DB_URL），\
                 或删除向量库文件后重建索引",
                stored.as_str()
            ),
        ))
    };
    if let Some(recorded) = recorded {
        if current != Some(recorded) {
            return refuse(format!(
                "当前元数据库 {} 不是去掉正文时用的那个（身份 {} ≠ 记录的 {recorded}）",
                meta.display(),
                current.unwrap_or("未知")
            ));
        }
        return Ok(true);
    }
    if meta_chunks_empty(meta)? {
        let vector_rows: Option<i64> = sqlx::query_scalar("SELECT 1 FROM chunks LIMIT 1")
            .fetch_optional(pool)
            .await
            .map_err(|e| infra("检查向量库失败", e))?;
        if vector_rows.is_some() {
            return refuse(format!(
                "当前元数据库 {} 的 chunks 表是空的（像是新建出来的空库）",
                meta.display()
            ));
        }
    }
    tracing::warn!(
        meta = %meta.display(),
        current = current.unwrap_or("无"),
        "向量库的正文已迁到元数据库，但没有可信的元数据库身份记录（旧版本建的库）：先做关联核验，\
         通过才绑定并允许孤儿清理，否则身份保持未确认（不做破坏性清理）"
    );
    Ok(false)
}

/// 读出持久化的正文存放状态，按配置决定本次的状态（变了就写回并把迁移游标归零），并校验元数据库可用、
/// 且仍是去掉正文时的那个库（[`check_meta_db`]）。
async fn open_content(pool: &SqlitePool, opts: &ContentOptions) -> OceResult<ContentCtl> {
    let db = |e: sqlx::Error| infra("读取向量库正文存放状态失败", e);
    let get = |key: &'static str| async move {
        sqlx::query_scalar::<_, String>("SELECT value FROM oce_meta WHERE key = ?")
            .bind(key)
            .fetch_optional(pool)
            .await
    };
    let stored = get(META_STATE)
        .await
        .map_err(db)?
        .and_then(|v| ContentState::parse(&v))
        .unwrap_or(ContentState::Local);
    let meta_path = opts.meta_db.clone().filter(|p| {
        let ok = p.is_file();
        if !ok {
            tracing::warn!(path = %p.display(), "元数据库文件不存在，chunk 正文留在向量库");
        }
        ok
    });
    let mut state = stored.next(opts.dedup && meta_path.is_some());
    if state != ContentState::Local && meta_path.is_none() {
        return Err(infra(
            "打开向量库失败",
            format!(
                "向量库的 chunk 正文已迁到元数据库（状态 {}），当前却没有可用的 SQLite 元数据库；\
                 请恢复原来的元数据库（DB_URL），或删除向量库文件后重建索引",
                stored.as_str()
            ),
        ));
    }
    let mut confirmed = false;
    let mut bind_blocked: Option<String> = None;
    if let (Some(meta), true) = (&meta_path, state != ContentState::Local) {
        let recorded_raw = get(META_DB_IDENTITY).await.map_err(db)?;
        // 98b77ac 记录的是迁移时间戳（`installed_on`）：不是本版本的 UUID 身份，视为「未知身份」，重新核验后绑定。
        let recorded = recorded_raw.filter(|r| {
            let legacy = is_legacy_identity(r);
            if legacy {
                tracing::warn!(recorded = %r, "向量库记录的是旧格式（迁移时间戳）的元数据库身份，按未知身份重新核验关联");
            }
            !legacy
        });
        let current = meta_identity(meta, false)?;
        if stored != ContentState::Local {
            // 正文已（部分）在元数据库：身份不符 / 空库一律按原逻辑拒绝；没有可信身份记录时再尝试关联核验后绑定。
            confirmed =
                check_meta_db(pool, meta, stored, recorded.as_deref(), current.as_deref()).await?;
            if recorded.is_none() {
                match bind_identity(pool, meta).await? {
                    Ok(()) => confirmed = true,
                    Err(why) => {
                        tracing::error!(
                            "向量库与元数据库的关联核验没有通过，身份保持未确认（不做破坏性清理）: {why}"
                        );
                        bind_blocked = Some(why);
                    }
                }
            }
        } else {
            // 正文还都在向量库（local）：要去掉正文之前必须确认两库配对；确认不了就保持 local（检索照常，不去正文）。
            let verdict = match recorded.as_deref() {
                Some(r) if current.as_deref() == Some(r) => Ok(()),
                Some(r) => Err(format!(
                    "向量库记录的元数据库身份 {r} 与当前元数据库 {} 的身份 {} 不同，拒绝覆盖",
                    meta.display(),
                    current.as_deref().unwrap_or("未知")
                )),
                None => bind_identity(pool, meta).await?,
            };
            match verdict {
                Ok(()) => confirmed = true,
                Err(why) => {
                    tracing::error!(
                        "不去掉向量库 chunk 正文（保持 local，检索不受影响）、不清理孤儿向量: {why}"
                    );
                    bind_blocked = Some(why);
                    state = ContentState::Local;
                }
            }
        }
    }
    if state != stored {
        let mut tx = pool.begin().await.map_err(db)?;
        for (key, value) in [(META_STATE, state.as_str()), (META_CURSOR, "0")] {
            sqlx::query("INSERT OR REPLACE INTO oce_meta (key, value) VALUES (?, ?)")
                .bind(key)
                .bind(value)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
        sqlx::query("DELETE FROM oce_meta WHERE key = ?")
            .bind(META_REFILL_MISSING)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;
        tracing::info!(
            from = stored.as_str(),
            to = state.as_str(),
            "向量库 chunk 正文存放方式变更，后台迁移"
        );
    }
    let vacuum = get(META_VACUUM).await.map_err(db)?;
    let ctl = ContentCtl::new(
        meta_path.map(|p| Arc::new(ReaderPool::new(p))),
        state,
        opts,
        confirmed,
        bind_blocked,
    );
    ctl.progress().vacuum = match vacuum.as_deref() {
        Some("pending") => "pending",
        Some("done") => "done",
        _ => "none",
    };
    Ok(ctl)
}

// ------------------------------------------------------------------ 存储

/// 个人模式向量存储，克隆开销为一次 `Arc` 计数。
#[derive(Clone)]
pub struct EmbeddedVectorStore {
    pool: SqlitePool,
    /// 回读正文用的同步只读连接池（WAL 下与写连接并发，不占用写入/加载连接）。
    reader: Arc<ReaderPool>,
    /// 写入计数与「已排队的静默检查点任务」标记（见 `note_write`）。
    write_epoch: Arc<AtomicU64>,
    ckpt_pending: Arc<AtomicBool>,
    /// 写入/回读静默后释放 SQLite 连接缓存（见 `IdleRelease`）。
    idle: Arc<IdleRelease>,
    _close: Arc<CloseGuard>,
    state: Arc<RwLock<State>>,
    /// 串行化写入，避免「SQLite 已写、内存次序相反」的交错。
    write_gate: Arc<tokio::sync::Mutex<()>>,
    path: PathBuf,
    dim: usize,
    /// 两张表各自是否维护 int8 粗排副本（见 `kernel::quant_enabled`、[`Self::open_with_quant_paths`]）。
    quant: TableQuant,
    /// 精排副本是否存 f16（见 `kernel::f16_enabled`）。
    f16: bool,
    /// 正文是否常驻内存（见 `content_resident`）。
    resident: Arc<AtomicBool>,
    /// chunk 检索的扫描合并队列（并发请求共享一次库扫描）。
    scan_queue: Arc<ScanQueue>,
    /// chunk 正文存放（向量库 / 元数据库）与迁移进度（见 [`ContentOptions`]）。
    content: Arc<ContentCtl>,
    /// 增量建索引复用向量的累计观测（`record_embed_reuse`）。
    reuse: Arc<Mutex<EmbedReuseStat>>,
    /// 后台正文迁移任务（拉起、停机）。
    content_task: Arc<ContentTask>,
}

impl EmbeddedVectorStore {
    /// 打开（不存在则创建）SQLite 文件并把全部向量载入内存。int8 粗排副本按 `OCE_VECTOR_QUANT` 决定
    /// （默认两张表都维护）。
    pub async fn open(path: impl AsRef<Path>, dim: usize) -> OceResult<Self> {
        Self::open_with_quant_paths(path, dim, true).await
    }

    /// 同 [`Self::open`]，另由调用方指定路径表是否维护 int8 粗排副本（装配层传入配置
    /// `OCE_VECTOR_QUANT_PATHS` 的有效值）；`OCE_VECTOR_QUANT=off` 全局关闭时路径表必然关闭。
    ///
    /// 关闭后路径检索改为对 scope 内每一行做精确点积，返回精确 top-k：同一行两种模式的分数逐位相同，
    /// 所以结果与开启时一致或更精确；省下路径行数 × (维度 + 4) 字节，代价是扫描读 f16 而不是 int8 副本。
    pub async fn open_with_quant_paths(
        path: impl AsRef<Path>,
        dim: usize,
        quant_paths: bool,
    ) -> OceResult<Self> {
        let quant = kernel::quant_enabled();
        let quant = TableQuant {
            chunks: quant,
            paths: quant && quant_paths,
        };
        Self::open_inner(
            path,
            dim,
            quant,
            kernel::f16_enabled(),
            content_resident(),
            ContentOptions::default(),
        )
        .await
    }

    /// 同 [`Self::open_with_quant_paths`]，另指定 chunk 正文的存放方式（装配层传入：元数据库是 SQLite 文件时
    /// 的路径与 `OCE_VECTOR_DEDUP_CONTENT` / `OCE_VECTOR_VACUUM_AFTER_DEDUP` 的有效值）。
    pub async fn open_with_content(
        path: impl AsRef<Path>,
        dim: usize,
        quant_paths: bool,
        content: ContentOptions,
    ) -> OceResult<Self> {
        let quant = kernel::quant_enabled();
        let quant = TableQuant {
            chunks: quant,
            paths: quant && quant_paths,
        };
        Self::open_inner(
            path,
            dim,
            quant,
            kernel::f16_enabled(),
            content_resident(),
            content,
        )
        .await
    }

    /// 显式指定 int8、f16、正文常驻与正文存放（测试与基准用）。
    pub async fn open_with_content_opts(
        path: impl AsRef<Path>,
        dim: usize,
        quant: bool,
        f16: bool,
        resident: bool,
        content: ContentOptions,
    ) -> OceResult<Self> {
        Self::open_inner(path, dim, TableQuant::both(quant), f16, resident, content).await
    }

    /// 分别指定 chunk 表与路径表是否维护 int8 粗排副本（测试与基准用）。
    pub async fn open_with_table_quant(
        path: impl AsRef<Path>,
        dim: usize,
        quant_chunks: bool,
        quant_paths: bool,
        f16: bool,
        resident: bool,
    ) -> OceResult<Self> {
        let quant = TableQuant {
            chunks: quant_chunks,
            paths: quant_paths,
        };
        Self::open_inner(path, dim, quant, f16, resident, ContentOptions::default()).await
    }

    /// 显式指定 int8 粗排与 f16 精排副本两个开关（测试与基准用）。
    pub async fn open_with_f16(
        path: impl AsRef<Path>,
        dim: usize,
        quant: bool,
        f16: bool,
    ) -> OceResult<Self> {
        Self::open_inner(
            path,
            dim,
            TableQuant::both(quant),
            f16,
            content_resident(),
            ContentOptions::default(),
        )
        .await
    }

    /// 同时显式指定正文是否常驻（测试与基准用）。
    pub async fn open_with_opts(
        path: impl AsRef<Path>,
        dim: usize,
        quant: bool,
        f16: bool,
        resident: bool,
    ) -> OceResult<Self> {
        Self::open_inner(
            path,
            dim,
            TableQuant::both(quant),
            f16,
            resident,
            ContentOptions::default(),
        )
        .await
    }

    /// 显式指定是否启用 int8 粗排 + f32 精排（默认开启，环境变量 `OCE_VECTOR_QUANT=off` 可关闭）。
    pub async fn open_with(path: impl AsRef<Path>, dim: usize, quant: bool) -> OceResult<Self> {
        Self::open_inner(
            path,
            dim,
            TableQuant::both(quant),
            kernel::f16_enabled(),
            content_resident(),
            ContentOptions::default(),
        )
        .await
    }

    async fn open_inner(
        path: impl AsRef<Path>,
        dim: usize,
        quant: TableQuant,
        f16: bool,
        resident: bool,
        content: ContentOptions,
    ) -> OceResult<Self> {
        let path = path.as_ref().to_path_buf();
        // WAL + NORMAL：提交不再每次 fsync，批量写入明显更快；崩溃最多丢最近几次提交，
        // 而向量可由 chunk 重新嵌入补齐（pending 机制），不影响一致性。
        let options = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
            // 只对新建库生效：一行向量 4KB+正文，默认 4KB 页会让每行都落进溢出页链，
            // 16KB 页让一行基本落在一个页内，写入页数与读取（启动加载）都更少。
            .page_size(16384)
            // 与元数据库同样的写事务调优（持久性设置 synchronous=NORMAL 不变）：
            // 默认 1000 页就 checkpoint 一次，大批量写入时 checkpoint 频繁且每次都 fsync。
            .pragma("wal_autocheckpoint", "10000")
            // 检查点完成后把 WAL 文件截回这个上限，避免一次大批量写入后文件永远停在峰值大小。
            .pragma("journal_size_limit", JOURNAL_SIZE_LIMIT.to_string())
            // 页缓存只给 16MiB：启动时整库顺序读进内存表后，页缓存再留 64MiB 就是纯重复占用
            // （向量已在内存表里）；写入是追加为主，16MiB 足够，实测建索引耗时不变、RSS 低约 50MB。
            .pragma("cache_size", "-16384")
            .pragma("temp_store", "MEMORY");
        // 单连接：写入本就串行，也避免多连接的锁竞争。
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .map_err(|e| infra("打开向量库失败", e))?;
        ensure_schema(&pool).await?;
        let content_ctl = Arc::new(open_content(&pool, &content).await?);
        let reader = Arc::new(ReaderPool::new(path.clone()));
        let write_epoch = Arc::new(AtomicU64::new(0));
        let idle = Arc::new(IdleRelease {
            pool: pool.clone(),
            reader: reader.clone(),
            meta_reader: content_ctl.meta.clone(),
            write_epoch: write_epoch.clone(),
        });
        let store = Self {
            pool,
            reader,
            write_epoch,
            ckpt_pending: Arc::new(AtomicBool::new(false)),
            idle,
            _close: Arc::new(CloseGuard(path.clone())),
            state: Arc::new(RwLock::new(State::new(dim, quant, f16))),
            write_gate: Arc::new(tokio::sync::Mutex::new(())),
            path,
            dim,
            quant,
            f16,
            resident: Arc::new(AtomicBool::new(resident)),
            scan_queue: Arc::new(ScanQueue::new()),
            content: content_ctl,
            reuse: Arc::new(Mutex::new(EmbedReuseStat::default())),
            content_task: Arc::new(ContentTask::default()),
        };
        store.load().await?;
        // 加载连接已关闭、没有读者：把上次运行遗留的 WAL 并回主库并截断。
        checkpoint_truncate(&store.pool).await;
        store.idle.spawn();
        if !content.defer_start {
            store.sweep_orphans_before_serving().await;
            store.start_content_migration(None);
        }
        Ok(store)
    }

    fn migration_job(&self) -> MigrationJob {
        MigrationJob {
            path: self.path.clone(),
            reader: self.reader.clone(),
            ctl: self.content.clone(),
            gate: self.write_gate.clone(),
            alive: Arc::downgrade(&self._close),
            task: self.content_task.clone(),
            write_epoch: self.write_epoch.clone(),
            vacuum_quiet: self.content.vacuum_quiet,
            mem: self.state.clone(),
        }
    }

    /// 启动孤儿清理：删掉向量库里 blob 已不在元数据库的行（并同步内存向量表）。**必须在开始监听之前、
    /// 没有任何并发 ingest / 嵌入时调用并等它做完**（容器 `start()` 的第一步）：它绕过按 blob 的嵌入闸，
    /// 普通运行期间不再有这条删除路径（运行期间的孤儿由 GC 的 `delete_vectors_if_gone` 处理）。
    /// 只在元数据库身份已确认（匹配或首次绑定的关联核验通过）且正文已依赖元数据库时执行；孤儿行占比超过
    /// [`SWEEP_MAX_ORPHAN_RATIO`] 视为疑似配置错误、拒绝清理。任何不清理 / 出错都只记日志与报表
    /// （`vector.content.sweep_skipped`），不影响启动与检索。每个存储只执行一次。
    pub async fn sweep_orphans_before_serving(&self) {
        if self.content_task.swept.swap(true, Ordering::AcqRel) {
            return;
        }
        if self.content.meta.is_none() || self.content.state() == ContentState::Local {
            return;
        }
        let skipped = if !self.content.identity_confirmed {
            Some(
                self.content
                    .bind_blocked
                    .clone()
                    .unwrap_or_else(|| "元数据库身份未确认".to_owned()),
            )
        } else {
            match self.migration_job().sweep_orphans().await {
                Ok(None) => None,
                Ok(Some(why)) => Some(why),
                Err(error) => Some(format!("孤儿清理出错（下次启动重试）: {error}")),
            }
        };
        if let Some(why) = skipped {
            tracing::error!("向量库孤儿清理已跳过: {why}");
            self.content.progress().sweep_skipped = Some(why);
        }
    }

    /// 有进行中的正文迁移，或去掉正文后欠着一次 VACUUM（且配置允许）时，拉起后台任务（只拉起一次）。
    /// 迁移本身是短批、在线的，立即开始；VACUUM 先等 `vacuum_gate`（装配层给出，例如等启动时的符号回填跑完），
    /// 再等向量写入静默 [`ContentOptions::vacuum_quiet`]。没有要做的事时什么也不做。
    pub fn start_content_migration(&self, vacuum_gate: Option<VacuumGate>) {
        let state = self.content.state();
        let vacuum_due = self.content.vacuum && self.content.progress().vacuum == "pending";
        if !matches!(state, ContentState::Stripping | ContentState::Refilling)
            && !(state == ContentState::Meta && vacuum_due)
        {
            return;
        }
        if self.content_task.started.swap(true, Ordering::AcqRel) {
            return;
        }
        let job = self.migration_job();
        let handle = tokio::spawn(job.run(vacuum_gate));
        *self
            .content_task
            .handle
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(handle);
    }

    /// 关闭向量库的全部文件句柄：回读池（向量库与元数据库）的连接先关，再关 sqlx 连接池（最后一个连接关闭时
    /// SQLite 顺带检查点并清掉 `-wal` / `-shm`）。用于容器停机之后：Windows 下仍被占用的文件不能改名 / 删除。
    /// 应在迁移任务停止（[`Self::shutdown_content_migration`]）之后调用；之后不要再用本存储读写。
    pub async fn close(&self) {
        self.reader.release_idle(0);
        if let Some(meta) = &self.content.meta {
            meta.release_idle(0);
        }
        self.pool.close().await;
    }

    /// 通知后台正文迁移停下（不等待，可在收到停机信号时立即调用）：批间的停顿与等待立即返回，
    /// 进行中的迁移批与 VACUUM 被中断（事务回滚，游标与「欠一次 VACUUM」都还在，下次启动续做）。
    /// VACUUM 期间向量写入都在等写闸：停机信号一到就中断它，HTTP 排空才不会被它拖住。
    pub fn request_stop_content_migration(&self) {
        let task = &self.content_task;
        task.stop.store(true, Ordering::Release);
        task.wake.notify_waiters();
        if let Some(interrupt) = task
            .interrupt
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            interrupt.interrupt();
        }
    }

    /// 停机：先 [`Self::request_stop_content_migration`]，再等后台任务退出（最多 `CONTENT_SHUTDOWN_WAIT`，
    /// 超时中止）。迁移批与 VACUUM 在阻塞线程里持有写闸直到真正结束，所以最后再取一次写闸：返回时阻塞线程里
    /// 已没有还在写库的迁移（外层被中止时也一样）。
    pub async fn shutdown_content_migration(&self) {
        self.request_stop_content_migration();
        let task = &self.content_task;
        let handle = task.handle.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(mut handle) = handle
            && tokio::time::timeout(CONTENT_SHUTDOWN_WAIT, &mut handle)
                .await
                .is_err()
        {
            tracing::warn!("向量库正文迁移未在时限内停下，已中止");
            handle.abort();
        }
        if tokio::time::timeout(CONTENT_SHUTDOWN_WAIT, self.write_gate.lock())
            .await
            .is_err()
        {
            tracing::warn!("等待向量库迁移的阻塞操作结束超时");
        }
    }

    /// 后台正文迁移任务是否已经结束（或从未拉起）。测试用：补回停在 `refilling` 时 [`Self::content_settled`]
    /// 永远为假，用它等任务退出。
    #[doc(hidden)]
    pub fn content_task_finished(&self) -> bool {
        self.content_task
            .handle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .is_none_or(tokio::task::JoinHandle::is_finished)
    }

    /// 回读正文的入口（按当前正文存放状态选向量库或元数据库）。
    fn content_reader(&self) -> ContentReader {
        ContentReader {
            local: self.reader.clone(),
            ctl: self.content.clone(),
        }
    }

    /// 后台正文迁移与 VACUUM 是否都已结束（测试用）。
    #[doc(hidden)]
    pub fn content_settled(&self) -> bool {
        let state = self.content.state();
        let vacuum = self.content.progress().vacuum;
        matches!(state, ContentState::Local | ContentState::Meta)
            && (vacuum != "pending" || !self.content.vacuum)
            && vacuum != "running"
    }

    /// 正文存放状态与迁移进度（存储报表 `vector.content`）。
    pub fn content_stat(&self) -> VectorContentStat {
        self.content.stat()
    }

    /// 仅测试用：直接读向量库文件里某个 blob 的行 `(主键, 原始向量字节, 正文列)`，按主键排序；
    /// `paths` 表没有正文列，返回空串。供上层测试逐位比较复用的向量与重新嵌入的向量。
    #[doc(hidden)]
    pub fn read_raw_rows(
        path: &Path,
        table: &str,
        blob_name: &str,
    ) -> OceResult<Vec<(String, Vec<u8>, String)>> {
        let sql = match table {
            CHUNKS_TABLE => {
                "SELECT chunk_id, vector, content FROM chunks WHERE blob_name = ?1 ORDER BY chunk_id"
            }
            PATHS_TABLE => {
                "SELECT path_id, vector, '' FROM paths WHERE blob_name = ?1 ORDER BY path_id"
            }
            other => return Err(infra("读取向量库行失败", format!("未知的表 {other}"))),
        };
        let read = || -> rusqlite::Result<Vec<(String, Vec<u8>, String)>> {
            let conn = rusqlite::Connection::open_with_flags(
                path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?;
            let mut stmt = conn.prepare(sql)?;
            stmt.query_map([blob_name], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect()
        };
        read().map_err(|e| infra("读取向量库行失败", e))
    }

    /// 立即做一次空闲释放（不等静默周期）：写连接归还页缓存、只读连接池只留一条。返回是否释放了什么。
    /// 仅测试 / 基准用；正常运行由后台任务在静默之后自动做。
    #[doc(hidden)]
    pub async fn release_idle_memory(&self) -> bool {
        let writer = self.idle.release_writer().await;
        let readers = self.reader.release_idle(READER_IDLE_KEEP);
        let meta = self
            .content
            .meta
            .as_ref()
            .map_or(0, |m| m.release_idle(READER_IDLE_KEEP));
        writer || readers > 0 || meta > 0
    }

    /// 启动加载：在一个阻塞线程里用独立的只读同步连接，于同一个读事务（WAL 快照）里顺序扫描
    /// chunks 与 paths 并直接装表。相比 sqlx 分页 `fetch_all`，省掉每行的 `SqliteRow` 值拷贝，
    /// 向量借用 SQLite 页缓冲解码进可复用的缓冲，归一化/量化也不再每行分配 `Vec`。
    async fn load(&self) -> OceResult<()> {
        let (path, dim, quant, f16) = (self.path.clone(), self.dim, self.quant, self.f16);
        let resident = self.is_resident();
        // 正文常驻且（部分）已去掉时，启动加载从元数据库取正文。
        let meta = self
            .content
            .meta_reader()
            .map(|m| m.path.clone())
            .filter(|_| resident);
        let (state, skipped) = tokio::task::spawn_blocking(move || {
            load_state(&path, dim, quant, f16, resident, meta.as_deref())
        })
        .await
        .map_err(|e| infra("加载向量库任务失败", e))?
        .map_err(|e| infra("加载向量失败", e))?;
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

    /// 在阻塞线程里执行 CPU 密集的检索，不占用 tokio worker；扫描本身再分片投到共享扫描池。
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

    /// 记一次写入，并在写入静默 `CHECKPOINT_QUIET` 后做一次 WAL 截断检查点。
    /// 只读连接不再是「最后一个关闭的连接」，关闭时不会顺带检查点，所以必须主动做；
    /// 批量写入期间不触发（仍由 `wal_autocheckpoint` 管），不影响写入吞吐。
    fn note_write(&self) {
        self.write_epoch.fetch_add(1, Ordering::Relaxed);
        if self.ckpt_pending.swap(true, Ordering::AcqRel) {
            return;
        }
        let (pool, epoch, pending) = (
            self.pool.clone(),
            self.write_epoch.clone(),
            self.ckpt_pending.clone(),
        );
        tokio::spawn(async move {
            let mut seen = epoch.load(Ordering::Relaxed);
            loop {
                tokio::time::sleep(CHECKPOINT_QUIET).await;
                let now = epoch.load(Ordering::Relaxed);
                if now == seen {
                    break;
                }
                seen = now;
            }
            pending.store(false, Ordering::Release);
            checkpoint_truncate(&pool).await;
        });
    }

    fn is_resident(&self) -> bool {
        self.resident.load(Ordering::Relaxed)
    }

    /// 多条查询同一次扫描；`search` 即 Q=1 的特例。
    async fn search_chunks(
        &self,
        queries: Vec<Vec<f32>>,
        allowed: Option<&[String]>,
        top_k: usize,
        vector_threshold: f64,
    ) -> OceResult<Vec<Vec<SearchHit>>> {
        let n = queries.len();
        if n == 0 || top_k == 0 || matches!(allowed, Some([])) {
            return Ok(vec![Vec::new(); n]);
        }
        for q in &queries {
            self.check_dim(q)?;
        }
        let qs: Vec<Vec<f32>> = queries.iter().map(|q| normalized(q)).collect();
        // blob id 一经分配不回收，解析一次即可供重扫复用。
        let scope = {
            let st = self
                .state
                .read()
                .map_err(|_| infra("向量库状态", "锁已中毒"))?;
            allowed.map(|names| st.chunks.resolve_blobs(names))
        };
        self.scan_resolved(qs, scope, top_k, vector_threshold).await
    }

    /// 内联路径：在当前任务线程里扫描并同步回读；回读发现不一致时先让出执行权
    /// （current_thread 运行时里写入任务可能只差一次 `.await` 恢复就能更新内存），再重扫。
    async fn scan_inline(
        &self,
        resident: bool,
        scope: Option<&[u32]>,
        qs: &[Vec<f32>],
        top_k: usize,
        threshold: f64,
        after_scan: &mut (dyn FnMut(usize) + Send),
    ) -> OceResult<Vec<Vec<SearchHit>>> {
        for attempt in 0.. {
            let (hits, ok) = scan_attempt(
                &self.state,
                &self.content_reader(),
                resident,
                scope,
                qs,
                self.dim,
                top_k,
                threshold,
                attempt,
                after_scan,
            )?;
            if ok {
                return Ok(hits);
            }
            if attempt == 0 {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }
        Ok(Vec::new())
    }

    /// 解析好 scope 后做一次扫描：小库直接在当前任务线程里算，否则进合并队列。
    async fn scan_resolved(
        &self,
        qs: Vec<Vec<f32>>,
        scope: Option<Vec<u32>>,
        top_k: usize,
        vector_threshold: f64,
    ) -> OceResult<Vec<Vec<SearchHit>>> {
        let (dim, n) = (self.dim, qs.len());
        let resident = self.is_resident();
        let inline = {
            let st = self
                .state
                .read()
                .map_err(|_| infra("向量库状态", "锁已中毒"))?;
            // 小库 / 小 scope 的扫描只要几十微秒，直接在当前任务线程里算：
            // 省掉 spawn_blocking 的线程切换，也避免阻塞线程池冷启动造成的尾延迟。
            let rows = st.chunks.scope_rows(scope.as_deref());
            rows.saturating_mul(dim).saturating_mul(n) <= INLINE_MAX_WORK.load(Ordering::Relaxed)
        };
        if inline {
            // 非常驻时这里的正文回读是同步的 SQLite 小查询（页缓存命中约百微秒），
            // 会在 tokio worker 上短暂阻塞——代价比切到 sqlx 异步通道再回来小得多。
            return self
                .scan_inline(
                    resident,
                    scope.as_deref(),
                    &qs,
                    top_k,
                    vector_threshold,
                    &mut |_| {},
                )
                .await;
        }
        self.search_chunks_queued(qs, scope, top_k, vector_threshold)
            .await
    }

    /// 非内联路径：进扫描合并队列，同 (scope, top_k, 阈值) 且已在排队的请求并成一次扫描。
    /// 结果与逐请求单独扫描逐位相同（见 `scan_queue` 模块说明）。
    async fn search_chunks_queued(
        &self,
        qs: Vec<Vec<f32>>,
        scope: Option<Vec<u32>>,
        top_k: usize,
        vector_threshold: f64,
    ) -> OceResult<Vec<Vec<SearchHit>>> {
        let (state, reader) = (self.state.clone(), self.content_reader());
        let (dim, resident) = (self.dim, self.is_resident());
        let key = ScanKey::new(scope, top_k, vector_threshold);
        self.scan_queue
            .submit(key, qs, move |key, qs| {
                scan_with_content(
                    &state,
                    &reader,
                    resident,
                    key.scope.as_deref(),
                    qs,
                    dim,
                    key.top_k,
                    key.threshold(),
                    &mut |_| {},
                )
            })
            .await
    }

    /// 按嵌入输入指纹从向量库取原始向量（阻塞线程里走只读连接池与 `embed_key` 部分索引，不占写连接）。
    /// 同一指纹有多行时取先读到的一行（同一配置下逐字相同的输入，哪一行都是同一个模型输出）；
    /// 维度与当前配置不符的行跳过（换了模型维度的旧行不会被复用）。
    async fn lookup_embed_keys(
        &self,
        query: &'static LazyLock<InQuery>,
        keys: &[EmbedKey],
    ) -> OceResult<std::collections::HashMap<EmbedKey, Vec<f32>>> {
        if keys.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let (reader, dim) = (self.reader.clone(), self.dim);
        let mut keys = keys.to_vec();
        tokio::task::spawn_blocking(move || {
            keys.sort_unstable();
            keys.dedup();
            let params: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
            let mut out = std::collections::HashMap::with_capacity(keys.len());
            reader.query_in(query, &params, |r| {
                let key = r.get_ref(0)?.as_blob()?;
                let bytes = r.get_ref(1)?.as_blob()?;
                if let Ok(key) = EmbedKey::try_from(key)
                    && bytes.len() == dim * 4
                {
                    out.entry(key).or_insert_with(|| decode_vector(bytes));
                }
                Ok(())
            })?;
            Ok(out)
        })
        .await
        .map_err(|e| infra("按嵌入指纹查向量任务失败", e))?
    }

    /// 仅测试 / 基准用：绕过 SQLite 直接填充内存（性能冒烟需要 10 万条大向量）。
    #[doc(hidden)]
    pub fn insert_memory_only(&self, items: Vec<VectorItem>) {
        // 这些行不在 SQLite 里，无法回读正文：此后这个实例按常驻模式工作（只用于全新的测试/基准实例）。
        self.resident.store(true, Ordering::Relaxed);
        let rows: Vec<_> = items
            .iter()
            .map(|i| chunk_row(i, self.quant.chunks, true))
            .collect();
        if let Ok(mut st) = self.state.write() {
            for r in rows {
                st.chunks.upsert(r);
            }
        }
    }
}

/// 单个事务里分批多行 INSERT；`binds` 把一行的各列依次绑定到查询上。
macro_rules! insert_rows {
    ($self:expr, $table:expr, $cols:expr, $items:expr, $what:expr, |$q:ident, $it:pat_param| $bind:expr) => {{
        let mut tx = $self
            .pool
            .begin()
            .await
            .map_err(|e| infra("开启事务失败", e))?;
        for batch in $items.chunks(INSERT_ROWS_PER_STMT) {
            let sql = insert_sql($table, $cols, batch.len());
            let mut query = sqlx::query(&sql);
            for $it in batch {
                let $q = query;
                query = $bind;
            }
            query.execute(&mut *tx).await.map_err(|e| infra($what, e))?;
        }
        tx.commit().await.map_err(|e| infra("提交写入失败", e))?;
    }};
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
        let mut out = self
            .search_chunks(
                vec![query_vector.to_vec()],
                allowed_blob_names,
                top_k,
                vector_threshold,
            )
            .await?;
        Ok(out.pop().unwrap_or_default())
    }

    async fn search_batch(
        &self,
        queries: &[(String, Vec<f32>)],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
        vector_threshold: f64,
    ) -> OceResult<Vec<Vec<SearchHit>>> {
        self.search_chunks(
            queries.iter().map(|(_, v)| v.clone()).collect(),
            allowed_blob_names,
            top_k,
            vector_threshold,
        )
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
        // 归一化、编码、字符串转 Arc 都在锁外完成，持锁区间只剩落盘与 memcpy。
        let resident = self.is_resident();
        let prepared: Vec<_> = items
            .iter()
            .map(|i| chunk_row(i, self.quant.chunks, resident))
            .collect();
        let encoded: Vec<Vec<u8>> = items
            .iter()
            .map(|i| encode_vector(&i.dense_vector))
            .collect();
        let pairs: Vec<(&VectorItem, &Vec<u8>)> = items.iter().zip(&encoded).collect();
        let _gate = self.write_gate.lock().await;
        // 正文去重后新行不带正文（检索时从元数据库回读）；状态只在打开时切换，持闸期间不会变。
        let with_content = self.content.writes_content();
        insert_rows!(
            self,
            CHUNKS_TABLE,
            &[
                "chunk_id",
                "content_hash",
                "content",
                "blob_name",
                "path",
                "start_line",
                "end_line",
                "vector",
                "embed_key",
            ],
            pairs,
            "写入 chunk 向量失败",
            |q, (it, bytes)| q
                .bind(&it.chunk_id)
                .bind(&it.content_hash)
                .bind(if with_content {
                    it.content.as_str()
                } else {
                    ""
                })
                .bind(&it.blob_name)
                .bind(&it.path)
                .bind(i64::from(it.start_line))
                .bind(i64::from(it.end_line))
                .bind(bytes.as_slice())
                .bind(it.embed_key.as_ref().map(|k| k.as_slice()))
        );
        let mut st = self
            .state
            .write()
            .map_err(|_| infra("向量库状态", "锁已中毒"))?;
        for row in prepared {
            st.chunks.upsert(row);
        }
        drop(st);
        self.note_write();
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
        self.note_write();
        Ok(())
    }

    async fn stats(&self) -> OceResult<VectorStoreStat> {
        let (chunks, paths) = {
            let st = self
                .state
                .read()
                .map_err(|_| infra("向量库状态", "锁已中毒"))?;
            (
                table_stat(CHUNKS_TABLE, &st.chunks, self.dim),
                table_stat(PATHS_TABLE, &st.paths, self.dim),
            )
        };
        // WAL 模式下未 checkpoint 的数据在 `-wal` 文件里，一并计入占用。
        let file_bytes = db_file_bytes(&self.path);
        let embed_reuse = self.reuse.lock().unwrap_or_else(|p| p.into_inner()).clone();
        Ok(VectorStoreStat {
            mode: "embedded".to_owned(),
            collections: vec![chunks, paths],
            file_bytes,
            error: None,
            embed_reuse: Some(embed_reuse),
            content: Some(self.content.stat()),
        })
    }

    async fn vectors_by_embed_keys(
        &self,
        keys: &[EmbedKey],
    ) -> OceResult<std::collections::HashMap<EmbedKey, Vec<f32>>> {
        self.lookup_embed_keys(&CHUNK_KEYS, keys).await
    }

    fn record_embed_reuse(&self, delta: &EmbedReuseStat) {
        self.reuse
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .add(delta);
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
        if top_k == 0 || matches!(allowed_blob_names, Some([])) {
            return Ok(Vec::new());
        }
        self.check_dim(query_vector)?;
        let qs = vec![normalized(query_vector)];
        let dim = self.dim;
        let scope;
        {
            let st = self
                .state
                .read()
                .map_err(|_| infra("向量库状态", "锁已中毒"))?;
            scope = allowed_blob_names.map(|names| st.paths.resolve_blobs(names));
            if st.paths.scope_rows(scope.as_deref()).saturating_mul(dim)
                <= INLINE_MAX_WORK.load(Ordering::Relaxed)
            {
                return Ok(scan_paths(&st, scope.as_deref(), &qs, dim, top_k));
            }
        }
        self.blocking(move |st| scan_paths(st, scope.as_deref(), &qs, dim, top_k))
            .await
    }

    async fn insert(&self, path_docs: &[PathDoc]) -> OceResult<usize> {
        if path_docs.is_empty() {
            return Ok(0);
        }
        for d in path_docs {
            self.check_dim(&d.path_vector)?;
        }
        let prepared: Vec<_> = path_docs
            .iter()
            .map(|d| path_row(d, self.quant.paths))
            .collect();
        let encoded: Vec<Vec<u8>> = path_docs
            .iter()
            .map(|d| encode_vector(&d.path_vector))
            .collect();
        let pairs: Vec<(&PathDoc, &Vec<u8>)> = path_docs.iter().zip(&encoded).collect();
        let _gate = self.write_gate.lock().await;
        insert_rows!(
            self,
            PATHS_TABLE,
            &[
                "path_id",
                "blob_name",
                "path",
                "path_document",
                "vector",
                "embed_key"
            ],
            pairs,
            "写入路径向量失败",
            |q, (d, bytes)| q
                .bind(&d.path_id)
                .bind(&d.blob_name)
                .bind(&d.path)
                .bind(&d.path_document)
                .bind(bytes.as_slice())
                .bind(d.embed_key.as_ref().map(|k| k.as_slice()))
        );
        let mut st = self
            .state
            .write()
            .map_err(|_| infra("向量库状态", "锁已中毒"))?;
        for row in prepared {
            st.paths.upsert(row);
        }
        drop(st);
        self.note_write();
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
        self.note_write();
        Ok(())
    }

    async fn path_vectors_by_embed_keys(
        &self,
        keys: &[EmbedKey],
    ) -> OceResult<std::collections::HashMap<EmbedKey, Vec<f32>>> {
        self.lookup_embed_keys(&PATH_KEYS, keys).await
    }
}

#[cfg(test)]
#[path = "embedded_content_tests.rs"]
mod content_tests;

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
            embed_key: None,
        }
    }

    /// 测试默认走精确扫描（朴素对照要求分数与顺序严格一致）；量化路径在专门的用例里显式开启。
    async fn open(dir: &tempfile::TempDir, dim: usize) -> EmbeddedVectorStore {
        EmbeddedVectorStore::open_with_f16(dir.path().join("v.db"), dim, false, false)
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
                    embed_key: None,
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

    /// 存储报表：`est_bytes` 保持历史口径（精排副本 + 字符串长度，blob 名按行计），新增的 `memory` 分项
    /// 与行数、量化开关对得上。
    #[tokio::test]
    async fn stats_keep_est_bytes_formula_and_add_memory() {
        let dir = tempfile::tempdir().unwrap();
        let dim = 8;
        let s =
            EmbeddedVectorStore::open_with_opts(dir.path().join("v.db"), dim, true, true, false)
                .await
                .unwrap();
        let mut rng = Rng(5);
        let items: Vec<VectorItem> = (0..50)
            .map(|i| item(&format!("c{i:03}"), &blob(i % 4), rng.vec(dim)))
            .collect();
        s.upsert(&items).await.unwrap();
        let docs: Vec<PathDoc> = (0..10)
            .map(|i| PathDoc {
                path_id: format!("path_{i}"),
                blob_name: blob(i),
                path: format!("src/m{i}.rs"),
                path_document: format!("src m{i} rs"),
                path_vector: rng.vec(dim),
                embed_key: None,
            })
            .collect();
        s.insert(&docs).await.unwrap();
        let st = s.stats().await.unwrap();
        // 正文不常驻：内存里正文为空，不计入。
        let want_chunks: usize = items
            .iter()
            .map(|it| {
                dim * 2
                    + it.chunk_id.len()
                    + it.blob_name.len()
                    + it.content_hash.len()
                    + it.path.len()
            })
            .sum();
        assert_eq!(st.collections[0].est_bytes, want_chunks as i64);
        // path_document 不常驻内存，不计入（口径仍是「精排副本 + 常驻字符串长度」）。
        let want_paths: usize = docs
            .iter()
            .map(|d| dim * 2 + d.path_id.len() + d.blob_name.len() + d.path.len())
            .sum();
        assert_eq!(st.collections[1].est_bytes, want_paths as i64);
        for (c, rows) in st.collections.iter().zip([50usize, 10]) {
            let m = c.memory.as_ref().expect("嵌入式后端给出内存分项");
            assert!(m.quant);
            assert_eq!(m.vector_bytes, (rows * dim * 2) as i64);
            assert_eq!(m.quant_bytes, (rows * dim + rows * 4) as i64);
            assert_eq!(m.segments, 1);
            assert!(m.total_bytes > m.vector_alloc_bytes + m.quant_alloc_bytes);
        }
        assert_eq!(st.collections[0].memory.as_ref().unwrap().live_blobs, 4);
    }

    /// path_document 照常写进 SQLite（磁盘列与 Milvus 语义不变），但内存只留 path；路径检索的结果
    /// （顺序、path、blob、分数位模式）与独立参照实现逐位相同，重启加载后也一样。
    #[tokio::test]
    async fn path_document_on_disk_only_and_path_search_bitwise() {
        assert_eq!(size_of::<PathMeta>(), size_of::<Box<str>>());
        assert_eq!(size_of::<ChunkMeta>(), 3 * size_of::<Box<str>>() + 8);
        let dim = 24;
        let mut rng = Rng(31337);
        let docs: Vec<PathDoc> = (0..60)
            .map(|i| PathDoc {
                path_id: format!("path_{i:03}"),
                blob_name: blob(i % 17),
                path: format!("src/mod{i}/file{i}.rs"),
                path_document: format!("src mod{i} file{i} rs 路径文档 {i}"),
                path_vector: rng.vec(dim),
                embed_key: None,
            })
            .collect();
        let queries: Vec<Vec<f32>> = (0..6).map(|_| rng.vec(dim)).collect();
        let scope: Vec<String> = (0..9).map(blob).collect();
        // 参照：f16 往返的归一化文档向量与归一化查询点积；分数降序、同分按 path_id 升序。
        let reference = |q: &[f32], allowed: Option<&[String]>, k: usize| {
            let qn = normalized(q);
            let mut all: Vec<(f32, &PathDoc)> = docs
                .iter()
                .filter(|d| allowed.is_none_or(|a| a.contains(&d.blob_name)))
                .map(|d| {
                    let v = roundtrip_f16(&normalized(&d.path_vector));
                    (crate::kernel::dot(&v, &qn), d)
                })
                .collect();
            all.sort_by(|a, b| {
                b.0.total_cmp(&a.0)
                    .then_with(|| a.1.path_id.cmp(&b.1.path_id))
            });
            all.truncate(k);
            all.into_iter()
                .map(|(score, d)| {
                    (
                        d.path.clone(),
                        d.blob_name.clone(),
                        f64::from(score).to_bits(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("v.db");
        for reopen in [false, true] {
            let s = EmbeddedVectorStore::open_with_opts(&db, dim, true, true, false)
                .await
                .unwrap();
            if !reopen {
                s.insert(&docs).await.unwrap();
            }
            {
                let st = s.state.read().unwrap();
                assert_eq!(st.paths.len(), docs.len());
                for r in 0..st.paths.len() as u32 {
                    let d = docs.iter().find(|d| d.path_id == st.paths.id(r)).unwrap();
                    assert_eq!(&*st.paths.meta(r).path, d.path.as_str());
                }
            }
            let on_disk: Vec<(String, String)> =
                sqlx::query_as("SELECT path_id, path_document FROM paths ORDER BY path_id")
                    .fetch_all(&s.pool)
                    .await
                    .unwrap();
            let want: Vec<(String, String)> = docs
                .iter()
                .map(|d| (d.path_id.clone(), d.path_document.clone()))
                .collect();
            assert_eq!(on_disk, want, "磁盘上的 path_document 保持不变");
            for q in &queries {
                for (allowed, k) in [(None, 20), (Some(scope.as_slice()), 7), (None, 100)] {
                    let got: Vec<_> = s
                        .search_paths(q, allowed, k)
                        .await
                        .unwrap()
                        .into_iter()
                        .map(|h| (h.path, h.blob_name, h.score.to_bits()))
                        .collect();
                    assert_eq!(got, reference(q, allowed, k), "reopen={reopen} k={k}");
                }
            }
        }
    }

    /// 只关路径表 int8（`OCE_VECTOR_QUANT_PATHS=off` 对应的布局）：路径检索变成精排全扫描，结果与独立的精确参照
    /// 逐位相同；与「int8 粗排 + f16 精排」相比，同一路径的分数位模式相同、top-k 一致或更精确；
    /// chunk 表不受影响，路径表不再有 int8 副本。
    #[tokio::test]
    async fn path_table_without_quant_is_exact_and_agrees_with_quant() {
        crate::kernel::set_quant_min_rows(1);
        crate::kernel::set_min_shard_work(1 << 12);
        let dim = 64;
        let mut rng = Rng(8086);
        let docs: Vec<PathDoc> = (0..3000)
            .map(|i| PathDoc {
                path_id: format!("path_{i:05}"),
                blob_name: blob(i % 97),
                path: format!("p/{i}.rs"),
                path_document: String::new(),
                path_vector: rng.vec(dim),
                embed_key: None,
            })
            .collect();
        let chunks: Vec<VectorItem> = (0..50)
            .map(|i| item(&format!("c{i:03}"), &blob(i), rng.vec(dim)))
            .collect();
        let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let both = EmbeddedVectorStore::open_with_table_quant(
            d1.path().join("v.db"),
            dim,
            true,
            true,
            true,
            false,
        )
        .await
        .unwrap();
        let exact = EmbeddedVectorStore::open_with_table_quant(
            d2.path().join("v.db"),
            dim,
            true,
            false,
            true,
            false,
        )
        .await
        .unwrap();
        for s in [&both, &exact] {
            s.insert(&docs).await.unwrap();
            s.upsert(&chunks).await.unwrap();
        }
        let score_of: std::collections::HashMap<&str, Vec<f32>> = docs
            .iter()
            .map(|d| (d.path.as_str(), roundtrip_f16(&normalized(&d.path_vector))))
            .collect();
        let scope: Vec<String> = (0..60).map(blob).collect();
        let (mut agree, mut total, mut same_lists) = (0usize, 0usize, 0usize);
        let queries = 40;
        for qi in 0..queries {
            let q = rng.vec(dim);
            let qn = normalized(&q);
            let allowed = (qi % 2 == 1).then_some(scope.as_slice());
            let k = 20;
            // 精确参照：scope 内全部路径的精确分，降序、同分按 path_id。
            let mut want: Vec<(f32, &PathDoc)> = docs
                .iter()
                .filter(|d| allowed.is_none_or(|a| a.contains(&d.blob_name)))
                .map(|d| (crate::kernel::dot(&score_of[d.path.as_str()], &qn), d))
                .collect();
            want.sort_by(|a, b| {
                b.0.total_cmp(&a.0)
                    .then_with(|| a.1.path_id.cmp(&b.1.path_id))
            });
            want.truncate(k);
            let want: Vec<(String, u64)> = want
                .into_iter()
                .map(|(s, d)| (d.path.clone(), f64::from(s).to_bits()))
                .collect();
            let got_exact: Vec<(String, u64)> = exact
                .search_paths(&q, allowed, k)
                .await
                .unwrap()
                .into_iter()
                .map(|h| (h.path, h.score.to_bits()))
                .collect();
            assert_eq!(
                got_exact, want,
                "关闭路径 int8 后应是精确 top-k（第 {qi} 个查询）"
            );
            let got_quant = both.search_paths(&q, allowed, k).await.unwrap();
            for h in &got_quant {
                let s = crate::kernel::dot(&score_of[h.path.as_str()], &qn);
                assert_eq!(
                    h.score.to_bits(),
                    f64::from(s).to_bits(),
                    "同一路径两种模式分数位模式相同"
                );
            }
            let quant_list: Vec<(String, u64)> = got_quant
                .iter()
                .map(|h| (h.path.clone(), h.score.to_bits()))
                .collect();
            same_lists += usize::from(quant_list == got_exact);
            agree += quant_list.iter().filter(|x| got_exact.contains(x)).count();
            total += got_exact.len();
        }
        let recall = agree as f64 / total as f64;
        assert!(recall >= 0.98, "int8 粗排相对精确 top-k 的召回 {recall}");
        assert!(
            same_lists * 10 >= queries * 9,
            "绝大多数查询两种模式 top-k 完全一致：{same_lists}/{queries}"
        );
        // 布局：路径表没有 int8 副本，chunk 表照旧。
        let (sb, se) = (both.stats().await.unwrap(), exact.stats().await.unwrap());
        let (pb, pe) = (
            sb.collections[1].memory.clone().unwrap(),
            se.collections[1].memory.clone().unwrap(),
        );
        assert!(pb.quant && !pe.quant);
        assert_eq!(pe.quant_bytes, 0);
        assert_eq!(pb.quant_bytes, (3000 * dim + 3000 * 4) as i64);
        assert!(se.collections[0].memory.as_ref().unwrap().quant);
        // chunk 检索两种布局逐位相同。
        let q = rng.vec(dim);
        let (a, b) = (
            both.search("", &q, None, 10, -2.0).await.unwrap(),
            exact.search("", &q, None, 10, -2.0).await.unwrap(),
        );
        assert_eq!(
            a.iter().map(hit_key).collect::<Vec<_>>(),
            b.iter().map(hit_key).collect::<Vec<_>>()
        );
        // 重启加载后路径表仍按配置不建 int8 副本，结果不变。
        drop(exact);
        let reopened = EmbeddedVectorStore::open_with_table_quant(
            d2.path().join("v.db"),
            dim,
            true,
            false,
            true,
            false,
        )
        .await
        .unwrap();
        assert!(!reopened.state.read().unwrap().paths.has_quant());
        assert!(reopened.state.read().unwrap().chunks.has_quant());
    }

    #[test]
    fn idle_tracker_releases_once_after_a_quiet_period() {
        let mut t = IdleTracker::new(5);
        assert!(!t.tick(5), "启动后没有活动，不释放");
        assert!(!t.tick(6), "有活动的周期不释放");
        assert!(!t.tick(9), "仍有活动");
        assert!(t.tick(9), "静默满一个周期后释放");
        assert!(!t.tick(9), "释放过就不再重复");
        assert!(!t.tick(10));
        assert!(t.tick(10));
        // 没释放成：下个周期再试，直到成功。
        t.retry();
        assert!(t.tick(10));
        assert!(!t.tick(10));
    }

    /// 只读连接池收缩：关掉多余的空闲连接、留下最近用过的一条，回读结果不变。
    #[tokio::test]
    async fn reader_pool_release_keeps_one_connection_and_results() {
        let dir = tempfile::tempdir().unwrap();
        let dim = 4;
        let s =
            EmbeddedVectorStore::open_with_opts(dir.path().join("v.db"), dim, false, false, false)
                .await
                .unwrap();
        s.upsert(&[
            item("a", &blob(1), vec![1.0, 0.0, 0.0, 0.0]),
            item("b", &blob(2), vec![0.0, 1.0, 0.0, 0.0]),
        ])
        .await
        .unwrap();
        let q = [1.0, 0.2, 0.0, 0.0];
        let before: Vec<_> = s
            .search("", &q, None, 5, -1.0)
            .await
            .unwrap()
            .iter()
            .map(hit_key)
            .collect();
        // 嵌套借用三条连接，归还后空闲池里有三条。
        s.reader
            .with(|_| {
                let inner = s.reader.with(|_| {
                    let innermost = s.reader.with(|_| Ok(()));
                    assert!(innermost.is_ok());
                    Ok(())
                });
                assert!(inner.is_ok());
                Ok(())
            })
            .unwrap();
        assert_eq!(s.reader.idle.lock().unwrap().len(), 3);
        let uses = s.reader.uses();
        assert_eq!(s.reader.release_idle(READER_IDLE_KEEP), 3);
        assert_eq!(s.reader.idle.lock().unwrap().len(), READER_IDLE_KEEP);
        assert_eq!(s.reader.uses(), uses, "释放不算回读活动");
        assert!(s.release_idle_memory().await);
        let after: Vec<_> = s
            .search("", &q, None, 5, -1.0)
            .await
            .unwrap()
            .iter()
            .map(hit_key)
            .collect();
        assert_eq!(before, after);
    }

    /// 长回读跨过观察周期：期间有连接借出就不释放、保留待释放标记；连接全部归还（归还也算活动）后再静默一个
    /// 周期照常收缩到一条。原先只在借出时记活动：后台在连接全部借出时用掉了待释放标记却什么也没释放，
    /// 连接随后归还、之后没有新查询，空闲池就一直留着全部连接。
    ///
    /// 出错时不会卡死：回读线程用带超时的通道等待放行，放行端在主线程作用域里，主线程无论正常结束还是
    /// panic 都会丢掉它；借出期间只记录观察结果，全部线程放行、汇合之后再断言。
    #[test]
    fn reader_pool_retries_release_after_long_reads_return() {
        use std::sync::mpsc;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("r.db");
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE t (x INTEGER)")
            .unwrap();
        let reader = ReaderPool::new(path);
        let mut reads = IdleTracker::new(reader.uses());
        const READERS: usize = 4;
        let (ready, borrowed, ticks, results) = std::thread::scope(|scope| {
            let pool = &reader;
            let (ready_tx, ready_rx) = mpsc::channel::<()>();
            let mut release = Vec::new();
            let mut handles = Vec::new();
            for _ in 0..READERS {
                let ready_tx = ready_tx.clone();
                let (release_tx, release_rx) = mpsc::channel::<()>();
                release.push(release_tx);
                handles.push(scope.spawn(move || {
                    pool.with(|_| {
                        let _ = ready_tx.send(());
                        // 主线程放行或丢掉放行端（含 panic）时立即返回；最坏等到超时。
                        let _ = release_rx.recv_timeout(Duration::from_secs(30));
                        Ok(())
                    })
                    .is_ok()
                }));
            }
            drop(ready_tx);
            let ready = (0..READERS)
                .take_while(|_| ready_rx.recv_timeout(Duration::from_secs(10)).is_ok())
                .count();
            let borrowed = pool.borrowed();
            // 第一个周期看到借出活动；之后的周期虽然计数不变，但连接都还借着：不应释放，标记留到下次。
            let ticks: Vec<bool> = (0..3).map(|_| reader_tick(pool, &mut reads)).collect();
            drop(release);
            let results: Vec<bool> = handles
                .into_iter()
                .map(|h| h.join().unwrap_or(false))
                .collect();
            (ready, borrowed, ticks, results)
        });
        assert_eq!(ready, READERS, "回读线程都应借到连接");
        assert_eq!(borrowed, READERS);
        assert_eq!(ticks, [false; 3], "有借出的连接时不释放");
        assert_eq!(results, [true; READERS]);
        assert_eq!(reader.borrowed(), 0);
        assert_eq!(reader.idle.lock().unwrap().len(), READERS);
        // 归还算活动：先看到变化，再静默一个周期后收缩。
        assert!(!reader_tick(&reader, &mut reads));
        assert!(reader_tick(&reader, &mut reads));
        assert_eq!(reader.idle.lock().unwrap().len(), READER_IDLE_KEEP);
        // 释放过一次后没有新活动就不再重复。
        assert!(!reader_tick(&reader, &mut reads));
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
            embed_key: None,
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

    /// f16 开启时：分数与「先把文档向量转 f16 再读回 f32 做点积」的参照实现逐位相同；
    /// 与 f32 副本的分数误差在 2e-4 内（含 int8 粗排 + f16 精排路径）。
    #[tokio::test]
    async fn f16_scores_match_roundtrip_reference_and_f32_within_tolerance() {
        crate::kernel::set_quant_min_rows(1);
        crate::kernel::set_min_shard_work(64);
        let dim = 64;
        let mut rng = Rng(777);
        let data: Vec<Vec<f32>> = (0..500).map(|_| rng.vec(dim)).collect();
        let items: Vec<VectorItem> = data
            .iter()
            .enumerate()
            .map(|(i, v)| item(&format!("c{i:04}"), &blob(i % 5), v.clone()))
            .collect();
        for quant in [false, true] {
            let d16 = tempfile::tempdir().unwrap();
            let d32 = tempfile::tempdir().unwrap();
            let p16 = d16.path().join("v.db");
            let s16 = EmbeddedVectorStore::open_with_f16(&p16, dim, quant, true)
                .await
                .unwrap();
            let s32 =
                EmbeddedVectorStore::open_with_f16(d32.path().join("v.db"), dim, quant, false)
                    .await
                    .unwrap();
            s16.upsert(&items).await.unwrap();
            s32.upsert(&items).await.unwrap();
            // 重启后（从 SQLite 的 f32 加载）结果不变。
            drop(s16);
            let s16 = EmbeddedVectorStore::open_with_f16(&p16, dim, quant, true)
                .await
                .unwrap();
            for _ in 0..5 {
                let q = rng.vec(dim);
                let qn = normalized(&q);
                let got = s16.search("", &q, None, 20, -2.0).await.unwrap();
                let f32hits = s32.search("", &q, None, 20, -2.0).await.unwrap();
                assert_eq!(got.len(), 20);
                for h in &got {
                    let i: usize = h.content["content c".len()..].parse().unwrap();
                    let doc = roundtrip_f16(&normalized(&data[i]));
                    let want = f64::from(crate::kernel::dot(&doc, &qn));
                    assert_eq!(h.score.to_bits(), want.to_bits(), "quant={quant} c{i}");
                }
                for (a, b) in got.iter().zip(&f32hits) {
                    assert!((a.score - b.score).abs() < 2e-4, "quant={quant}");
                }
            }
        }
    }

    /// 同步只读加载与旧的「解码 → PreparedRow → upsert」路径逐位相同（向量、int8 副本、缩放、元数据），
    /// 且维度不符的行被跳过；覆盖 f16/f32 与量化开关的组合，以及 paths 表。
    #[tokio::test]
    async fn sync_load_matches_prepared_row_path_bitwise() {
        use crate::kernel::RowStore as _;
        let dim = 24;
        let mut rng = Rng(4242);
        let items: Vec<VectorItem> = (0..300)
            .map(|i| item(&format!("c{i:04}"), &blob(i % 7), rng.vec(dim)))
            .collect();
        let docs: Vec<PathDoc> = (0..40)
            .map(|i| PathDoc {
                path_id: format!("p{i:03}"),
                blob_name: blob(i % 5),
                path: format!("src/p{i}.rs"),
                path_document: format!("doc {i}"),
                path_vector: rng.vec(dim),
                embed_key: None,
            })
            .collect();
        for (quant, f16) in [(false, false), (true, false), (false, true), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("v.db");
            let s = EmbeddedVectorStore::open_with_opts(&db, dim, quant, f16, true)
                .await
                .unwrap();
            s.upsert(&items).await.unwrap();
            s.insert(&docs).await.unwrap();
            // 直接塞一行维度不符的脏数据，加载应跳过它。
            sqlx::query(
                "INSERT INTO chunks (chunk_id, content_hash, content, blob_name, path, start_line, end_line, vector) \
                 VALUES ('bad', 'h', 'x', 'b', 'p', 1, 2, x'00000000')",
            )
            .execute(&s.pool)
            .await
            .unwrap();
            drop(s);
            let s = EmbeddedVectorStore::open_with_opts(&db, dim, quant, f16, true)
                .await
                .unwrap();
            let st = s.state.read().unwrap();
            assert_eq!(st.chunks.len(), items.len());
            assert_eq!(st.paths.len(), docs.len());
            // 参照：旧路径对同一批 f32 字节的处理。
            let mut want: Table<ChunkMeta> = Table::new(dim, quant, f16);
            for it in &items {
                let bytes = encode_vector(&it.dense_vector);
                want.upsert(PreparedRow::new(
                    Arc::from(it.chunk_id.as_str()),
                    Arc::from(it.blob_name.as_str()),
                    decode_normalized(&bytes, dim).unwrap(),
                    ChunkMeta {
                        content_hash: it.content_hash.as_str().into(),
                        content: it.content.as_str().into(),
                        path: it.path.as_str().into(),
                        start_line: it.start_line,
                        end_line: it.end_line,
                    },
                    quant,
                ));
            }
            let (mut a, mut b) = (Vec::new(), Vec::new());
            for r in 0..want.len() as u32 {
                assert_eq!(st.chunks.id(r), want.id(r));
                assert_eq!(st.chunks.blob_name(r), want.blob_name(r));
                let (x, y) = (st.chunks.meta(r), want.meta(r));
                assert_eq!(
                    (
                        &x.content_hash,
                        &x.content,
                        &x.path,
                        x.start_line,
                        x.end_line
                    ),
                    (
                        &y.content_hash,
                        &y.content,
                        &y.path,
                        y.start_line,
                        y.end_line
                    )
                );
                let va: Vec<u32> = st
                    .chunks
                    .row_into(r, &mut a)
                    .iter()
                    .map(|f| f.to_bits())
                    .collect();
                let vb: Vec<u32> = want
                    .row_into(r, &mut b)
                    .iter()
                    .map(|f| f.to_bits())
                    .collect();
                assert_eq!(va, vb, "quant={quant} f16={f16} 行 {r}");
                let (qa, qb) = (st.chunks.q8_row(r), want.q8_row(r));
                assert_eq!(
                    qa.map(|(q, s)| (q.to_vec(), s.to_bits())),
                    qb.map(|(q, s)| (q.to_vec(), s.to_bits()))
                );
            }
        }
    }

    fn hit_key(h: &SearchHit) -> (String, String, String, u64, String, u32, u32) {
        (
            h.blob_name.clone(),
            h.path.clone(),
            h.content.clone(),
            h.score.to_bits(),
            h.content_hash.clone(),
            h.start_line,
            h.end_line,
        )
    }

    /// 正文不常驻与常驻两种模式返回的 hits（顺序、分数、正文、行号）逐位相同：
    /// 覆盖覆盖写/删除后的状态、scope、单查询与批量、重启重载，以及走合并队列的大表。
    #[tokio::test]
    async fn non_resident_content_matches_resident_bitwise() {
        crate::kernel::set_quant_min_rows(1);
        crate::kernel::set_min_shard_work(64);
        let cases: Vec<(usize, usize, bool, bool)> = vec![
            (300, 16, false, false),
            (300, 16, true, false),
            (300, 16, false, true),
            (300, 16, true, true),
            // work = 2200 * 1024 > 内联阈值：走扫描合并队列。
            (2200, 1024, true, true),
        ];
        for (rows, dim, quant, f16) in cases {
            let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let (p1, p2) = (d1.path().join("v.db"), d2.path().join("v.db"));
            let res = EmbeddedVectorStore::open_with_opts(&p1, dim, quant, f16, true)
                .await
                .unwrap();
            let non = EmbeddedVectorStore::open_with_opts(&p2, dim, quant, f16, false)
                .await
                .unwrap();
            let mut rng = Rng(rows as u64 * 31 + dim as u64);
            let items: Vec<VectorItem> = (0..rows)
                .map(|i| item(&format!("c{i:05}"), &blob(i % 9), rng.vec(dim)))
                .collect();
            for s in [&res, &non] {
                s.upsert(&items).await.unwrap();
                // 覆盖写若干行（换正文与 blob），再删一个 blob。
                let rewritten: Vec<VectorItem> = (0..20)
                    .map(|i| {
                        let mut it = item(
                            &format!("c{:05}", i * 3),
                            &blob(11),
                            items[i].dense_vector.clone(),
                        );
                        it.content = format!("rewritten {i}");
                        it.content_hash = format!("h2-{i}");
                        it
                    })
                    .collect();
                s.upsert(&rewritten).await.unwrap();
                s.delete(&[blob(4)]).await.unwrap();
            }
            let check = |tag: &'static str, res: EmbeddedVectorStore, non: EmbeddedVectorStore| async move {
                let queries: Vec<(String, Vec<f32>)> = {
                    let mut r = Rng(99);
                    (0..4).map(|i| (format!("q{i}"), r.vec(dim))).collect()
                };
                let scope = vec![blob(1), blob(11), blob(5)];
                for allowed in [None, Some(scope.as_slice())] {
                    for k in [1usize, 7, 40] {
                        let a = res.search_batch(&queries, allowed, k, -2.0).await.unwrap();
                        let b = non.search_batch(&queries, allowed, k, -2.0).await.unwrap();
                        assert_eq!(a.len(), b.len());
                        for (x, y) in a.iter().zip(&b) {
                            let (kx, ky): (Vec<_>, Vec<_>) = (
                                x.iter().map(hit_key).collect(),
                                y.iter().map(hit_key).collect(),
                            );
                            assert_eq!(kx, ky, "{tag} rows={rows} quant={quant} f16={f16} k={k}");
                            assert!(y.iter().all(|h| !h.content.is_empty()));
                        }
                        let single_a = res
                            .search("", &queries[0].1, allowed, k, 0.0)
                            .await
                            .unwrap();
                        let single_b = non
                            .search("", &queries[0].1, allowed, k, 0.0)
                            .await
                            .unwrap();
                        assert_eq!(
                            single_a.iter().map(hit_key).collect::<Vec<_>>(),
                            single_b.iter().map(hit_key).collect::<Vec<_>>()
                        );
                    }
                }
            };
            check("live", res.clone(), non.clone()).await;
            drop((res, non));
            // 重启重载后（非常驻不读 content 列）依然一致。
            let res = EmbeddedVectorStore::open_with_opts(&p1, dim, quant, f16, true)
                .await
                .unwrap();
            let non = EmbeddedVectorStore::open_with_opts(&p2, dim, quant, f16, false)
                .await
                .unwrap();
            check("reopen", res, non).await;
        }
    }

    /// 非常驻模式的内存元数据里确实没有正文。
    #[tokio::test]
    async fn non_resident_keeps_no_content_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("v.db");
        let s = EmbeddedVectorStore::open_with_opts(&db, 4, false, false, false)
            .await
            .unwrap();
        s.upsert(&[item("a", &blob(1), vec![1.0, 0.0, 0.0, 0.0])])
            .await
            .unwrap();
        let check = |s: &EmbeddedVectorStore| {
            let st = s.state.read().unwrap();
            assert!(st.chunks.iter_rows().all(|(_, _, m)| m.content.is_empty()));
            assert_eq!(st.chunks.len(), 1);
        };
        check(&s);
        drop(s);
        let s = EmbeddedVectorStore::open_with_opts(&db, 4, false, false, false)
            .await
            .unwrap();
        check(&s);
        let hits = s
            .search("", &[1.0, 0.0, 0.0, 0.0], None, 3, 0.0)
            .await
            .unwrap();
        assert_eq!(hits[0].content, "content a");
    }

    /// 同步扫描 + 回读，`hook` 在扫描之后、回读之前运行（模拟并发写入：先改 SQLite 再改内存）。
    fn scan_hook(
        s: &EmbeddedVectorStore,
        q: &[f32],
        k: usize,
        mut hook: impl FnMut(usize),
    ) -> Vec<Vec<SearchHit>> {
        scan_with_content(
            &s.state,
            &s.content_reader(),
            false,
            None,
            &[normalized(q)],
            s.dim,
            k,
            -2.0,
            &mut hook,
        )
        .unwrap()
    }

    /// 扫描之后、回读之前 chunk 被删除：不返回错误/空正文；重扫后仍凑满 top-k 且不含被删的命中。
    #[tokio::test]
    async fn delete_between_scan_and_readback_rescans() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("v.db");
        let dim = 8;
        let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
            .await
            .unwrap();
        let mut rng = Rng(5);
        let items: Vec<VectorItem> = (0..60)
            .map(|i| item(&format!("c{i:03}"), &blob(i % 3), rng.vec(dim)))
            .collect();
        s.upsert(&items).await.unwrap();
        let q = rng.vec(dim);
        let before = scan_hook(&s, &q, 10, |_| {});
        let victim = before[0][0].blob_name.clone();
        let mut calls = 0;
        let done = scan_hook(&s, &q, 10, |attempt| {
            calls += 1;
            if attempt == 0 {
                // 与 `delete` 相同的顺序：先 SQLite，后内存。
                let conn = rusqlite::Connection::open(&db).unwrap();
                conn.execute("DELETE FROM chunks WHERE blob_name = ?", [&victim])
                    .unwrap();
                s.state
                    .write()
                    .unwrap()
                    .chunks
                    .remove_blobs(std::slice::from_ref(&victim));
            }
        });
        assert_eq!(calls, 2, "删除后应重扫一次");
        assert_eq!(done[0].len(), 10, "重扫后仍凑满 top-k");
        for h in &done[0] {
            assert_ne!(h.blob_name, victim);
            assert!(h.content.starts_with("content c"));
        }
        let direct = s.search("", &q, None, 10, -2.0).await.unwrap();
        assert_eq!(
            done[0].iter().map(hit_key).collect::<Vec<_>>(),
            direct.iter().map(hit_key).collect::<Vec<_>>()
        );
    }

    /// `fill` 对已被删除的命中返回「需要重扫」，且不留下空正文。
    #[tokio::test]
    async fn fill_reports_stale_hits() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("v.db");
        let s = EmbeddedVectorStore::open_with_opts(&db, 4, false, false, false)
            .await
            .unwrap();
        s.upsert(&[
            item("a", &blob(1), vec![1.0, 0.0, 0.0, 0.0]),
            item("b", &blob(2), vec![0.0, 1.0, 0.0, 0.0]),
        ])
        .await
        .unwrap();
        let raw = {
            let st = s.state.read().unwrap();
            scan_chunks(
                &st,
                None,
                &[normalized(&[1.0, 0.1, 0.0, 0.0])],
                4,
                2,
                -2.0,
                false,
            )
        };
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute("DELETE FROM chunks WHERE chunk_id = 'a'", [])
            .unwrap();
        let mut probe = raw.clone();
        assert!(!s.reader.fill(&mut probe, false).unwrap());
        let mut probe = raw;
        assert!(s.reader.fill(&mut probe, true).unwrap());
        assert_eq!(probe[0].len(), 1);
        assert_eq!(probe[0][0].content, "content b");
    }

    /// 扫描之后 chunk 被改写（content_hash 变了）：绝不返回旧正文，重扫后返回新正文。
    #[tokio::test]
    async fn rewrite_between_scan_and_readback_never_returns_old_content() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("v.db");
        let s = EmbeddedVectorStore::open_with_opts(&db, 4, false, false, false)
            .await
            .unwrap();
        let v = vec![1.0, 0.0, 0.0, 0.0];
        s.upsert(&[
            item("a", &blob(1), v.clone()),
            item("b", &blob(1), vec![0.0, 1.0, 0.0, 0.0]),
        ])
        .await
        .unwrap();
        let done = scan_hook(&s, &v, 2, |attempt| {
            if attempt == 0 {
                let conn = rusqlite::Connection::open(&db).unwrap();
                conn.execute(
                    "UPDATE chunks SET content_hash = 'h-new', content = 'new text' WHERE chunk_id = 'a'",
                    [],
                )
                .unwrap();
                let mut changed = item("a", &blob(1), v.clone());
                changed.content_hash = "h-new".into();
                s.state
                    .write()
                    .unwrap()
                    .chunks
                    .upsert(chunk_row(&changed, false, false));
            }
        });
        let a = done[0].iter().find(|h| h.content_hash == "h-new").unwrap();
        assert_eq!(a.content, "new text");
        assert!(done[0].iter().all(|h| h.content != "content a"));
    }

    /// 回读语句按固定档位补齐：候选个数跨越各档位边界（含超过最大档要分批）时结果都正确。
    #[tokio::test]
    async fn readback_buckets_cover_all_sizes() {
        crate::kernel::set_min_shard_work(64);
        let dir = tempfile::tempdir().unwrap();
        let dim = 4;
        let s =
            EmbeddedVectorStore::open_with_opts(dir.path().join("v.db"), dim, false, false, false)
                .await
                .unwrap();
        let mut rng = Rng(8);
        let items: Vec<VectorItem> = (0..700)
            .map(|i| item(&format!("c{i:04}"), &blob(i % 5), rng.vec(dim)))
            .collect();
        s.upsert(&items).await.unwrap();
        let q = rng.vec(dim);
        for k in [
            1usize, 7, 8, 9, 31, 32, 33, 127, 128, 129, 511, 512, 513, 700,
        ] {
            let hits = s.search("", &q, None, k, -2.0).await.unwrap();
            assert_eq!(hits.len(), k);
            for h in &hits {
                assert!(h.content.starts_with("content c"), "k={k}");
            }
        }
    }

    /// 写入静默后 WAL 被检查点回收：主库收到数据、WAL 文件被截断。
    #[tokio::test]
    async fn quiet_writes_checkpoint_truncates_wal() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("v.db");
        let s = EmbeddedVectorStore::open_with_opts(&db, 64, false, false, false)
            .await
            .unwrap();
        let mut rng = Rng(3);
        let items: Vec<VectorItem> = (0..200)
            .map(|i| item(&format!("c{i:04}"), &blob(i % 5), rng.vec(64)))
            .collect();
        s.upsert(&items).await.unwrap();
        let wal = db.with_extension("db-wal");
        assert!(std::fs::metadata(&wal).unwrap().len() > 0);
        tokio::time::sleep(CHECKPOINT_QUIET + std::time::Duration::from_millis(1500)).await;
        assert_eq!(std::fs::metadata(&wal).unwrap().len(), 0, "WAL 应被截断");
        assert!(
            std::fs::metadata(&db).unwrap().len() > 100_000,
            "数据应落进主库"
        );
        // 检查点后检索与重载都正常。
        let hits = s.search("", &rng.vec(64), None, 5, -2.0).await.unwrap();
        assert_eq!(hits.len(), 5);
    }

    /// 磁盘已删/改写但内存迟迟没跟上（写入悬而未决）：重扫次数用尽后丢弃该命中，
    /// 其余命中正常返回，不出现空正文或旧正文。
    #[tokio::test]
    async fn persistent_divergence_drops_hit_instead_of_wrong_content() {
        let dir = tempfile::tempdir().unwrap();
        let s =
            EmbeddedVectorStore::open_with_opts(dir.path().join("v.db"), 4, false, false, false)
                .await
                .unwrap();
        s.upsert(&[
            item("a", &blob(1), vec![1.0, 0.0, 0.0, 0.0]),
            item("b", &blob(2), vec![0.9, 0.1, 0.0, 0.0]),
            item("c", &blob(3), vec![0.8, 0.2, 0.0, 0.0]),
        ])
        .await
        .unwrap();
        // 只动 SQLite，不动内存：a 被删除，b 被改写。
        sqlx::query("DELETE FROM chunks WHERE chunk_id = 'a'")
            .execute(&s.pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE chunks SET content_hash = 'other', content = 'changed' WHERE chunk_id = 'b'",
        )
        .execute(&s.pool)
        .await
        .unwrap();
        let hits = s
            .search("", &[1.0, 0.0, 0.0, 0.0], None, 3, -2.0)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].content, "content c");
    }

    /// 单 worker（current_thread）运行时：写入已提交到 SQLite、对应异步任务还没来得及更新内存时检索，
    /// 内联路径必须在重扫前让出执行权，让写入任务推进；最终拿到新数据，`top_k = 1` 也不丢命中、不返回空。
    #[tokio::test(flavor = "current_thread")]
    async fn inline_rescan_yields_so_pending_write_can_finish() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("v.db");
        let s = EmbeddedVectorStore::open_with_opts(&db, 4, false, false, false)
            .await
            .unwrap();
        let v = vec![1.0, 0.0, 0.0, 0.0];
        s.upsert(&[
            item("a", &blob(1), v.clone()),
            item("b", &blob(2), vec![0.0, 1.0, 0.0, 0.0]),
        ])
        .await
        .unwrap();
        let qs = [normalized(&v)];

        // 1) 改写：SQLite 已提交，内存更新留给一个尚未运行的任务。
        let mut changed = item("a", &blob(1), v.clone());
        changed.content_hash = "h-new".into();
        let state = s.state.clone();
        let mut hook = |attempt: usize| {
            if attempt == 0 {
                rusqlite::Connection::open(&db)
                    .unwrap()
                    .execute(
                        "UPDATE chunks SET content_hash = 'h-new', content = 'new text' WHERE chunk_id = 'a'",
                        [],
                    )
                    .unwrap();
                let (state, row) = (state.clone(), chunk_row(&changed, false, false));
                tokio::spawn(async move { state.write().unwrap().chunks.upsert(row) });
            }
        };
        let got = s
            .scan_inline(false, None, &qs, 1, -2.0, &mut hook)
            .await
            .unwrap();
        assert_eq!(got[0].len(), 1, "top_k=1 不能返回空");
        assert_eq!(got[0][0].content, "new text");
        assert_eq!(got[0][0].content_hash, "h-new");

        // 2) 删除：SQLite 已删，内存移除留给未运行的任务；重扫后应拿到次优的 b。
        let state = s.state.clone();
        let mut hook = |attempt: usize| {
            if attempt == 0 {
                rusqlite::Connection::open(&db)
                    .unwrap()
                    .execute("DELETE FROM chunks WHERE chunk_id = 'a'", [])
                    .unwrap();
                let state = state.clone();
                tokio::spawn(async move {
                    state.write().unwrap().chunks.remove_blobs(&[blob(1)]);
                });
            }
        };
        let got = s
            .scan_inline(false, None, &qs, 1, -2.0, &mut hook)
            .await
            .unwrap();
        assert_eq!(got[0].len(), 1);
        assert_eq!(got[0][0].content, "content b");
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

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.next_f32().to_bits() as usize % n.max(1)
        }
    }

    /// 模型里存的文档向量：f16 模式为 `f16(normalized(v))` 读回 f32，否则原向量。
    fn model_vec(v: &[f32], f16: bool) -> Vec<f32> {
        if f16 {
            roundtrip_f16(&normalized(v))
        } else {
            v.to_vec()
        }
    }

    fn roundtrip_f16(v: &[f32]) -> Vec<f32> {
        v.iter().map(|x| half::f16::from_f32(*x).to_f32()).collect()
    }

    type Model = std::collections::BTreeMap<String, (String, Vec<f32>)>;

    /// 朴素实现：全表 f64 cosine，分数降序、同分按主键升序。
    fn naive(
        model: &Model,
        q: &[f32],
        scope: Option<&[String]>,
        k: usize,
        threshold: f64,
        unit_docs: bool,
    ) -> Vec<(String, f64)> {
        let norm = |v: &[f32]| v.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>().sqrt();
        // f16 模式下文档向量是「归一化后再舍入」的副本，服务端按它直接点积，不再除以其范数。
        let doc_norm = |v: &[f32]| if unit_docs { 1.0 } else { norm(v) };
        let mut all: Vec<(String, f64)> = model
            .iter()
            .filter(|(_, (b, _))| scope.is_none_or(|s| s.contains(b)))
            .map(|(id, (_, v))| {
                let d: f64 = v
                    .iter()
                    .zip(q)
                    .map(|(x, y)| f64::from(*x) * f64::from(*y))
                    .sum();
                (id.clone(), d / (doc_norm(v) * norm(q)))
            })
            .filter(|(_, s)| *s >= threshold)
            .collect();
        all.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        all.truncate(k);
        all
    }

    fn assert_same(hits: &[SearchHit], want: &[(String, f64)], ctx: &str) {
        assert_eq!(hits.len(), want.len(), "{ctx}: 条数");
        for (h, (id, score)) in hits.iter().zip(want) {
            assert_eq!(h.content, format!("content {id}"), "{ctx}: 主键顺序");
            assert!(
                (h.score - score).abs() < 1e-5,
                "{ctx}: 分数 {} vs {score}",
                h.score
            );
        }
    }

    #[tokio::test]
    async fn random_ops_match_naive_model() {
        random_ops_match_naive(false, false).await;
    }

    /// f16 精排副本：模型向量先走与服务端相同的「归一化 → f16 往返」，朴素实现再对其做精确 cosine
    /// （文档向量按单位向量处理），结果须与服务端一致。
    #[tokio::test]
    async fn random_ops_match_naive_model_f16() {
        random_ops_match_naive(false, true).await;
    }

    #[tokio::test]
    async fn random_ops_match_naive_model_with_quant_f16() {
        crate::kernel::set_quant_min_rows(1);
        random_ops_match_naive(true, true).await;
    }

    /// 启用 int8 粗排：候选池（≥100）大于全库行数时精排覆盖全部行，结果必须与朴素实现完全一致，
    /// 同时覆盖 swap-remove 对 int8 副本与缩放系数的维护。
    #[tokio::test]
    async fn random_ops_match_naive_model_with_quant() {
        crate::kernel::set_quant_min_rows(1);
        random_ops_match_naive(true, false).await;
    }

    async fn random_ops_match_naive(quant: bool, f16: bool) {
        // 把分片阈值降到最低，让小数据也走多分片 + 线程池路径。
        crate::kernel::set_min_shard_work(64);
        let dir = tempfile::tempdir().unwrap();
        let dim = 8;
        let s = EmbeddedVectorStore::open_with_f16(dir.path().join("v.db"), dim, quant, f16)
            .await
            .unwrap();
        let mut rng = Rng(0xC0FFEE);
        let mut model = Model::new();
        for round in 0..40 {
            // 随机 upsert：含覆盖旧主键，且覆盖时可能换 blob。
            let items: Vec<VectorItem> = (0..1 + rng.below(40))
                .map(|_| {
                    let id = format!("c{:03}", rng.below(150));
                    let b = blob(rng.below(12));
                    let v = rng.vec(dim);
                    model.insert(id.clone(), (b.clone(), model_vec(&v, f16)));
                    item(&id, &b, v)
                })
                .collect();
            // 同一批里重复主键以最后一次为准，与模型的覆盖语义一致。
            s.upsert(&items).await.unwrap();
            if round % 4 == 3 {
                let gone: Vec<String> =
                    (0..1 + rng.below(3)).map(|_| blob(rng.below(12))).collect();
                s.delete(&gone).await.unwrap();
                model.retain(|_, (b, _)| !gone.contains(b));
            }
            for _ in 0..3 {
                let q = rng.vec(dim);
                let k = 1 + rng.below(20);
                let scope: Option<Vec<String>> = (rng.below(3) > 0).then(|| {
                    // 含重复名与库里不存在的名字。
                    (0..rng.below(8)).map(|_| blob(rng.below(16))).collect()
                });
                let thr = if rng.below(2) == 0 { -2.0 } else { 0.1 };
                let got = s.search("", &q, scope.as_deref(), k, thr).await.unwrap();
                assert_same(
                    &got,
                    &naive(&model, &q, scope.as_deref(), k, thr, f16),
                    &format!("round {round}"),
                );
            }
        }
        // 重启后内存状态与落盘一致。
        drop(s);
        let s = EmbeddedVectorStore::open_with_f16(dir.path().join("v.db"), dim, quant, f16)
            .await
            .unwrap();
        let q = rng.vec(dim);
        let got = s.search("", &q, None, 30, -2.0).await.unwrap();
        assert_same(&got, &naive(&model, &q, None, 30, -2.0, f16), "reopen");
    }

    /// 量化粗排的召回率：随机向量是区分度最差的情形（分数挤在一起），top-30 召回仍须 >= 0.99，
    /// 且返回的分数是 f32 精确分（精排后），不带量化误差。
    #[tokio::test]
    async fn quantized_recall_at_30_on_random_vectors() {
        crate::kernel::set_quant_min_rows(1);
        crate::kernel::set_min_shard_work(1 << 16);
        let dir = tempfile::tempdir().unwrap();
        let dim = 128;
        let exact = open(&dir, dim).await;
        let dir2 = tempfile::tempdir().unwrap();
        let quant = EmbeddedVectorStore::open_with_f16(dir2.path().join("v.db"), dim, true, false)
            .await
            .unwrap();
        let mut rng = Rng(2024);
        let items: Vec<VectorItem> = (0..6000)
            .map(|i| item(&format!("c{i:05}"), &blob(i % 50), rng.vec(dim)))
            .collect();
        exact.upsert(&items).await.unwrap();
        quant.upsert(&items).await.unwrap();
        let (mut hit, mut total) = (0usize, 0usize);
        for _ in 0..30 {
            let q = rng.vec(dim);
            let want = exact.search("", &q, None, 30, -2.0).await.unwrap();
            let got = quant.search("", &q, None, 30, -2.0).await.unwrap();
            let want_ids: std::collections::HashSet<_> = want.iter().map(|h| &h.content).collect();
            hit += got.iter().filter(|h| want_ids.contains(&h.content)).count();
            total += want.len();
            for g in &got {
                let w = want.iter().find(|w| w.content == g.content);
                if let Some(w) = w {
                    assert_eq!(w.score, g.score, "精排后的分数必须与精确扫描一致");
                }
            }
        }
        let recall = hit as f64 / total as f64;
        assert!(recall >= 0.99, "召回率 {recall}");
    }

    /// 小库内联路径与 spawn_blocking 路径结果必须完全一致。
    #[tokio::test]
    async fn inline_and_blocking_paths_agree() {
        let dir = tempfile::tempdir().unwrap();
        let dim = 10;
        let s = open(&dir, dim).await;
        let mut rng = Rng(31);
        let items: Vec<VectorItem> = (0..300)
            .map(|i| item(&format!("c{i:04}"), &blob(i % 6), rng.vec(dim)))
            .collect();
        s.upsert(&items).await.unwrap();
        let q = rng.vec(dim);
        let scope = vec![blob(2), blob(5)];
        INLINE_MAX_WORK.store(usize::MAX, Ordering::Relaxed);
        let inline = s.search("", &q, Some(&scope), 12, -2.0).await.unwrap();
        INLINE_MAX_WORK.store(0, Ordering::Relaxed);
        let blocking = s.search("", &q, Some(&scope), 12, -2.0).await.unwrap();
        INLINE_MAX_WORK.store(2 << 20, Ordering::Relaxed);
        assert_eq!(inline.len(), 12);
        for (a, b) in inline.iter().zip(&blocking) {
            assert_eq!((&a.content, a.score), (&b.content, b.score));
        }
    }

    #[tokio::test]
    async fn ties_are_broken_by_id() {
        crate::kernel::set_min_shard_work(8);
        let dir = tempfile::tempdir().unwrap();
        let s = open(&dir, 2).await;
        // 全部同一向量：分数完全相同，结果必须按主键升序，与插入顺序、分片无关。
        let items: Vec<VectorItem> = (0..200)
            .rev()
            .map(|i| item(&format!("t{i:03}"), &blob(i % 5), vec![1.0, 1.0]))
            .collect();
        s.upsert(&items).await.unwrap();
        let hits = s.search("", &[1.0, 1.0], None, 7, -2.0).await.unwrap();
        let ids: Vec<String> = hits.iter().map(|h| h.content.clone()).collect();
        let want: Vec<String> = (0..7).map(|i| format!("content t{i:03}")).collect();
        assert_eq!(ids, want);
    }

    #[tokio::test]
    async fn search_batch_equals_individual_searches() {
        crate::kernel::set_min_shard_work(64);
        let dir = tempfile::tempdir().unwrap();
        let dim = 12;
        let s = open(&dir, dim).await;
        let mut rng = Rng(7);
        let items: Vec<VectorItem> = (0..500)
            .map(|i| item(&format!("c{i:04}"), &blob(i % 9), rng.vec(dim)))
            .collect();
        s.upsert(&items).await.unwrap();
        let queries: Vec<(String, Vec<f32>)> =
            (0..5).map(|i| (format!("q{i}"), rng.vec(dim))).collect();
        let scope = vec![blob(1), blob(4), blob(8)];
        for allowed in [None, Some(scope.as_slice())] {
            let batch = s.search_batch(&queries, allowed, 15, 0.0).await.unwrap();
            assert_eq!(batch.len(), queries.len());
            for ((text, v), got) in queries.iter().zip(&batch) {
                let single = s.search(text, v, allowed, 15, 0.0).await.unwrap();
                assert_eq!(got.len(), single.len());
                for (a, b) in got.iter().zip(&single) {
                    assert_eq!(a.content, b.content);
                    assert_eq!(a.blob_name, b.blob_name);
                    assert_eq!(a.score, b.score);
                }
            }
        }
        assert!(s.search_batch(&[], None, 5, 0.0).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn swap_remove_across_segments_stays_consistent() {
        let dir = tempfile::tempdir().unwrap();
        let dim = 4;
        let s = open(&dir, dim).await;
        let mut rng = Rng(99);
        let mut model = Model::new();
        // 超过两个内存段（每段 8192 行）。
        let items: Vec<VectorItem> = (0..20_000)
            .map(|i| {
                let (id, b, v) = (format!("c{i:05}"), blob(i % 40), rng.vec(dim));
                model.insert(id.clone(), (b.clone(), v.clone()));
                item(&id, &b, v)
            })
            .collect();
        for chunk in items.chunks(2000) {
            s.upsert(chunk).await.unwrap();
        }
        let gone = vec![blob(0), blob(7), blob(39)];
        s.delete(&gone).await.unwrap();
        model.retain(|_, (b, _)| !gone.contains(b));
        for _ in 0..5 {
            let q = rng.vec(dim);
            let scope = vec![blob(1), blob(7), blob(20), blob(38)];
            for sc in [None, Some(scope.as_slice())] {
                let got = s.search("", &q, sc, 25, -2.0).await.unwrap();
                assert_same(&got, &naive(&model, &q, sc, 25, -2.0, false), "segments");
            }
        }
        assert_eq!(
            s.stats().await.unwrap().collections[0].rows as usize,
            model.len()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_searches_and_writes() {
        crate::kernel::set_min_shard_work(256);
        let dir = tempfile::tempdir().unwrap();
        let dim = 16;
        let s = open(&dir, dim).await;
        let mut rng = Rng(5);
        let items: Vec<VectorItem> = (0..1000)
            .map(|i| item(&format!("c{i:04}"), &blob(i % 10), rng.vec(dim)))
            .collect();
        s.upsert(&items).await.unwrap();
        let mut q = rng.vec(dim);
        q[0] = 0.0;
        let expected = s.search("", &q, None, 10, -2.0).await.unwrap();
        // 写入的是与查询几乎正交的新 blob，不会进入 top-10，检索结果必须恒定。
        let writer = {
            let s = s.clone();
            tokio::spawn(async move {
                for i in 0..20 {
                    let mut v = vec![0.0; 16];
                    v[0] = -1.0;
                    s.upsert(&[item(&format!("w{i}"), &blob(100 + i), v)])
                        .await
                        .unwrap();
                }
            })
        };
        let readers: Vec<_> = (0..16)
            .map(|_| {
                let (s, q) = (s.clone(), q.clone());
                tokio::spawn(async move {
                    let mut out = Vec::new();
                    for _ in 0..10 {
                        out.push(s.search("", &q, None, 10, -2.0).await.unwrap());
                    }
                    out
                })
            })
            .collect();
        writer.await.unwrap();
        for r in readers {
            for hits in r.await.unwrap() {
                // 写入向量为 (-1,0,...)，与随机查询的点积远低于前 10 名。
                assert_eq!(hits.len(), 10);
                assert_eq!(
                    hits.iter().map(|h| &h.content).collect::<Vec<_>>(),
                    expected.iter().map(|h| &h.content).collect::<Vec<_>>()
                );
            }
        }
    }

    // ---------------------------------------------------------- 扫描合并队列

    type Req = (Vec<f32>, Option<Vec<String>>, usize, f64);

    fn same_bits(a: &[Vec<SearchHit>], b: &[Vec<SearchHit>], ctx: &str) {
        assert_eq!(a.len(), b.len(), "{ctx}: 查询数");
        for (x, y) in a.iter().zip(b) {
            assert_eq!(x.len(), y.len(), "{ctx}: 条数");
            for (h, g) in x.iter().zip(y) {
                assert_eq!(h.score.to_bits(), g.score.to_bits(), "{ctx}: 分数位模式");
                assert_eq!(
                    (&h.blob_name, &h.content, &h.path, h.start_line, h.end_line),
                    (&g.blob_name, &g.content, &g.path, g.start_line, g.end_line),
                    "{ctx}: 行"
                );
            }
        }
    }

    /// 逐请求单独执行的参照结果（直接调内核入口，不经队列）。
    fn reference(s: &EmbeddedVectorStore, r: &Req) -> Vec<Vec<SearchHit>> {
        let st = s.state.read().unwrap();
        let scope = r.1.as_ref().map(|n| st.chunks.resolve_blobs(n));
        scan_chunks(
            &st,
            scope.as_deref(),
            &[normalized(&r.0)],
            s.dim,
            r.2,
            r.3,
            s.is_resident(),
        )
    }

    /// 让第一个请求成为 leader 并卡在读锁上（测试线程持有写锁），其余请求全部排进队列后再放行，
    /// 从而确定性地制造「合并批次」。`abort` 里的请求在排队后被取消。返回各请求的结果（被取消的为 None）。
    async fn run_held(
        s: &EmbeddedVectorStore,
        reqs: &[Req],
        abort: &[usize],
        mutate: impl FnOnce(&mut State) + Send + 'static,
    ) -> Vec<Option<Vec<Vec<SearchHit>>>> {
        s.scan_queue.set_leaders(1);
        let before = s.scan_queue.stats().0;
        // 持写锁期间无法再取读锁，scope 提前解析（blob id 只增不复用，写入后仍有效）。
        let scopes: Vec<Option<Vec<u32>>> = {
            let st = s.state.read().unwrap();
            reqs.iter()
                .map(|r| r.1.as_ref().map(|n| st.chunks.resolve_blobs(n)))
                .collect()
        };
        let state = s.state.clone();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let mut g = state.write().unwrap();
            ready_tx.send(()).unwrap();
            go_rx.recv().unwrap();
            mutate(&mut g);
        });
        ready_rx.recv().unwrap();
        let spawn_req = |i: usize| {
            let (s, r, scope) = (s.clone(), reqs[i].clone(), scopes[i].clone());
            tokio::spawn(async move {
                s.search_chunks_queued(vec![normalized(&r.0)], scope, r.2, r.3)
                    .await
                    .unwrap()
            })
        };
        let mut handles = vec![spawn_req(0)];
        // 等第一个请求被 leader 取走（批次计数 +1），之后的请求才会排队。
        while s.scan_queue.stats().0 == before {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        for i in 1..reqs.len() {
            handles.push(spawn_req(i));
        }
        while s.scan_queue.queued() < reqs.len() - 1 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        for &i in abort {
            handles[i].abort();
        }
        go_tx.send(()).unwrap();
        holder.join().unwrap();
        let mut out = Vec::new();
        for (i, h) in handles.into_iter().enumerate() {
            out.push(match h.await {
                Ok(v) => Some(v),
                Err(e) => {
                    assert!(e.is_cancelled() && abort.contains(&i));
                    None
                }
            });
        }
        out
    }

    async fn queue_store(
        quant: bool,
        f16: bool,
        rows: usize,
        dim: usize,
        seed: u64,
    ) -> (tempfile::TempDir, EmbeddedVectorStore, Rng) {
        crate::kernel::set_min_shard_work(64);
        crate::kernel::set_quant_min_rows(1);
        let dir = tempfile::tempdir().unwrap();
        let s = EmbeddedVectorStore::open_with_opts(dir.path().join("v.db"), dim, quant, f16, true)
            .await
            .unwrap();
        let mut rng = Rng(seed);
        let items: Vec<VectorItem> = (0..rows)
            .map(|i| item(&format!("c{i:04}"), &blob(i % 9), rng.vec(dim)))
            .collect();
        s.upsert(&items).await.unwrap();
        (dir, s, rng)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queued_requests_merge_into_one_scan_bit_identical() {
        for (quant, f16) in [(false, false), (true, false), (false, true), (true, true)] {
            let (_d, s, mut rng) = queue_store(quant, f16, 600, 12, 21).await;
            let scope = Some(vec![blob(1), blob(4), blob(8)]);
            let reqs: Vec<Req> = (0..6)
                .map(|_| (rng.vec(12), scope.clone(), 7, -2.0))
                .collect();
            // 合并期间并发写入：新行与第 3 个查询同向，写入在放锁前完成，
            // 因此排队的整批（含已被 leader 取走、卡在读锁上的第一个）看到的是同一份写后快照。
            let hot_item = chunk_row(&item("hot", &blob(4), reqs[2].0.clone()), quant, true);
            let out = run_held(&s, &reqs, &[], move |st| {
                st.chunks.upsert(hot_item);
            })
            .await;
            let (batches, merged) = s.scan_queue.stats();
            assert_eq!(
                (batches, merged),
                (2, 1),
                "quant={quant} f16={f16}: 首个单独 + 其余 5 个合并"
            );
            for (r, got) in reqs.iter().zip(out) {
                same_bits(
                    &got.unwrap(),
                    &reference(&s, r),
                    &format!("quant={quant} f16={f16}"),
                );
            }
            let hit = s
                .search("", &reqs[2].0, scope.as_deref(), 3, -2.0)
                .await
                .unwrap();
            assert!(hit.iter().any(|h| h.content == "content hot"));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queued_requests_with_different_keys_do_not_cross_contaminate() {
        for (quant, f16) in [(false, false), (true, false), (false, true), (true, true)] {
            let (_d, s, mut rng) = queue_store(quant, f16, 500, 8, 77).await;
            // 加一批同分向量，覆盖同分按主键升序。
            let ties: Vec<VectorItem> = (0..40)
                .map(|i| item(&format!("t{i:03}"), &blob(3 + i % 2), vec![1.0; 8]))
                .collect();
            s.upsert(&ties).await.unwrap();
            let tie_q = vec![1.0f32; 8];
            // 阈值边界：取一条真实命中的精确分数（等于边界的必须保留）。
            let probe = rng.vec(8);
            let edge = reference(&s, &(probe.clone(), None, 5, -2.0))[0][4].score;
            let scope_a = Some(vec![blob(1), blob(4)]);
            // 顺序 / 重复不同但行集合相同：应并入 scope_a 的批次。
            let scope_a_perm = Some(vec![blob(4), blob(1), blob(4), blob(1)]);
            let scope_b = Some(vec![blob(2), blob(3), blob(0)]);
            let reqs: Vec<Req> = vec![
                (rng.vec(8), scope_a.clone(), 5, 0.0),
                (probe.clone(), scope_a.clone(), 5, 0.0),
                (rng.vec(8), scope_a_perm.clone(), 5, 0.0),
                (rng.vec(8), scope_a.clone(), 9, 0.0), // 不同 k
                (rng.vec(8), scope_a.clone(), 5, 0.2), // 不同阈值
                (rng.vec(8), scope_b.clone(), 5, 0.0), // 不同 scope
                (rng.vec(8), None, 5, 0.0),            // 全表
                (tie_q.clone(), None, 12, -2.0),       // 同分
                (probe.clone(), None, 5, edge),        // 阈值边界（等于）
                (probe.clone(), None, 5, edge + 1e-6), // 刚好越过边界
                (rng.vec(8), Some(vec![]), 5, 0.0),    // 空 scope
                (rng.vec(8), Some(vec!["nope".into()]), 5, 0.0), // 全不存在的 blob
                (rng.vec(8), None, 5, 0.0),
            ];
            let out = run_held(&s, &reqs, &[], |_| {}).await;
            // 批次数 = 首批 + 其余请求里不同 key 的数目。
            let (batches, merged) = s.scan_queue.stats();
            let key_of = |r: &Req| {
                let st = s.state.read().unwrap();
                ScanKey::new(r.1.as_ref().map(|n| st.chunks.resolve_blobs(n)), r.2, r.3)
            };
            let mut keys: Vec<ScanKey> = Vec::new();
            for r in &reqs[1..] {
                let k = key_of(r);
                if !keys.contains(&k) {
                    keys.push(k);
                }
            }
            assert_eq!(batches as usize, 1 + keys.len(), "quant={quant} f16={f16}");
            assert!(merged >= 1);
            for (i, (r, got)) in reqs.iter().zip(out).enumerate() {
                same_bits(
                    &got.unwrap(),
                    &reference(&s, r),
                    &format!("quant={quant} f16={f16} req{i}"),
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancelled_queued_requests_are_skipped_and_do_not_affect_others() {
        let (_d, s, mut rng) = queue_store(true, true, 400, 8, 5).await;
        let reqs: Vec<Req> = (0..7).map(|_| (rng.vec(8), None, 6, -2.0)).collect();
        let out = run_held(&s, &reqs, &[2, 5], |_| {}).await;
        assert!(out[2].is_none() && out[5].is_none());
        for (r, got) in reqs.iter().zip(out) {
            if let Some(got) = got {
                same_bits(&got, &reference(&s, r), "cancel");
            }
        }
        assert_eq!(s.scan_queue.queued(), 0);
        // 取消不应卡住队列：之后的请求照常完成。
        let after = s.search("", &reqs[0].0, None, 6, -2.0).await.unwrap();
        same_bits(&[after], &reference(&s, &reqs[0]), "after cancel");
    }

    /// 经队列的并发检索（真实调度，批次组成不确定）与单独执行逐位相同。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_queued_searches_equal_individual() {
        let (_d, s, mut rng) = queue_store(true, true, 800, 8, 9).await;
        let reqs: Vec<Req> = (0..24)
            .map(|i| {
                let scope = (i % 3 == 0).then(|| vec![blob(i % 9), blob(2)]);
                (rng.vec(8), scope, 4 + i % 3, -2.0)
            })
            .collect();
        let tasks: Vec<_> = reqs
            .iter()
            .map(|r| {
                let (s, r) = (s.clone(), r.clone());
                tokio::spawn(async move {
                    let scope = r.1.as_ref().map(|n| {
                        let st = s.state.read().unwrap();
                        st.chunks.resolve_blobs(n)
                    });
                    s.search_chunks_queued(vec![normalized(&r.0)], scope, r.2, r.3)
                        .await
                        .unwrap()
                })
            })
            .collect();
        for (r, t) in reqs.iter().zip(tasks) {
            same_bits(&t.await.unwrap(), &reference(&s, r), "concurrent");
        }
    }
}
