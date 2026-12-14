//! 对应 Python `state.py`：持久化工作区状态与 outbox 的 SQLite 状态库。
//!
//! 表结构（`meta` / `files` / `outbox_operations`）、meta 键（`generation`、`synced_generation`、`checkpoint_id`）、
//! 事务边界与 outbox 语义都与 Python 版逐条一致，两个客户端可以读写同一个
//! `<workspace>/.oce-client/state.sqlite3`。与 Python 的差别只有一处：Rust 版不再把磁盘文件的全文写进
//! `files.content`（Python 在 reconcile 后到 sync 提交前暂存、提交时清空）。`content` 仍用于 `source='explicit'`
//! 的编辑器暂存内容；读到 Python 写入的旧内容时照常使用。
//!
//! Rust 版只在一处额外写 meta：MCP 把某个工作区当作子目录检索的祖先复用时，在它的状态库里记下
//! [`META_WORKSPACE_ROOT`]（Python 版只读自己认识的键，多出的键不影响它）。

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use serde_json::Value;

use crate::error::{ClientError, ClientResult};
use crate::models::{FileRecord, FileStatus, SourceKind, WorkspaceSnapshot};
use crate::util::strip_path_prefix;

impl From<rusqlite::Error> for ClientError {
    fn from(error: rusqlite::Error) -> Self {
        ClientError::State(error.to_string())
    }
}

/// Python `load_file_rows` 返回的一行（不含 `content`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRow {
    pub path: String,
    pub blob_name: Option<String>,
    pub committed_blob_name: Option<String>,
    /// 原样的状态字符串：`present` / `skipped` / `deleted`。
    pub status: String,
    pub size: i64,
    pub mtime_ns: Option<i64>,
    pub source: String,
    pub generation: i64,
    pub skip_reason: Option<String>,
}

impl FileRow {
    pub fn is_present(&self) -> bool {
        self.status == FileStatus::Present.as_str()
    }
}

/// 全量对账用的紧凑行：只带判断「文件是否未变」「是否待提交的删除墓碑」「是否缺失」所需的字段，
/// 不带 blob 名、内容、已提交名，`source` 用枚举（未知值原样保留）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileRow {
    pub path: String,
    pub status: FileStatus,
    pub source: SourceKind,
    /// `blob_name` 非 NULL 且非空串。
    pub has_blob: bool,
    pub size: i64,
    pub mtime_ns: Option<i64>,
    pub generation: i64,
}

/// 一次对账要写入的行（借用调用方的数据，不拥有字符串）。
#[derive(Debug, Clone, Copy)]
pub enum FileWrite<'a> {
    /// 磁盘文件未变（来源、状态、blob、size、mtime 都与库里一致）：与整行 upsert 的最终结果相同，
    /// 但只需更新 `generation` 并清掉暂存内容。
    Touch(&'a str),
    /// 完整 upsert（`committed_blob_name` / `skip_reason` 沿用旧值）。
    Upsert(UpsertRef<'a>),
}

#[derive(Debug, Clone, Copy)]
pub struct UpsertRef<'a> {
    pub path: &'a str,
    pub blob_name: Option<&'a str>,
    pub status: FileStatus,
    pub content: Option<&'a str>,
    pub size: i64,
    pub mtime_ns: Option<i64>,
    pub source: &'a str,
}

impl<'a> UpsertRef<'a> {
    pub fn from_record(record: &'a FileRecord) -> Self {
        Self {
            path: &record.path,
            blob_name: record.blob_name.as_deref(),
            status: record.status,
            content: record.content.as_deref(),
            size: record.size,
            mtime_ns: record.mtime_ns,
            source: &record.source,
        }
    }
}

/// `plan_sync` 需要的三份名单（均已按字节序排好、去重）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlanSets {
    pub added_blobs: Vec<String>,
    pub deleted_blobs: Vec<String>,
    pub skipped_paths: Vec<String>,
}

/// `outbox_operations` 的一行（Python `pending_outbox` 返回 `sqlite3.Row`）。
#[derive(Debug, Clone, PartialEq)]
pub struct OutboxRow {
    pub id: i64,
    pub kind: String,
    pub payload: String,
    pub status: String,
    pub attempts: i64,
    pub last_error: Option<String>,
    pub created_at: f64,
}

/// Python `SQLiteStateStore`：带 outbox 的事务化持久状态。
pub struct SQLiteStateStore {
    pub path: PathBuf,
    conn: Mutex<Connection>,
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS files (
    path TEXT PRIMARY KEY,
    blob_name TEXT,
    committed_blob_name TEXT,
    status TEXT NOT NULL,
    content TEXT,
    size INTEGER NOT NULL DEFAULT 0,
    mtime_ns INTEGER,
    source TEXT NOT NULL DEFAULT 'filesystem',
    generation INTEGER NOT NULL DEFAULT 0,
    skip_reason TEXT
);
CREATE TABLE IF NOT EXISTS outbox_operations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at REAL NOT NULL
);
";

const FILE_UPSERT: &str = "INSERT INTO files(path, blob_name, committed_blob_name, status,
     content, size, mtime_ns, source, generation, skip_reason)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(path) DO UPDATE SET blob_name=excluded.blob_name,
     status=excluded.status, content=excluded.content,
     size=excluded.size, mtime_ns=excluded.mtime_ns,
     source=excluded.source, generation=excluded.generation";

/// 与 `load_snapshot` 同形的整行查询列（`content` 只对 explicit 记录有意义）。
const RECORD_COLUMNS: &str = "path, blob_name, committed_blob_name, status, \
     CASE WHEN source = 'explicit' THEN content ELSE NULL END AS content, \
     size, mtime_ns, source, generation, skip_reason";

/// 状态库所属工作区根（已解析的绝对路径）的 meta 键：子目录复用祖先索引时据此核对状态库的身份。
/// 只由 Rust 版 MCP 在第一次把该工作区当祖先复用时写入，之前建的状态库没有这个键。
pub const META_WORKSPACE_ROOT: &str = "workspace_root";

const META_UPSERT: &str = "INSERT INTO meta(key,value) VALUES(?,?) \
     ON CONFLICT(key) DO UPDATE SET value=excluded.value";

impl SQLiteStateStore {
    pub fn new(path: impl AsRef<Path>) -> ClientResult<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(&path)?;
        conn.busy_timeout(Duration::from_secs(30))?;
        let _mode: String = conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
        // WAL 下 NORMAL 不会损坏数据库，只可能在断电时丢最后一次提交，换来更快的批量写入。
        conn.execute_batch("PRAGMA synchronous=NORMAL;")?;
        // SQLite 页缓存默认 2000 KiB，8960 个文件的状态库（约 3.7 MB）一次全表扫描就会占满；
        // 实测收窄到 512 KiB 对扫描/批量更新/规划查询耗时没有可测影响，每个工作区少占约 1.5 MB。
        conn.execute_batch("PRAGMA cache_size=-512;")?;
        let store = Self {
            path,
            conn: Mutex::new(conn),
        };
        store.init_schema()?;
        Ok(store)
    }

    /// 打开一个已存在的状态库，只用于核对（子目录复用祖先索引前读祖先的 meta）：不建目录、不建表、不改日志模式，
    /// 文件不存在或不是 SQLite 库时报错；忙等上限 `busy_timeout`（祖先可能正被别的进程同步）。
    pub fn open_existing(path: impl AsRef<Path>, busy_timeout: Duration) -> ClientResult<Self> {
        let path = path.as_ref().to_path_buf();
        let conn = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(busy_timeout)?;
        Ok(Self {
            path,
            conn: Mutex::new(conn),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn init_schema(&self) -> ClientResult<()> {
        let conn = self.lock();
        conn.execute_batch(SCHEMA)?;
        Ok(())
    }

    /// Python `transaction()`：`BEGIN IMMEDIATE`，闭包成功则提交，失败则回滚。
    pub fn transaction<T>(
        &self,
        body: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> ClientResult<T> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let value = body(&tx)?;
        tx.commit()?;
        Ok(value)
    }

    pub fn get_meta(&self, key: &str) -> ClientResult<Option<String>> {
        let conn = self.lock();
        let mut stmt = conn.prepare_cached("SELECT value FROM meta WHERE key = ?")?;
        Ok(stmt
            .query_row([key], |row| row.get::<_, String>(0))
            .optional()?)
    }

    /// Python `set_meta`：`value` 为 `None` 时删除该键。
    pub fn set_meta(&self, key: &str, value: Option<&str>) -> ClientResult<()> {
        self.transaction(|tx| {
            match value {
                None => tx.execute("DELETE FROM meta WHERE key = ?", [key])?,
                Some(value) => tx.execute(META_UPSERT, params![key, value])?,
            };
            Ok(())
        })
    }

    /// 当前 `generation`（缺省为 0）。Python 用 `load_snapshot().generation` 取它，这里不必加载整表。
    pub fn current_generation(&self) -> ClientResult<i64> {
        Ok(parse_generation(self.get_meta("generation")?))
    }

    pub fn load_snapshot(&self) -> ClientResult<WorkspaceSnapshot> {
        let mut files = std::collections::BTreeMap::new();
        for record in self.query_records("", &[])? {
            files.insert(record.path.clone(), record);
        }
        Ok(WorkspaceSnapshot {
            files,
            checkpoint_id: self.get_meta("checkpoint_id")?,
            generation: self.current_generation()?,
        })
    }

    /// 按条件读取整行记录（`filter` 是 `FROM files` 之后的 `WHERE` 片段，结果按 path 排序）。
    fn query_records(
        &self,
        filter: &str,
        args: &[&dyn rusqlite::ToSql],
    ) -> ClientResult<Vec<FileRecord>> {
        let conn = self.lock();
        let sql = format!("SELECT {RECORD_COLUMNS} FROM files {filter} ORDER BY path");
        let mut stmt = conn.prepare_cached(&sql)?;
        let mut rows = stmt.query(args)?;
        let mut records = Vec::new();
        while let Some(row) = rows.next()? {
            let status_text: String = row.get(3)?;
            let status = FileStatus::parse(&status_text).ok_or_else(|| {
                ClientError::State(format!("{status_text:?} is not a valid FileStatus"))
            })?;
            records.push(FileRecord {
                path: row.get(0)?,
                blob_name: row.get(1)?,
                status,
                content: row.get(4)?,
                size: row.get(5)?,
                mtime_ns: row.get(6)?,
                source: row.get(7)?,
                generation: row.get(8)?,
                committed_blob_name: row.get(2)?,
            });
        }
        Ok(records)
    }

    /// 单个路径的整行记录（等价于 `load_snapshot().files.get(path)`，但只读一行）。
    pub fn load_record(&self, path: &str) -> ClientResult<Option<FileRecord>> {
        Ok(self.query_records("WHERE path = ?", &[&path])?.pop())
    }

    /// 暂存的 explicit 且 present 的记录（含内容），按 path 排序。
    pub fn load_explicit_present(&self) -> ClientResult<Vec<FileRecord>> {
        self.query_records("WHERE source = 'explicit' AND status = 'present'", &[])
    }

    /// 目录前缀 `<dir>/` 之下全部已跟踪路径及其来源（主键范围扫描，不读其它行）。
    pub fn load_prefix_sources(&self, dir: &str) -> ClientResult<Vec<(String, SourceKind)>> {
        let lower = format!("{dir}/");
        // '/' 的下一个字节是 '0'：[`dir/`, `dir0`) 恰好是以 `dir/` 开头的全部字符串（SQLite 默认按字节比较）。
        let upper = format!("{dir}0");
        let conn = self.lock();
        let mut stmt =
            conn.prepare_cached("SELECT path, source FROM files WHERE path >= ?1 AND path < ?2")?;
        let rows = stmt.query_map([&lower, &upper], |row| {
            let source: String = row.get(1)?;
            Ok((row.get::<_, String>(0)?, SourceKind::parse(&source)))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// 全量对账用的紧凑行（按 path 排序，可二分查找）。
    pub fn load_reconcile_rows(&self) -> ClientResult<Vec<ReconcileRow>> {
        let conn = self.lock();
        let mut stmt = conn.prepare_cached(
            "SELECT path, status, source, (blob_name IS NOT NULL AND blob_name != ''), \
             size, mtime_ns, generation FROM files ORDER BY path",
        )?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let status_text: String = row.get(1)?;
            let status = FileStatus::parse(&status_text).ok_or_else(|| {
                ClientError::State(format!("{status_text:?} is not a valid FileStatus"))
            })?;
            let source: String = row.get(2)?;
            out.push(ReconcileRow {
                path: row.get(0)?,
                status,
                source: SourceKind::parse(&source),
                has_blob: row.get::<_, i64>(3)? != 0,
                size: row.get(4)?,
                mtime_ns: row.get(5)?,
                generation: row.get(6)?,
            });
        }
        Ok(out)
    }

    /// present 且 blob 名非空的名字，按字节序排序（`distinct` 为真时去重）。
    pub fn present_blob_names(&self, distinct: bool) -> ClientResult<Vec<String>> {
        let conn = self.lock();
        let sql = if distinct {
            "SELECT DISTINCT blob_name FROM files WHERE status = 'present' \
             AND blob_name IS NOT NULL AND blob_name != '' ORDER BY blob_name"
        } else {
            "SELECT blob_name FROM files WHERE status = 'present' \
             AND blob_name IS NOT NULL AND blob_name != '' ORDER BY blob_name"
        };
        let mut stmt = conn.prepare_cached(sql)?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// 路径位于 `prefix/` 之下的已提交 blob 名（去重、按字节序排序），即本工作区 checkpoint 链里属于该子目录的成员。
    /// 用已提交名而不是当前名：同步对账到一半时当前名可能还没上传，已提交名与链始终一致。
    /// `case_insensitive`（Windows）时按组件不分大小写比较（[`strip_path_prefix`]，与结果路径的前缀裁剪同一规则），
    /// 只能全表过滤；否则走主键范围扫描。
    pub fn committed_blob_names_under(
        &self,
        prefix: &str,
        case_insensitive: bool,
    ) -> ClientResult<Vec<String>> {
        let prefix = prefix.trim_end_matches('/');
        let conn = self.lock();
        let mut names: Vec<String> = if case_insensitive {
            let mut stmt = conn.prepare_cached(
                "SELECT path, committed_blob_name FROM files \
                 WHERE committed_blob_name IS NOT NULL AND committed_blob_name != ''",
            )?;
            let mut rows = stmt.query([])?;
            let mut names = Vec::new();
            while let Some(row) = rows.next()? {
                let path: String = row.get(0)?;
                if strip_path_prefix(&path, prefix, true).is_some() {
                    names.push(row.get(1)?);
                }
            }
            names
        } else {
            // 与 `load_prefix_sources` 相同：[`prefix/`, `prefix0`) 恰好是以 `prefix/` 开头的全部字符串。
            let mut stmt = conn.prepare_cached(
                "SELECT committed_blob_name FROM files WHERE path >= ?1 AND path < ?2 \
                 AND committed_blob_name IS NOT NULL AND committed_blob_name != ''",
            )?;
            let (lower, upper) = (format!("{prefix}/"), format!("{prefix}0"));
            let rows = stmt.query_map([&lower, &upper], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        names.sort_unstable();
        names.dedup();
        Ok(names)
    }

    /// `wanted` 里每个 blob 名对应的 `(path, size)`（present 行；同名时取 path 最大者，与按 path 顺序覆盖一致）。
    pub fn present_blob_entries(
        &self,
        wanted: &BTreeSet<String>,
    ) -> ClientResult<HashMap<String, (String, i64)>> {
        let mut found: HashMap<String, (String, i64)> = HashMap::with_capacity(wanted.len());
        if wanted.is_empty() {
            return Ok(found);
        }
        let conn = self.lock();
        let mut stmt = conn.prepare_cached(
            "SELECT blob_name, path, size FROM files WHERE status = 'present' \
             AND blob_name IS NOT NULL AND blob_name != '' ORDER BY path",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let name: String = row.get(0)?;
            if wanted.contains(&name) {
                found.insert(name, (row.get(1)?, row.get(2)?));
            }
        }
        Ok(found)
    }

    /// 同步规划需要的三份名单：当前有而已提交没有的（added）、已提交有而当前没有的（deleted）、
    /// skipped 状态的路径。blob 名集合差由 SQL `EXCEPT` 完成（去重并按字节序排序）。
    pub fn plan_sets(&self) -> ClientResult<PlanSets> {
        const CURRENT: &str = "SELECT blob_name FROM files WHERE status = 'present' \
             AND blob_name IS NOT NULL AND blob_name != ''";
        const COMMITTED: &str = "SELECT committed_blob_name FROM files \
             WHERE committed_blob_name IS NOT NULL AND committed_blob_name != ''";
        let conn = self.lock();
        let collect = |sql: &str| -> ClientResult<Vec<String>> {
            let mut stmt = conn.prepare_cached(sql)?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        };
        Ok(PlanSets {
            added_blobs: collect(&format!("{CURRENT} EXCEPT {COMMITTED} ORDER BY 1"))?,
            deleted_blobs: collect(&format!("{COMMITTED} EXCEPT {CURRENT} ORDER BY 1"))?,
            skipped_paths: collect(
                "SELECT path FROM files WHERE status = 'skipped' ORDER BY path",
            )?,
        })
    }

    /// 非 present 且已提交 blob 名属于 `deleted_blobs` 的路径（提交时要从库里清掉的删除项），按 path 排序。
    pub fn committed_deleted_paths(
        &self,
        deleted_blobs: &BTreeSet<&str>,
    ) -> ClientResult<Vec<String>> {
        if deleted_blobs.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.lock();
        let mut stmt = conn.prepare_cached(
            "SELECT path, committed_blob_name FROM files \
             WHERE status != 'present' AND committed_blob_name IS NOT NULL ORDER BY path",
        )?;
        let mut rows = stmt.query([])?;
        let mut paths = Vec::new();
        while let Some(row) = rows.next()? {
            let name: String = row.get(1)?;
            if deleted_blobs.contains(name.as_str()) {
                paths.push(row.get(0)?);
            }
        }
        Ok(paths)
    }

    pub fn load_file_rows(&self) -> ClientResult<Vec<FileRow>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT path, blob_name, committed_blob_name, status, size, mtime_ns, \
             source, generation, skip_reason FROM files ORDER BY path",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(FileRow {
                path: row.get(0)?,
                blob_name: row.get(1)?,
                committed_blob_name: row.get(2)?,
                status: row.get(3)?,
                size: row.get(4)?,
                mtime_ns: row.get(5)?,
                source: row.get(6)?,
                generation: row.get(7)?,
                skip_reason: row.get(8)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Python `load_file_content`：`content` 为空（NULL）时返回 `None`。
    pub fn load_file_content(&self, path: &str) -> ClientResult<Option<String>> {
        let conn = self.lock();
        let mut stmt = conn.prepare_cached("SELECT content FROM files WHERE path = ?")?;
        let value: Option<Option<String>> = stmt.query_row([path], |row| row.get(0)).optional()?;
        Ok(value.flatten())
    }

    /// Python `upsert_file`：`committed_blob_name` 缺省时沿用已有行的值。
    pub fn upsert_file(
        &self,
        record: &FileRecord,
        committed_blob_name: Option<&str>,
    ) -> ClientResult<()> {
        self.transaction(|tx| {
            let existing: Option<Option<String>> = tx
                .query_row(
                    "SELECT committed_blob_name FROM files WHERE path = ?",
                    [&record.path],
                    |row| row.get(0),
                )
                .optional()?;
            let committed: Option<String> = match committed_blob_name {
                Some(value) => Some(value.to_string()),
                None => existing.flatten(),
            };
            tx.execute(
                "INSERT INTO files
                 (path, blob_name, committed_blob_name, status, content, size,
                  mtime_ns, source, generation, skip_reason)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT(path) DO UPDATE SET
                   blob_name=excluded.blob_name,
                   committed_blob_name=COALESCE(excluded.committed_blob_name, files.committed_blob_name),
                   status=excluded.status, content=excluded.content,
                   size=excluded.size, mtime_ns=excluded.mtime_ns,
                   source=excluded.source, generation=excluded.generation",
                params![
                    record.path,
                    record.blob_name,
                    committed,
                    record.status.as_str(),
                    record.content,
                    record.size,
                    record.mtime_ns,
                    record.source,
                    record.generation,
                    Option::<String>::None,
                ],
            )?;
            Ok(())
        })
    }

    /// Python `apply_file_changes`：一个事务里写入记录、标记删除并推进 `generation`。
    pub fn apply_file_changes(
        &self,
        records: &[FileRecord],
        deleted_paths: &[String],
        generation: i64,
    ) -> ClientResult<()> {
        self.apply_writes(
            records
                .iter()
                .map(|record| FileWrite::Upsert(UpsertRef::from_record(record))),
            deleted_paths,
            generation,
        )
    }

    /// `apply_file_changes` 的借用版：写入项按迭代顺序执行，事务边界、SQL 语义与最终内容都相同。
    pub fn apply_writes<'a, S: AsRef<str>>(
        &self,
        writes: impl IntoIterator<Item = FileWrite<'a>>,
        deleted_paths: &[S],
        generation: i64,
    ) -> ClientResult<()> {
        self.transaction(|tx| {
            {
                let mut insert = tx.prepare_cached(FILE_UPSERT)?;
                let mut touch = tx.prepare_cached(
                    "UPDATE files SET generation = ?, content = NULL WHERE path = ?",
                )?;
                for write in writes {
                    match write {
                        FileWrite::Touch(path) => {
                            touch.execute(params![generation, path])?;
                        }
                        FileWrite::Upsert(record) => {
                            insert.execute(params![
                                record.path,
                                record.blob_name,
                                Option::<String>::None,
                                record.status.as_str(),
                                record.content,
                                record.size,
                                record.mtime_ns,
                                record.source,
                                generation,
                                Option::<String>::None,
                            ])?;
                        }
                    }
                }
            }
            if !deleted_paths.is_empty() {
                let mut update = tx.prepare_cached(
                    "UPDATE files SET status = ?, blob_name = NULL, content = NULL, \
                     source = 'filesystem', generation = ? WHERE path = ?",
                )?;
                for path in deleted_paths {
                    update.execute(params![
                        FileStatus::Deleted.as_str(),
                        generation,
                        path.as_ref()
                    ])?;
                }
            }
            tx.execute(META_UPSERT, params!["generation", generation.to_string()])?;
            Ok(())
        })
    }

    /// Python `mark_missing_paths`：磁盘上已不存在的路径标记删除（不动编辑器暂存的 explicit 记录）。
    pub fn mark_missing_paths<S: AsRef<str>>(
        &self,
        paths: &[S],
        generation: i64,
    ) -> ClientResult<()> {
        if paths.is_empty() {
            return Ok(());
        }
        self.transaction(|tx| {
            let mut update = tx.prepare_cached(
                "UPDATE files SET status = ?, blob_name = NULL, content = NULL, generation = ? \
                 WHERE path = ? AND source != 'explicit'",
            )?;
            for path in paths {
                update.execute(params![
                    FileStatus::Deleted.as_str(),
                    generation,
                    path.as_ref()
                ])?;
            }
            Ok(())
        })
    }

    /// Python `mark_deleted_paths`：显式删除（含 explicit 记录）。
    ///
    /// 与 Python 的差别：删除墓碑的 `source` 记为 `explicit`（Python 记 `filesystem`，与「对账发现文件不见了」
    /// 的删除无法区分，磁盘上仍存在的文件会在下一次对账被读回）。表结构不变；Python 读到这样的行时
    /// `explicit` 集合只取 present 记录、`mark_missing_paths` 也不碰 explicit，行为兼容。
    pub fn mark_deleted_paths(&self, paths: &[String], generation: i64) -> ClientResult<()> {
        if paths.is_empty() {
            return Ok(());
        }
        self.transaction(|tx| {
            let mut update = tx.prepare_cached(
                "UPDATE files SET status = ?, blob_name = NULL, content = NULL, \
                 source = 'explicit', generation = ? WHERE path = ?",
            )?;
            for path in paths {
                update.execute(params![FileStatus::Deleted.as_str(), generation, path])?;
            }
            Ok(())
        })
    }

    /// Python `commit_sync`：把当前 blob 记为已提交、清掉磁盘文件的暂存内容、删除已提交的删除项，
    /// 并写入 `checkpoint_id` / `generation` / `synced_generation`。
    pub fn commit_sync(
        &self,
        checkpoint_id: &str,
        deleted_paths: &[String],
        generation: i64,
    ) -> ClientResult<()> {
        self.transaction(|tx| {
            // 只更新确实变化的行（最终值与无条件更新相同；`IS NOT` 把 NULL 当作可比较的值）。
            tx.prepare_cached(
                "UPDATE files SET committed_blob_name = blob_name \
                 WHERE status = 'present' AND committed_blob_name IS NOT blob_name",
            )?
            .execute([])?;
            tx.prepare_cached(
                "UPDATE files SET content = NULL WHERE source = 'filesystem' AND content IS NOT NULL",
            )?
            .execute([])?;
            if !deleted_paths.is_empty() {
                let mut delete = tx.prepare_cached("DELETE FROM files WHERE path = ?")?;
                for path in deleted_paths {
                    delete.execute([path])?;
                }
            }
            tx.execute(META_UPSERT, params!["checkpoint_id", checkpoint_id])?;
            tx.execute(META_UPSERT, params!["generation", generation.to_string()])?;
            tx.execute(
                META_UPSERT,
                params!["synced_generation", generation.to_string()],
            )?;
            Ok(())
        })
    }

    /// Python `add_outbox`：返回新操作的 id；`payload` 按紧凑 JSON 存储。
    pub fn add_outbox(&self, kind: &str, payload: &Value) -> ClientResult<i64> {
        let created_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        let text = serde_json::to_string(payload)
            .map_err(|e| ClientError::State(format!("cannot encode outbox payload: {e}")))?;
        self.transaction(|tx| {
            tx.execute(
                "INSERT INTO outbox_operations(kind,payload,created_at) VALUES(?,?,?)",
                params![kind, text, created_at],
            )?;
            Ok(tx.last_insert_rowid())
        })
    }

    /// Python `update_outbox`：同时把 `attempts` 加一。
    pub fn update_outbox(
        &self,
        operation_id: i64,
        status: &str,
        error: Option<&str>,
    ) -> ClientResult<()> {
        self.transaction(|tx| {
            tx.execute(
                "UPDATE outbox_operations SET status=?, attempts=attempts+1, last_error=? WHERE id=?",
                params![status, error, operation_id],
            )?;
            Ok(())
        })
    }

    pub fn pending_outbox(&self) -> ClientResult<Vec<OutboxRow>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT id, kind, payload, status, attempts, last_error, created_at \
             FROM outbox_operations WHERE status != 'complete' ORDER BY id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(OutboxRow {
                id: row.get(0)?,
                kind: row.get(1)?,
                payload: row.get(2)?,
                status: row.get(3)?,
                attempts: row.get(4)?,
                last_error: row.get(5)?,
                created_at: row.get(6)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Python `supersede_pending`：新一轮同步规划前，把旧的未完成尝试标记为已取代。
    pub fn supersede_pending(&self) -> ClientResult<()> {
        self.transaction(|tx| {
            tx.execute(
                "UPDATE outbox_operations SET status = 'superseded' \
                 WHERE status IN ('pending', 'failed')",
                [],
            )?;
            Ok(())
        })
    }

    /// Python `close`：关闭连接（消耗自身）。
    pub fn close(self) {
        drop(self);
    }
}

/// `generation` meta 值 → 整数（Python `int(value or "0")`；无法解析时按 0）。
fn parse_generation(value: Option<String>) -> i64 {
    value
        .as_deref()
        .and_then(|text| text.trim().parse::<i64>().ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(path: &str, blob: &str, source: &str, generation: i64) -> FileRecord {
        FileRecord {
            path: path.to_string(),
            blob_name: Some(blob.to_string()),
            status: FileStatus::Present,
            content: None,
            size: 3,
            mtime_ns: Some(7),
            source: source.to_string(),
            generation,
            committed_blob_name: None,
        }
    }

    #[test]
    fn schema_meta_and_snapshot_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let store = SQLiteStateStore::new(dir.path().join("sub/state.sqlite3")).unwrap();
        assert_eq!(store.get_meta("generation").unwrap(), None);
        store.set_meta("generation", Some("3")).unwrap();
        assert_eq!(store.current_generation().unwrap(), 3);
        store.set_meta("generation", None).unwrap();
        assert_eq!(store.get_meta("generation").unwrap(), None);

        store
            .apply_file_changes(&[record("a.py", "aaa", "filesystem", 1)], &[], 1)
            .unwrap();
        let mut explicit = record("b.py", "bbb", "explicit", 2);
        explicit.content = Some("text".into());
        store.upsert_file(&explicit, None).unwrap();
        let snapshot = store.load_snapshot().unwrap();
        assert_eq!(snapshot.generation, 1);
        assert_eq!(snapshot.files["a.py"].content, None);
        assert_eq!(snapshot.files["b.py"].content.as_deref(), Some("text"));
        assert_eq!(
            store.load_file_content("b.py").unwrap().as_deref(),
            Some("text")
        );
        assert_eq!(store.load_file_content("zzz").unwrap(), None);
    }

    #[test]
    fn commit_sync_moves_committed_and_clears_content() {
        let dir = tempfile::tempdir().unwrap();
        let store = SQLiteStateStore::new(dir.path().join("state.sqlite3")).unwrap();
        let mut fs_record = record("a.py", "aaa", "filesystem", 1);
        fs_record.content = Some("stale".into());
        store.apply_file_changes(&[fs_record], &[], 1).unwrap();
        assert_eq!(
            store.load_file_content("a.py").unwrap().as_deref(),
            Some("stale")
        );
        store.commit_sync("chain:1", &[], 1).unwrap();
        assert_eq!(store.load_file_content("a.py").unwrap(), None);
        let snapshot = store.load_snapshot().unwrap();
        assert_eq!(snapshot.checkpoint_id.as_deref(), Some("chain:1"));
        assert_eq!(
            snapshot.files["a.py"].committed_blob_name.as_deref(),
            Some("aaa")
        );
        assert_eq!(
            store.get_meta("synced_generation").unwrap().as_deref(),
            Some("1")
        );

        store.mark_deleted_paths(&["a.py".to_string()], 2).unwrap();
        store
            .commit_sync("chain:2", &["a.py".to_string()], 2)
            .unwrap();
        assert!(store.load_snapshot().unwrap().files.is_empty());
    }

    #[test]
    fn outbox_lifecycle() {
        let dir = tempfile::tempdir().unwrap();
        let store = SQLiteStateStore::new(dir.path().join("state.sqlite3")).unwrap();
        let first = store
            .add_outbox("sync", &serde_json::json!({"a": 1}))
            .unwrap();
        store.update_outbox(first, "failed", Some("boom")).unwrap();
        let pending = store.pending_outbox().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].attempts, 1);
        assert_eq!(pending[0].last_error.as_deref(), Some("boom"));
        assert_eq!(pending[0].payload, "{\"a\":1}");
        store.supersede_pending().unwrap();
        assert_eq!(store.pending_outbox().unwrap()[0].status, "superseded");
        let second = store.add_outbox("sync", &serde_json::json!({})).unwrap();
        store.update_outbox(second, "complete", None).unwrap();
        assert_eq!(store.pending_outbox().unwrap().len(), 1);
    }

    #[test]
    fn committed_names_under_prefix_follow_the_committed_column() {
        let dir = tempfile::tempdir().unwrap();
        let store = SQLiteStateStore::new(dir.path().join("state.sqlite3")).unwrap();
        store
            .apply_file_changes(
                &[
                    record("dtp_web/src/a.js", "n-a", "filesystem", 1),
                    record("dtp_web/b.js", "n-b", "filesystem", 1),
                    record("dtp_web0/c.js", "n-c", "filesystem", 1),
                    record("dtp_webx/d.js", "n-d", "filesystem", 1),
                    record("Dtp_Web/e.js", "n-e", "filesystem", 1),
                    record("other.js", "n-o", "filesystem", 1),
                ],
                &[],
                1,
            )
            .unwrap();
        // 尚未提交：子集为空（链里还没有这些 blob）。
        assert!(
            store
                .committed_blob_names_under("dtp_web", false)
                .unwrap()
                .is_empty()
        );
        store.commit_sync("chain:1", &[], 1).unwrap();
        // 对账改了当前名但还没提交：子集仍是已提交名。
        store
            .apply_file_changes(&[record("dtp_web/b.js", "n-b2", "filesystem", 2)], &[], 2)
            .unwrap();
        assert_eq!(
            store.committed_blob_names_under("dtp_web", false).unwrap(),
            vec!["n-a", "n-b"]
        );
        assert_eq!(
            store.committed_blob_names_under("dtp_web/", false).unwrap(),
            vec!["n-a", "n-b"]
        );
        assert_eq!(
            store
                .committed_blob_names_under("dtp_web/src", false)
                .unwrap(),
            vec!["n-a"]
        );
        // 不区分大小写（Windows）：`Dtp_Web/` 也算，`dtp_web0/`、`dtp_webx/` 仍不算。
        assert_eq!(
            store.committed_blob_names_under("DTP_WEB", true).unwrap(),
            vec!["n-a", "n-b", "n-e"]
        );
    }

    /// 不区分大小写时按组件比较：大小写两种写法字节数不同的 Unicode 目录名（`Ⱥ` 2 字节、`ⱥ` 3 字节）也能选中，
    /// 与 MCP 结果路径的前缀裁剪同一规则。
    #[test]
    fn committed_names_under_prefix_match_unicode_case_by_component() {
        let dir = tempfile::tempdir().unwrap();
        let store = SQLiteStateStore::new(dir.path().join("state.sqlite3")).unwrap();
        store
            .apply_file_changes(
                &[
                    record("ⱥ/src/a.rs", "n-lower", "filesystem", 1),
                    record("Ⱥ/b.rs", "n-upper", "filesystem", 1),
                    record("ⱥx/c.rs", "n-sibling", "filesystem", 1),
                    record("other/d.rs", "n-other", "filesystem", 1),
                ],
                &[],
                1,
            )
            .unwrap();
        store.commit_sync("chain:1", &[], 1).unwrap();
        assert_eq!(
            store.committed_blob_names_under("Ⱥ", true).unwrap(),
            vec!["n-lower", "n-upper"]
        );
        assert_eq!(
            store.committed_blob_names_under("ⱥ/src", true).unwrap(),
            vec!["n-lower"]
        );
        // 区分大小写时只认原样的前缀。
        assert_eq!(
            store.committed_blob_names_under("Ⱥ", false).unwrap(),
            vec!["n-upper"]
        );
    }

    #[test]
    fn open_existing_does_not_create_files() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.sqlite3");
        assert!(SQLiteStateStore::open_existing(&missing, Duration::from_millis(10)).is_err());
        assert!(!missing.exists());
        let path = dir.path().join("state.sqlite3");
        SQLiteStateStore::new(&path)
            .unwrap()
            .set_meta("checkpoint_id", Some("chain:1"))
            .unwrap();
        let store = SQLiteStateStore::open_existing(&path, Duration::from_millis(10)).unwrap();
        assert_eq!(
            store.get_meta("checkpoint_id").unwrap().as_deref(),
            Some("chain:1")
        );
        store.set_meta(META_WORKSPACE_ROOT, Some("/w/web")).unwrap();
        assert_eq!(
            store.get_meta(META_WORKSPACE_ROOT).unwrap().as_deref(),
            Some("/w/web")
        );
        // 不是 SQLite 库的文件：读 meta 时报错，不会被改写。
        let bogus = dir.path().join("bogus.sqlite3");
        std::fs::write(&bogus, "not a database at all, just text padding....").unwrap();
        let store = SQLiteStateStore::open_existing(&bogus, Duration::from_millis(10));
        assert!(store.is_err() || store.unwrap().get_meta("checkpoint_id").is_err());
    }

    #[test]
    fn mark_missing_keeps_explicit_records() {
        let dir = tempfile::tempdir().unwrap();
        let store = SQLiteStateStore::new(dir.path().join("state.sqlite3")).unwrap();
        let mut explicit = record("e.py", "eee", "explicit", 1);
        explicit.content = Some("x".into());
        store.upsert_file(&explicit, None).unwrap();
        store
            .apply_file_changes(&[record("f.py", "fff", "filesystem", 1)], &[], 1)
            .unwrap();
        store
            .mark_missing_paths(&["e.py".to_string(), "f.py".to_string()], 2)
            .unwrap();
        let snapshot = store.load_snapshot().unwrap();
        assert_eq!(snapshot.files["e.py"].status, FileStatus::Present);
        assert_eq!(snapshot.files["f.py"].status, FileStatus::Deleted);
    }
}
