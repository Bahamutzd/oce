//! 对应 Python `state.py`：持久化工作区状态与 outbox 的 SQLite 状态库。
//!
//! 表结构（`meta` / `files` / `outbox_operations`）、meta 键（`generation`、`synced_generation`、`checkpoint_id`）、
//! 事务边界与 outbox 语义都与 Python 版逐条一致，两个客户端可以读写同一个
//! `<workspace>/.oce-client/state.sqlite3`。与 Python 的差别只有一处：Rust 版不再把磁盘文件的全文写进
//! `files.content`（Python 在 reconcile 后到 sync 提交前暂存、提交时清空）。`content` 仍用于 `source='explicit'`
//! 的编辑器暂存内容；读到 Python 写入的旧内容时照常使用。

use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::Value;

use crate::error::{ClientError, ClientResult};
use crate::models::{FileRecord, FileStatus, WorkspaceSnapshot};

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
        let store = Self {
            path,
            conn: Mutex::new(conn),
        };
        store.init_schema()?;
        Ok(store)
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
        Ok(conn
            .query_row("SELECT value FROM meta WHERE key = ?", [key], |row| {
                row.get::<_, String>(0)
            })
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
        {
            let conn = self.lock();
            let mut stmt = conn.prepare(
                "SELECT path, blob_name, committed_blob_name, status, \
                 CASE WHEN source = 'explicit' THEN content ELSE NULL END AS content, \
                 size, mtime_ns, source, generation, skip_reason \
                 FROM files ORDER BY path",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let status_text: String = row.get(3)?;
                let status = FileStatus::parse(&status_text).ok_or_else(|| {
                    ClientError::State(format!("{status_text:?} is not a valid FileStatus"))
                })?;
                let path: String = row.get(0)?;
                files.insert(
                    path.clone(),
                    FileRecord {
                        path,
                        blob_name: row.get(1)?,
                        status,
                        content: row.get(4)?,
                        size: row.get(5)?,
                        mtime_ns: row.get(6)?,
                        source: row.get(7)?,
                        generation: row.get(8)?,
                        committed_blob_name: row.get(2)?,
                    },
                );
            }
        }
        Ok(WorkspaceSnapshot {
            files,
            checkpoint_id: self.get_meta("checkpoint_id")?,
            generation: self.current_generation()?,
        })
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
        let value: Option<Option<String>> = conn
            .query_row("SELECT content FROM files WHERE path = ?", [path], |row| {
                row.get(0)
            })
            .optional()?;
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
        self.transaction(|tx| {
            {
                let mut insert = tx.prepare_cached(FILE_UPSERT)?;
                for record in records {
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
            if !deleted_paths.is_empty() {
                let mut update = tx.prepare_cached(
                    "UPDATE files SET status = ?, blob_name = NULL, content = NULL, \
                     source = 'filesystem', generation = ? WHERE path = ?",
                )?;
                for path in deleted_paths {
                    update.execute(params![FileStatus::Deleted.as_str(), generation, path])?;
                }
            }
            tx.execute(META_UPSERT, params!["generation", generation.to_string()])?;
            Ok(())
        })
    }

    /// Python `mark_missing_paths`：磁盘上已不存在的路径标记删除（不动编辑器暂存的 explicit 记录）。
    pub fn mark_missing_paths(&self, paths: &[String], generation: i64) -> ClientResult<()> {
        if paths.is_empty() {
            return Ok(());
        }
        self.transaction(|tx| {
            let mut update = tx.prepare_cached(
                "UPDATE files SET status = ?, blob_name = NULL, content = NULL, generation = ? \
                 WHERE path = ? AND source != 'explicit'",
            )?;
            for path in paths {
                update.execute(params![FileStatus::Deleted.as_str(), generation, path])?;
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
            tx.execute(
                "UPDATE files SET committed_blob_name = blob_name WHERE status = 'present'",
                [],
            )?;
            tx.execute(
                "UPDATE files SET content = NULL WHERE source = 'filesystem'",
                [],
            )?;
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
