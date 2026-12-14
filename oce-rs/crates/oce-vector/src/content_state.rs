//! 回退旧版本前的检查（`oce downgrade`）：读出嵌入式向量库文件记录的 chunk 正文存放状态。
//!
//! 旧版本二进制不认识正文去重：各行的 `content` 列必须是完整正文（状态 `local`），否则它会读到空正文。

use std::path::Path;
use std::time::Duration;

use oce_core::{OceError, OceResult};
use rusqlite::{OpenFlags, OptionalExtension};

use crate::embedded::META_STATE;

/// `oce downgrade` 对向量库文件的检查结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorDowngradeCheck {
    /// 记录的正文存放状态（`oce_meta.content_state`：`local` / `stripping` / `meta` / `refilling`）；
    /// 库里没有 `oce_meta` 表（旧库）或没有这一项时为 `None`，等同 `local`（各行自带正文）。
    pub content_state: Option<String>,
    /// `chunks` 表里正文为空的行数：旧版本读到空正文就丢结果，所以不论记录的状态是什么都要检查。
    pub empty_content_rows: i64,
}

/// 读出向量库文件记录的正文存放状态与空正文行数。文件不存在返回 `None`（由调用方结合元数据库里有没有索引判断）。
///
/// 严格只读：以 `SQLITE_OPEN_READ_ONLY` 打开，不创建文件、不改日志模式、不写任何行；应在停服后调用
/// （WAL 库只读打开可能产生空的 `-wal` / `-shm` 辅助文件，数据库本体不变）。
pub fn inspect_for_downgrade(path: &Path) -> OceResult<Option<VectorDowngradeCheck>> {
    if !path.is_file() {
        return Ok(None);
    }
    let read = || -> rusqlite::Result<VectorDowngradeCheck> {
        let conn = rusqlite::Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::from_secs(5))?;
        let has = |name: &str| -> rusqlite::Result<bool> {
            conn.query_row(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
                [name],
                |_| Ok(()),
            )
            .optional()
            .map(|v| v.is_some())
        };
        let content_state = if has("oce_meta")? {
            conn.query_row(
                "SELECT value FROM oce_meta WHERE key = ?1",
                [META_STATE],
                |r| r.get(0),
            )
            .optional()?
        } else {
            None
        };
        let empty_content_rows = if has("chunks")? {
            conn.query_row("SELECT COUNT(*) FROM chunks WHERE content = ''", [], |r| {
                r.get(0)
            })?
        } else {
            0
        };
        Ok(VectorDowngradeCheck {
            content_state,
            empty_content_rows,
        })
    };
    read()
        .map(Some)
        .map_err(|e| OceError::Infrastructure(format!("检查向量库失败 {}: {e}", path.display())))
}

/// 向量库文件记录的正文存放状态（见 [`inspect_for_downgrade`]）；文件不存在时返回 `None`。
pub fn read_content_state(path: &Path) -> OceResult<Option<String>> {
    Ok(inspect_for_downgrade(path)?.and_then(|c| c.content_state))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EmbeddedVectorStore;

    #[tokio::test]
    async fn reads_recorded_state_or_none() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vec.db");
        assert_eq!(read_content_state(&path).unwrap(), None, "文件不存在");
        assert!(!path.exists(), "不创建文件");

        // 本版本之前建的库：没有 oce_meta 表。
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE chunks (chunk_id TEXT PRIMARY KEY, content TEXT NOT NULL DEFAULT 'x')",
        )
        .unwrap();
        drop(conn);
        assert_eq!(read_content_state(&path).unwrap(), None);
        std::fs::remove_file(&path).unwrap();

        // 本版本建的库、没有元数据库（正文留在向量库）：有 oce_meta 表、没有记录。
        let store = EmbeddedVectorStore::open(&path, 4).await.unwrap();
        drop(store);
        assert_eq!(read_content_state(&path).unwrap(), None);

        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO oce_meta (key, value) VALUES (?1, 'meta')",
            [META_STATE],
        )
        .unwrap();
        drop(conn);
        assert_eq!(read_content_state(&path).unwrap().as_deref(), Some("meta"));
    }

    /// 检查严格只读，并数出空正文行（不论记录的状态是什么）。
    #[test]
    fn inspect_counts_empty_content_rows_read_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vec.db");
        assert_eq!(inspect_for_downgrade(&path).unwrap(), None);
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE chunks (chunk_id TEXT PRIMARY KEY, content TEXT NOT NULL);\
             INSERT INTO chunks VALUES ('a', 'x'), ('b', ''), ('c', '');\
             CREATE TABLE oce_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);\
             INSERT INTO oce_meta VALUES ('content_state', 'local');",
        )
        .unwrap();
        drop(conn);
        let before = std::fs::read(&path).unwrap();
        let check = inspect_for_downgrade(&path).unwrap().unwrap();
        assert_eq!(check.content_state.as_deref(), Some("local"));
        assert_eq!(check.empty_content_rows, 2, "状态是 local 也要数空正文行");
        assert_eq!(std::fs::read(&path).unwrap(), before, "文件字节不变");
    }
}
