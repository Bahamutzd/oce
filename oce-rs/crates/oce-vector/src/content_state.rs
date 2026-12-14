//! 回退旧版本前的检查（`oce downgrade`）：读出嵌入式向量库文件记录的 chunk 正文存放状态。
//!
//! 旧版本二进制不认识正文去重：各行的 `content` 列必须是完整正文（状态 `local`），否则它会读到空正文。

use std::path::Path;
use std::time::Duration;

use oce_core::{OceError, OceResult};
use rusqlite::{OpenFlags, OptionalExtension};

use crate::embedded::META_STATE;

/// 向量库文件记录的正文存放状态（`oce_meta.content_state`：`local` / `stripping` / `meta` / `refilling`）。
/// 文件不存在、库里没有 `oce_meta` 表（本版本之前建的库）、或没有这一项时返回 `None`，都等同 `local`（各行自带正文）。
///
/// 只执行读语句，应在停服后调用。以读写方式打开（不创建文件）只是为了停服后没有 `-shm` 文件的 WAL 库也能读。
pub fn read_content_state(path: &Path) -> OceResult<Option<String>> {
    if !path.is_file() {
        return Ok(None);
    }
    let read = || -> rusqlite::Result<Option<String>> {
        let conn = rusqlite::Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::from_secs(5))?;
        let tables: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'oce_meta'",
            [],
            |r| r.get(0),
        )?;
        if tables == 0 {
            return Ok(None);
        }
        conn.query_row(
            "SELECT value FROM oce_meta WHERE key = ?1",
            [META_STATE],
            |r| r.get(0),
        )
        .optional()
    };
    read().map_err(|e| {
        OceError::Infrastructure(format!(
            "读取向量库正文存放状态失败 {}: {e}",
            path.display()
        ))
    })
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
        conn.execute_batch("CREATE TABLE chunks (chunk_id TEXT PRIMARY KEY)")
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
}
