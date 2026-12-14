//! 回退旧版本前的检查（`oce downgrade`）：读出嵌入式向量库文件记录的 chunk 正文存放状态。
//!
//! 旧版本二进制不认识正文去重：各行的 `content` 列必须是完整正文（状态 `local`），否则它会读到空正文。

use std::path::Path;
use std::time::Duration;

use oce_core::{OceError, OceResult};
use rusqlite::{OpenFlags, OptionalExtension};

use crate::embedded::{
    ASSOC_MIN_RATIO, ASSOC_SAMPLE_MAX, META_DB_IDENTITY, META_INSTANCE_ID, META_STATE,
    is_legacy_identity,
};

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

/// 降级前核对向量库确实是这个元数据库的向量（严格只读，应在停服后调用）。返回 `Some(原因)` = 应拒绝降级：
/// - 两边都有身份记录（向量库记录的是本版本 UUID 格式）但不一致；
/// - 元数据库里有 ready 且有切块关联的 blob，而向量库没有 `chunks` 表 / 是空的 / 抽样的这些 blob 在向量库里
///   有向量的比例低于 [`ASSOC_MIN_RATIO`]（不比较两边的总行数：元数据库按正文去重、向量库按出现位置存储）。
///
/// 元数据库没有 `blobs` / `blob_chunks` 表或没有 ready 的切块 blob 时没有可核对的内容，返回 `None`。
pub fn verify_vector_matches_meta(vector: &Path, meta: &Path) -> OceResult<Option<String>> {
    let err = |e: rusqlite::Error| {
        OceError::Infrastructure(format!(
            "核对向量库与元数据库失败 {}: {e}",
            vector.display()
        ))
    };
    let open = |p: &Path| {
        rusqlite::Connection::open_with_flags(
            p,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .and_then(|c| c.busy_timeout(Duration::from_secs(5)).map(|()| c))
    };
    let has = |conn: &rusqlite::Connection, name: &str| -> rusqlite::Result<bool> {
        conn.query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [name],
            |_| Ok(()),
        )
        .optional()
        .map(|v| v.is_some())
    };
    let kv = |conn: &rusqlite::Connection, key: &str| -> rusqlite::Result<Option<String>> {
        if !has(conn, "oce_meta")? {
            return Ok(None);
        }
        conn.query_row("SELECT value FROM oce_meta WHERE key = ?1", [key], |r| {
            r.get(0)
        })
        .optional()
    };
    let vec_conn = open(vector).map_err(err)?;
    let meta_conn = open(meta).map_err(err)?;
    let recorded = kv(&vec_conn, META_DB_IDENTITY)
        .map_err(err)?
        .filter(|r| !is_legacy_identity(r));
    let current = if has(&meta_conn, "_sqlx_migrations").map_err(err)? {
        kv(&meta_conn, META_INSTANCE_ID).map_err(err)?
    } else {
        None
    };
    if let (Some(recorded), Some(current)) = (&recorded, &current)
        && recorded != current
    {
        return Ok(Some(format!(
            "向量库 {} 记录的元数据库身份 {recorded} 与当前元数据库 {} 的身份 {current} 不同（不是这个元数据库的向量）",
            vector.display(),
            meta.display()
        )));
    }
    if !has(&meta_conn, "blobs").map_err(err)? || !has(&meta_conn, "blob_chunks").map_err(err)? {
        return Ok(None);
    }
    let names: Vec<String> = {
        let mut stmt = meta_conn
            .prepare(
                "SELECT b.blob_name FROM blobs b WHERE b.status = 'ready' AND EXISTS \
                 (SELECT 1 FROM blob_chunks c WHERE c.blob_name = b.blob_name) ORDER BY b.blob_name",
            )
            .map_err(err)?;
        stmt.query_map([], |r| r.get(0))
            .map_err(err)?
            .collect::<rusqlite::Result<_>>()
            .map_err(err)?
    };
    if names.is_empty() {
        return Ok(None);
    }
    if !has(&vec_conn, "chunks").map_err(err)? {
        return Ok(Some(format!(
            "元数据库里有 {} 个就绪且有切块的 blob，向量库 {} 却没有 chunks 表（空库 / 配错了向量库）",
            names.len(),
            vector.display()
        )));
    }
    let step = names.len().div_ceil(ASSOC_SAMPLE_MAX).max(1);
    let sample: Vec<&String> = names.iter().step_by(step).collect();
    let mut stmt = vec_conn
        .prepare("SELECT 1 FROM chunks WHERE blob_name = ?1 LIMIT 1")
        .map_err(err)?;
    let mut covered = 0usize;
    for name in &sample {
        if stmt.exists([name.as_str()]).map_err(err)? {
            covered += 1;
        }
    }
    let ratio = covered as f64 / sample.len() as f64;
    if ratio < ASSOC_MIN_RATIO {
        return Ok(Some(format!(
            "元数据库里就绪且有切块的 blob 共 {} 个，抽样 {} 个中只有 {covered} 个（{:.1}%）在向量库 {} 里有向量，\
             低于 {:.0}% 的覆盖率（向量库为空或不是这个元数据库的向量；旧版本启动后检索会缺少这些向量）",
            names.len(),
            sample.len(),
            ratio * 100.0,
            vector.display(),
            ASSOC_MIN_RATIO * 100.0
        )));
    }
    Ok(None)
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

    /// 降级核对：向量库缺表 / 为空 / 覆盖率不足 / 身份不同都拒绝；配对正确放行。
    #[test]
    fn verify_vector_matches_meta_cases() {
        let dir = tempfile::tempdir().unwrap();
        let (vector, meta) = (dir.path().join("vec.db"), dir.path().join("meta.db"));
        let m = rusqlite::Connection::open(&meta).unwrap();
        m.execute_batch(
            "CREATE TABLE _sqlx_migrations (version BIGINT PRIMARY KEY, installed_on TEXT NOT NULL);\
             CREATE TABLE oce_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);\
             INSERT INTO oce_meta VALUES ('instance_id', 'id-m');\
             CREATE TABLE blobs (blob_name TEXT PRIMARY KEY, status TEXT NOT NULL);\
             CREATE TABLE blob_chunks (blob_name TEXT NOT NULL, content_hash TEXT NOT NULL);",
        )
        .unwrap();
        // 20 个 ready 且有切块的 blob，另有 pending 与无切块的 ready 不参与核对。
        for i in 0..20 {
            m.execute("INSERT INTO blobs VALUES (?1, 'ready')", [format!("b{i}")])
                .unwrap();
            m.execute(
                "INSERT INTO blob_chunks VALUES (?1, 'h')",
                [format!("b{i}")],
            )
            .unwrap();
        }
        m.execute_batch(
            "INSERT INTO blobs VALUES ('pending1', 'pending'); INSERT INTO blobs VALUES ('nochunk', 'ready')",
        )
        .unwrap();
        // 向量库文件：缺 chunks 表。
        let v = rusqlite::Connection::open(&vector).unwrap();
        v.execute_batch("CREATE TABLE other (x INTEGER)").unwrap();
        let why = verify_vector_matches_meta(&vector, &meta).unwrap().unwrap();
        assert!(why.contains("没有 chunks 表"), "{why}");
        // 有表但为空。
        v.execute_batch("CREATE TABLE chunks (chunk_id TEXT PRIMARY KEY, blob_name TEXT NOT NULL)")
            .unwrap();
        let why = verify_vector_matches_meta(&vector, &meta).unwrap().unwrap();
        assert!(why.contains("覆盖率"), "{why}");
        // 只覆盖一半。
        for i in 0..10 {
            v.execute(
                "INSERT INTO chunks VALUES (?1, ?2)",
                [format!("c{i}"), format!("b{i}")],
            )
            .unwrap();
        }
        assert!(
            verify_vector_matches_meta(&vector, &meta)
                .unwrap()
                .is_some()
        );
        // 全覆盖放行。
        for i in 10..20 {
            v.execute(
                "INSERT INTO chunks VALUES (?1, ?2)",
                [format!("c{i}"), format!("b{i}")],
            )
            .unwrap();
        }
        assert_eq!(verify_vector_matches_meta(&vector, &meta).unwrap(), None);
        // 向量库记录的身份与元数据库不同：拒绝；旧时间戳格式的记录不当作身份。
        v.execute_batch(
            "CREATE TABLE oce_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);\
             INSERT INTO oce_meta VALUES ('meta_db_identity', 'id-other')",
        )
        .unwrap();
        let why = verify_vector_matches_meta(&vector, &meta).unwrap().unwrap();
        assert!(why.contains("身份"), "{why}");
        v.execute(
            "UPDATE oce_meta SET value = '2026-12-13 12:00:00' WHERE key = 'meta_db_identity'",
            [],
        )
        .unwrap();
        assert_eq!(verify_vector_matches_meta(&vector, &meta).unwrap(), None);
        // 元数据库没有就绪切块：没有可核对的内容。
        m.execute_batch("UPDATE blobs SET status = 'pending'")
            .unwrap();
        v.execute_batch("DELETE FROM chunks").unwrap();
        assert_eq!(verify_vector_matches_meta(&vector, &meta).unwrap(), None);
    }
}
