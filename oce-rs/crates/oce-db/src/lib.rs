//! 数据库连接池与迁移（对应 Python `shared/database/*` 与 `infrastructure/persistence/migrations.py`）。
//!
//! 双方言约定（store / metrics 两个 crate 都遵守）：
//! - 所有整数列在 Rust 侧一律按 `i64` 读写（PG 的整数列都是 BIGINT，SQLite INTEGER 本就是 64 位）。
//! - 时间列用 `chrono::DateTime<Utc>` 读写（PG = TIMESTAMPTZ，SQLite = RFC3339 文本）。
//! - 布尔列用 `bool` 读写（PG = BOOLEAN，SQLite = 0/1）。
//! - 占位符：PG `$1`，SQLite `?`；`IN (...)` 用 QueryBuilder 动态拼接并按 [`MAX_BIND_PARAMS`] 分批。

use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use oce_core::{OceError, OceResult};
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};

mod downgrade;

pub use downgrade::{DowngradeReport, LEGACY_SCHEMA_VERSION, downgrade_to_v7};

/// 单条语句绑定参数的保守上限（SQLite 32766、PG 65535 取较小值并留余量）。
pub const MAX_BIND_PARAMS: usize = 30_000;

#[derive(Debug, Clone)]
pub enum DbPool {
    Sqlite(SqlitePool),
    Postgres(PgPool),
}

impl DbPool {
    pub fn dialect(&self) -> &'static str {
        match self {
            Self::Sqlite(_) => "sqlite",
            Self::Postgres(_) => "postgresql",
        }
    }

    pub async fn close(&self) {
        match self {
            Self::Sqlite(pool) => pool.close().await,
            Self::Postgres(pool) => pool.close().await,
        }
    }
}

/// 解析后的数据库地址。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DbTarget {
    /// `None` = 内存库。
    Sqlite(Option<PathBuf>),
    /// 已去掉 `+driver` 的 postgres URL。
    Postgres(String),
}

/// 解析 SQLAlchemy 风格 URL：`sqlite+aiosqlite:///rel.db`、`sqlite+aiosqlite:////abs/oce.db`、
/// `sqlite:///:memory:`、`postgresql+asyncpg://u:p@h:5432/db`（也接受 `postgres://`）。
pub fn parse_db_url(url: &str) -> OceResult<DbTarget> {
    let url = url.trim();
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| OceError::infra(format!("invalid DB_URL: {url}")))?;
    let base = scheme.split('+').next().unwrap_or(scheme);
    match base {
        "sqlite" => {
            // SQLAlchemy：`sqlite:///` 后面是路径；绝对路径因此有四个斜杠。
            let path = rest.strip_prefix('/').unwrap_or(rest);
            let path = path.split('?').next().unwrap_or(path);
            if path.is_empty() || path == ":memory:" {
                Ok(DbTarget::Sqlite(None))
            } else {
                Ok(DbTarget::Sqlite(Some(PathBuf::from(path))))
            }
        }
        "postgresql" | "postgres" => Ok(DbTarget::Postgres(format!("postgres://{rest}"))),
        other => Err(OceError::infra(format!(
            "unsupported database scheme: {other}"
        ))),
    }
}

/// 建连接池（不迁移）。SQLite：WAL + busy_timeout + 外键开启；文件不存在时创建。
pub async fn connect(url: &str, pool_size: u32, max_overflow: u32) -> OceResult<DbPool> {
    match parse_db_url(url)? {
        DbTarget::Sqlite(path) => {
            let options = match &path {
                Some(path) => {
                    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                        std::fs::create_dir_all(parent).map_err(OceError::infra)?;
                    }
                    SqliteConnectOptions::new()
                        .filename(path)
                        .create_if_missing(true)
                }
                None => {
                    SqliteConnectOptions::from_str("sqlite::memory:").map_err(OceError::infra)?
                }
            }
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(Duration::from_secs(30))
            .foreign_keys(true);
            // 内存库每个连接是独立数据库，只能用单连接。
            let max = if path.is_none() { 1 } else { pool_size.max(1) };
            let pool = SqlitePoolOptions::new()
                .max_connections(max)
                .acquire_timeout(Duration::from_secs(30))
                .connect_with(options)
                .await
                .map_err(OceError::infra)?;
            Ok(DbPool::Sqlite(pool))
        }
        DbTarget::Postgres(url) => {
            let pool = PgPoolOptions::new()
                .max_connections((pool_size + max_overflow).max(1))
                .acquire_timeout(Duration::from_secs(5))
                .max_lifetime(Duration::from_secs(1800))
                .test_before_acquire(true)
                .connect(&url)
                .await
                .map_err(OceError::infra)?;
            Ok(DbPool::Postgres(pool))
        }
    }
}

/// 降级命令专用的连接池（`oce downgrade`）：SQLite 文件必须已存在（不创建）、**不改日志模式**（按文件头里记录的
/// 现有模式设置，等于空操作）；`apply = false`（预演）时以只读方式打开，保证不改库；PostgreSQL 与 [`connect`] 相同。
/// 只读打开 WAL 库可能产生空的 `-wal` / `-shm` 辅助文件，数据库本体不会被改动。
pub async fn connect_for_downgrade(url: &str, apply: bool) -> OceResult<DbPool> {
    let DbTarget::Sqlite(Some(path)) = parse_db_url(url)? else {
        return connect(url, 1, 0).await;
    };
    // SQLite 文件头偏移 18 的「写版本」：2 = WAL，其余为回滚日志。设成与现状相同的模式 = 不切换。
    let mode = {
        use std::io::{Read, Seek, SeekFrom};
        let mut header = [0u8; 1];
        let mut file = std::fs::File::open(&path).map_err(OceError::infra)?;
        file.seek(SeekFrom::Start(18)).map_err(OceError::infra)?;
        file.read_exact(&mut header).map_err(OceError::infra)?;
        if header[0] == 2 {
            SqliteJournalMode::Wal
        } else {
            SqliteJournalMode::Delete
        }
    };
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(false)
        .read_only(!apply)
        .journal_mode(mode)
        .synchronous(SqliteSynchronous::Normal)
        .busy_timeout(Duration::from_secs(30))
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(30))
        .connect_with(options)
        .await
        .map_err(OceError::infra)?;
    Ok(DbPool::Sqlite(pool))
}

/// 执行内置迁移（幂等）。
pub async fn migrate(pool: &DbPool) -> OceResult<()> {
    match pool {
        DbPool::Sqlite(pool) => sqlx::migrate!("./migrations/sqlite").run(pool).await,
        DbPool::Postgres(pool) => sqlx::migrate!("./migrations/postgres").run(pool).await,
    }
    .map_err(OceError::infra)
}

/// 启动时补建的性能索引（名字, 建索引语句；两种方言同一写法）。不进迁移：旧版本程序遇到不认识的已应用迁移会拒绝
/// 启动，回退就得先 `oce downgrade`；多一个索引对旧版本无害，回退仍是直接换回程序（`oce downgrade` 会顺带删掉，
/// 降级后的 schema 与旧版本逐索引一致）。
///
/// `symbol_occurrences.content_hash` 有指向 chunks 的级联外键却没有以它开头的索引：GC 每删一个不再被引用的 chunk，
/// 级联检查都要整表扫一遍符号表（线上 30 万行时 339 个旧版本文件的一批删除要 4 分多钟，整段持有写锁）。
pub const RUNTIME_INDEXES: [(&str, &str); 1] = [(
    "ix_symbol_occurrences_content_hash",
    "CREATE INDEX IF NOT EXISTS ix_symbol_occurrences_content_hash ON symbol_occurrences (content_hash)",
)];

/// 补建 [`RUNTIME_INDEXES`]（已有时什么都不做）。首次在大库上建要几秒，在开始监听之前完成。
pub async fn ensure_runtime_indexes(pool: &DbPool) -> OceResult<()> {
    for (_, sql) in RUNTIME_INDEXES {
        match pool {
            DbPool::Sqlite(p) => sqlx::query(sql).execute(p).await.map(|_| ()),
            DbPool::Postgres(p) => sqlx::query(sql).execute(p).await.map(|_| ()),
        }
        .map_err(OceError::infra)?;
    }
    Ok(())
}

/// 连接、迁移并补建运行时索引，服务启动时用。
pub async fn connect_and_migrate(
    url: &str,
    pool_size: u32,
    max_overflow: u32,
) -> OceResult<DbPool> {
    let pool = connect(url, pool_size, max_overflow).await?;
    migrate(&pool).await?;
    ensure_runtime_indexes(&pool).await?;
    Ok(pool)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sqlalchemy_urls() {
        assert_eq!(
            parse_db_url("sqlite+aiosqlite:////root/.oce/data/oce.db").unwrap(),
            DbTarget::Sqlite(Some(PathBuf::from("/root/.oce/data/oce.db")))
        );
        assert_eq!(
            parse_db_url("sqlite+aiosqlite:///data/oce.db").unwrap(),
            DbTarget::Sqlite(Some(PathBuf::from("data/oce.db")))
        );
        assert_eq!(
            parse_db_url("sqlite+aiosqlite:///:memory:").unwrap(),
            DbTarget::Sqlite(None)
        );
        assert_eq!(
            parse_db_url("postgresql+asyncpg://oce:pw@db:5432/oce").unwrap(),
            DbTarget::Postgres("postgres://oce:pw@db:5432/oce".into())
        );
        assert!(parse_db_url("mysql://x").is_err());
    }

    #[tokio::test]
    async fn memory_sqlite_migrates() {
        let pool = connect_and_migrate("sqlite+aiosqlite:///:memory:", 5, 5)
            .await
            .unwrap();
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!()
        };
        let (n,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM model_credentials")
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert_eq!(n, 0);
        migrate(&pool).await.unwrap();
    }

    /// `pending_among` 的负条件查询必须走部分索引，而不是全表扫描。
    #[tokio::test]
    async fn pending_query_uses_partial_index() {
        let pool = connect_and_migrate("sqlite+aiosqlite:///:memory:", 1, 0)
            .await
            .unwrap();
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!()
        };
        let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
            "EXPLAIN QUERY PLAN SELECT blob_name FROM blobs WHERE status NOT IN ('ready', 'error')",
        )
        .fetch_all(sqlite)
        .await
        .unwrap();
        assert!(
            plan.iter().any(|row| row.3.contains("ix_blobs_not_done")),
            "未使用部分索引: {plan:?}"
        );
    }

    /// 迁移 0008 用 SQLite 的 `strftime` 回填 `chains.last_used_at`：写出的文本必须能按 `DateTime<Utc>` 解码，
    /// 且与 sqlx 写入的时间（RFC3339、可变小数位）按文本比较时顺序正确——GC 的过期判定就是文本比较。
    #[tokio::test]
    async fn chain_last_used_backfill_text_decodes_and_orders() {
        use sqlx::types::chrono::{DateTime, Utc};
        // 整秒时间（sqlx 写成不带小数的 RFC3339），检验与带毫秒的回填文本混合比较。
        let secs = |s: i64| DateTime::<Utc>::from_timestamp(s, 0).unwrap();
        let now = Utc::now().timestamp();
        let pool = connect_and_migrate("sqlite+aiosqlite:///:memory:", 1, 0)
            .await
            .unwrap();
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!()
        };
        let old = secs(now - 400 * 86_400);
        sqlx::query("INSERT INTO chains (chain_id, created_at, updated_at) VALUES ('c', ?, ?)")
            .bind(old)
            .bind(old)
            .execute(sqlite)
            .await
            .unwrap();
        // 与迁移 0008 的回填语句相同的表达式。
        sqlx::query(
            "UPDATE chains SET last_used_at = strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now') \
             WHERE last_used_at IS NULL",
        )
        .execute(sqlite)
        .await
        .unwrap();
        let (at,): (DateTime<Utc>,) = sqlx::query_as("SELECT last_used_at FROM chains")
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert!((at.timestamp() - now).abs() < 60, "{at}");
        for (sql, bound, want) in [
            (
                "SELECT COUNT(*) FROM chains WHERE last_used_at < ?",
                now + 30,
                1,
            ),
            (
                "SELECT COUNT(*) FROM chains WHERE last_used_at > ?",
                now - 60,
                1,
            ),
            (
                "SELECT COUNT(*) FROM chains WHERE last_used_at < ?",
                now - 30 * 86_400,
                0,
            ),
        ] {
            let (n,): (i64,) = sqlx::query_as(sql)
                .bind(secs(bound))
                .fetch_one(sqlite)
                .await
                .unwrap();
            assert_eq!(n, want, "{sql} {bound}");
        }
    }

    #[tokio::test]
    async fn file_sqlite_creates_parent_dirs() {
        let dir = std::env::temp_dir().join(format!("oce-db-test-{}", std::process::id()));
        let url = format!("sqlite+aiosqlite:///{}/nested/oce.db", dir.display());
        let pool = connect_and_migrate(&url, 2, 0).await.unwrap();
        pool.close().await;
        assert!(dir.join("nested/oce.db").exists());
        let _ = std::fs::remove_dir_all(dir);
    }
}
