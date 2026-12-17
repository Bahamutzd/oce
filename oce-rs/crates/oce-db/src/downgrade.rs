//! 回退到旧二进制（v0.3.1 / `3e2e8da`，迁移版本 7）之前的元数据库降级（`oce downgrade`）。
//!
//! 旧二进制启动时 `sqlx::migrate!().run()` 发现它不认识的已应用迁移 0008 会以 `VersionMissing(8)` 拒绝启动；
//! 只删迁移记录、保留 0008 加的列，又会让之后再次升级时重复加列失败。所以降级把 0008 完整撤掉，并删掉本轮新增的派生表：
//! 1. `ALTER TABLE chains DROP COLUMN last_used_at`（0008 新增；SQLite 3.35+ 支持，内置的 SQLite 是 3.46）；
//! 2. `DROP TABLE symbol_backfill_meta`（符号回填进度，不进迁移，旧二进制不认识它）。删掉后再次升级会按新规则重新回填一遍，
//!    旧二进制运行期间按旧规则写入的符号因此也会被重写；
//! 3. `DELETE FROM _sqlx_migrations WHERE version = 8`；
//! 4. `DROP INDEX IF EXISTS` 启动时补建的性能索引（[`crate::RUNTIME_INDEXES`]，不进迁移，旧二进制没有它）。
//!
//! 各步在同一个事务里；已经是版本 7 的库什么也不做（幂等）。执行前先确认目标确实是 OCE 的元数据库：已应用迁移的版本集合必须恰好
//! 是 0001–0007 或 0001–0008，且每条的 checksum 与本二进制内嵌迁移一致；有高于 8 的迁移（比本二进制还新）、失败未清理的迁移时也拒绝。
//! 降级后的 schema 与只跑 0001–0007 建出的库逐表、逐索引一致（见测试）。PostgreSQL 的写法与 SQLite 同构，**未实跑**。

use oce_core::{OceError, OceResult};
use sqlx::{PgPool, SqlitePool};

use crate::{DbPool, RUNTIME_INDEXES};

/// 旧二进制（v0.3.1 / `3e2e8da`）认识的最高迁移版本。
pub const LEGACY_SCHEMA_VERSION: i64 = 7;
/// 本降级认识的最高迁移版本：库里有更高的迁移说明库比本二进制还新，不知道怎么撤，拒绝。
const KNOWN_SCHEMA_VERSION: i64 = 8;

/// [`downgrade_to_v7`] 的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DowngradeReport {
    /// `sqlite` | `postgresql`。
    pub dialect: &'static str,
    /// 降级前库里已应用的最高迁移版本（还没有任何迁移时为 `None`）。
    pub from_version: Option<i64>,
    /// 元数据库里是否有 chunk 记录（有有效索引）：此时向量库文件不存在应拒绝降级。
    pub has_chunks: bool,
    /// 要执行（预演）或已执行的语句，按执行顺序；为空表示已经是旧版本的 schema。
    pub statements: Vec<String>,
    /// 是否真的执行了（`apply` 且有要做的事）。
    pub applied: bool,
}

/// 降级前探测到的库状态。
struct Probe {
    /// `_sqlx_migrations` 里的全部记录：(版本, checksum, 是否成功)，按版本升序。
    applied: Vec<(i64, Vec<u8>, bool)>,
    has_column: bool,
    has_backfill_table: bool,
    /// 已存在的启动时补建索引（[`RUNTIME_INDEXES`] 的名字）。
    runtime_indexes: Vec<&'static str>,
    /// 元数据库里有没有 chunk 记录（有有效索引）：向量库文件找不到时据此拒绝降级。
    has_chunks: bool,
}

impl Probe {
    fn max_version(&self) -> Option<i64> {
        self.applied.iter().map(|a| a.0).max()
    }

    fn has_v8(&self) -> bool {
        self.applied.iter().any(|a| a.0 == 8)
    }

    fn statements(&self, pg: bool) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for name in &self.runtime_indexes {
            out.push(format!("DROP INDEX IF EXISTS {name}"));
        }
        if self.has_column {
            out.push(
                if pg {
                    "ALTER TABLE chains DROP COLUMN IF EXISTS last_used_at"
                } else {
                    "ALTER TABLE chains DROP COLUMN last_used_at"
                }
                .to_owned(),
            );
        }
        if self.has_backfill_table {
            out.push("DROP TABLE IF EXISTS symbol_backfill_meta".to_owned());
        }
        if self.has_v8() {
            out.push("DELETE FROM _sqlx_migrations WHERE version = 8".to_owned());
        }
        out
    }

    /// 确认目标库确实是 OCE 的元数据库：已应用迁移的版本集合必须恰好是 0001–0007 或 0001–0008，
    /// 且每条记录的 checksum 与本二进制内嵌的迁移完全一致；失败未清理的迁移、比本二进制还新的迁移一律拒绝。
    /// 任何不符都拒绝（配错到别的使用 SQLx 的项目时，不能删它的迁移记录、不能执行 DDL）。
    fn validate(&self, pg: bool) -> OceResult<()> {
        if self.applied.is_empty() {
            return Err(OceError::Conflict(
                "_sqlx_migrations 里没有任何迁移记录，不是 OCE 的元数据库（检查 DB_URL）"
                    .to_owned(),
            ));
        }
        if let Some((version, ..)) = self.applied.iter().find(|a| !a.2) {
            return Err(OceError::Conflict(format!(
                "迁移 {version} 处于失败未清理状态，拒绝降级；请先恢复备份"
            )));
        }
        if let Some(version) = self.max_version().filter(|v| *v > KNOWN_SCHEMA_VERSION) {
            return Err(OceError::Conflict(format!(
                "数据库迁移版本 {version} 高于本命令认识的 {KNOWN_SCHEMA_VERSION}，拒绝降级；请用对应版本的 oce 执行降级"
            )));
        }
        let migrator = if pg {
            sqlx::migrate!("./migrations/postgres")
        } else {
            sqlx::migrate!("./migrations/sqlite")
        };
        let versions: Vec<i64> = self.applied.iter().map(|a| a.0).collect();
        let want_v7: Vec<i64> = (1..=LEGACY_SCHEMA_VERSION).collect();
        let want_v8: Vec<i64> = (1..=KNOWN_SCHEMA_VERSION).collect();
        if versions != want_v7 && versions != want_v8 {
            return Err(OceError::Conflict(format!(
                "数据库的迁移版本集合 {versions:?} 不是 OCE 的 0001–0007 或 0001–0008，不像是 OCE 的元数据库，拒绝降级（检查 DB_URL）"
            )));
        }
        for (version, checksum, _) in &self.applied {
            let embedded = migrator
                .iter()
                .find(|m| m.version == *version)
                .map(|m| &*m.checksum);
            if embedded != Some(checksum.as_slice()) {
                return Err(OceError::Conflict(format!(
                    "迁移 {version} 的 checksum 与本二进制内嵌的不一致，不是 OCE 的元数据库（或版本不匹配），拒绝降级"
                )));
            }
        }
        Ok(())
    }
}

const APPLIED: &str = "SELECT version, checksum, success FROM _sqlx_migrations ORDER BY version";

async fn probe_sqlite(pool: &SqlitePool) -> Result<Option<Probe>, sqlx::Error> {
    let table = |name: &'static str| async move {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
        )
        .bind(name)
        .fetch_one(pool)
        .await
        .map(|n| n > 0)
    };
    if !table("_sqlx_migrations").await? {
        return Ok(None);
    }
    Ok(Some(Probe {
        applied: sqlx::query_as(APPLIED).fetch_all(pool).await?,
        has_column: sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM pragma_table_info('chains') WHERE name = 'last_used_at'",
        )
        .fetch_one(pool)
        .await?
            > 0,
        has_backfill_table: table("symbol_backfill_meta").await?,
        runtime_indexes: {
            let mut found = Vec::new();
            for (name, _) in RUNTIME_INDEXES {
                let n: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?",
                )
                .bind(name)
                .fetch_one(pool)
                .await?;
                if n > 0 {
                    found.push(name);
                }
            }
            found
        },
        has_chunks: table("chunks").await?
            && sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM (SELECT 1 FROM chunks LIMIT 1)")
                .fetch_one(pool)
                .await?
                > 0,
    }))
}

/// PostgreSQL：表与列都在当前 schema（sqlx 的迁移表与业务表同在 `search_path` 的第一个 schema）。未实跑。
async fn probe_pg(pool: &PgPool) -> Result<Option<Probe>, sqlx::Error> {
    let table = |name: &'static str| async move {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM information_schema.tables \
             WHERE table_schema = current_schema() AND table_name = $1",
        )
        .bind(name)
        .fetch_one(pool)
        .await
        .map(|n| n > 0)
    };
    if !table("_sqlx_migrations").await? {
        return Ok(None);
    }
    Ok(Some(Probe {
        applied: sqlx::query_as(APPLIED).fetch_all(pool).await?,
        has_column: sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = current_schema() \
             AND table_name = 'chains' AND column_name = 'last_used_at'",
        )
        .fetch_one(pool)
        .await?
            > 0,
        has_backfill_table: table("symbol_backfill_meta").await?,
        runtime_indexes: {
            let mut found = Vec::new();
            for (name, _) in RUNTIME_INDEXES {
                let n: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = current_schema() AND indexname = $1",
                )
                .bind(name)
                .fetch_one(pool)
                .await?;
                if n > 0 {
                    found.push(name);
                }
            }
            found
        },
        has_chunks: table("chunks").await?
            && sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM (SELECT 1 FROM chunks LIMIT 1) t",
            )
            .fetch_one(pool)
            .await?
                > 0,
    }))
}

/// 把元数据库降回迁移版本 7 的 schema（见模块说明）。`apply = false` 只探测并返回将要执行的语句，不改库。
/// 调用方负责：服务已停止；嵌入式向量库的正文已补回（见 `oce_app::downgrade`）。
pub async fn downgrade_to_v7(pool: &DbPool, apply: bool) -> OceResult<DowngradeReport> {
    let pg = matches!(pool, DbPool::Postgres(_));
    let probe = match pool {
        DbPool::Sqlite(p) => probe_sqlite(p).await,
        DbPool::Postgres(p) => probe_pg(p).await,
    }
    .map_err(OceError::infra)?
    .ok_or_else(|| {
        OceError::Conflict(
            "数据库里没有迁移记录表 _sqlx_migrations，不是 OCE 的元数据库（检查 DB_URL）"
                .to_owned(),
        )
    })?;
    probe.validate(pg)?;
    let statements = probe.statements(pg);
    let applied = apply && !statements.is_empty();
    if applied {
        match pool {
            DbPool::Sqlite(p) => {
                let mut tx = p.begin().await.map_err(OceError::infra)?;
                for sql in &statements {
                    sqlx::query(sql)
                        .execute(&mut *tx)
                        .await
                        .map_err(OceError::infra)?;
                }
                tx.commit().await.map_err(OceError::infra)?;
            }
            DbPool::Postgres(p) => {
                let mut tx = p.begin().await.map_err(OceError::infra)?;
                for sql in &statements {
                    sqlx::query(sql)
                        .execute(&mut *tx)
                        .await
                        .map_err(OceError::infra)?;
                }
                tx.commit().await.map_err(OceError::infra)?;
            }
        }
    }
    Ok(DowngradeReport {
        dialect: pool.dialect(),
        from_version: probe.max_version(),
        has_chunks: probe.has_chunks,
        statements,
        applied,
    })
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    use sqlx::migrate::Migrator;
    use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};

    use super::*;
    use crate::{connect_and_migrate, migrate};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    /// `pragma_foreign_key_list` 的 (id, seq, table, from, to, on_update, on_delete)。
    type ForeignKey = (i64, i64, String, String, Option<String>, String, String);

    fn temp_dir(tag: &str) -> PathBuf {
        let n = SEQ.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!("oce-db-downgrade-{tag}-{}-{n}", std::process::id()))
    }

    /// 模拟旧二进制的迁移器：把本 crate 里版本 ≤ 7 的 SQLite 迁移文件拷到 `dir` 再按目录加载
    /// （0001–0007 自 `3e2e8da` 起没改过，校验和与旧二进制内嵌的一致）。
    async fn legacy_migrator(dir: &Path) -> Migrator {
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations/sqlite");
        std::fs::create_dir_all(dir).unwrap();
        let mut copied = 0;
        for entry in std::fs::read_dir(&src).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            let Some(version) = name.split('_').next().and_then(|v| v.parse::<i64>().ok()) else {
                continue;
            };
            if version <= LEGACY_SCHEMA_VERSION {
                std::fs::copy(entry.path(), dir.join(&name)).unwrap();
                copied += 1;
            }
        }
        assert_eq!(copied, LEGACY_SCHEMA_VERSION, "0001–0007 都在");
        Migrator::new(dir.to_path_buf()).await.unwrap()
    }

    async fn memory_db() -> (DbPool, SqlitePool) {
        let pool = connect_and_migrate("sqlite+aiosqlite:///:memory:", 1, 0)
            .await
            .unwrap();
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!()
        };
        let sqlite = sqlite.clone();
        (pool, sqlite)
    }

    /// 与 schema 相关的全部信息：每张表的列（`pragma_table_info`）、外键、索引列表与各索引的列，
    /// 显式索引 / 触发器 / 视图的原文（`DROP COLUMN` 只改表定义原文，表定义按 pragma 比较，不比原文空白）。
    async fn schema(pool: &SqlitePool) -> Vec<String> {
        let mut out = Vec::new();
        let objects: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT type, name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite%' ORDER BY type, name",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        for (kind, name, sql) in objects {
            if kind != "table" {
                out.push(format!("{kind} {name} {sql:?}"));
                continue;
            }
            out.push(format!("table {name}"));
            let columns: Vec<(i64, String, String, i64, Option<String>, i64)> =
                sqlx::query_as(&format!(
                    "SELECT cid, name, type, \"notnull\", dflt_value, pk FROM pragma_table_info('{name}') ORDER BY cid"
                ))
                .fetch_all(pool)
                .await
                .unwrap();
            for column in columns {
                out.push(format!("  column {column:?}"));
            }
            let fks: Vec<ForeignKey> = sqlx::query_as(&format!(
                "SELECT id, seq, \"table\", \"from\", \"to\", on_update, on_delete \
                     FROM pragma_foreign_key_list('{name}') ORDER BY id, seq"
            ))
            .fetch_all(pool)
            .await
            .unwrap();
            for fk in fks {
                out.push(format!("  fk {fk:?}"));
            }
            let indexes: Vec<(String, i64, String, i64)> = sqlx::query_as(&format!(
                "SELECT name, \"unique\", origin, partial FROM pragma_index_list('{name}') ORDER BY name"
            ))
            .fetch_all(pool)
            .await
            .unwrap();
            for (index, unique, origin, partial) in indexes {
                out.push(format!("  index {index} {unique} {origin} {partial}"));
                let cols: Vec<(i64, i64, Option<String>)> = sqlx::query_as(&format!(
                    "SELECT seqno, cid, name FROM pragma_index_info('{index}') ORDER BY seqno"
                ))
                .fetch_all(pool)
                .await
                .unwrap();
                for col in cols {
                    out.push(format!("    {col:?}"));
                }
            }
        }
        out
    }

    async fn applied(pool: &SqlitePool) -> Vec<(i64, String, bool, Vec<u8>)> {
        sqlx::query_as(
            "SELECT version, description, success, checksum FROM _sqlx_migrations ORDER BY version",
        )
        .fetch_all(pool)
        .await
        .unwrap()
    }

    async fn count(pool: &SqlitePool, sql: &str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
    }

    /// 完整迁移的库降级后：schema 与只跑 0001–0007 的库逐表、逐索引一致；旧迁移器（旧二进制启动）能跑；
    /// 再用完整迁移器（再次升级）重新应用 0008 并回填 `last_used_at`；数据不丢。预演不改库，重复降级什么都不做。
    #[tokio::test]
    async fn downgrade_matches_legacy_schema_and_round_trips() {
        let dir = temp_dir("legacy");
        let legacy = legacy_migrator(&dir).await;

        let (pool, a) = memory_db().await;
        sqlx::query(
            "INSERT INTO chains (chain_id, created_at, updated_at, last_used_at) \
             VALUES ('c', '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00', '2026-01-02T00:00:00+00:00')",
        )
        .execute(&a)
        .await
        .unwrap();
        sqlx::query("INSERT INTO chain_members (chain_id, blob_name) VALUES ('c', 'b')")
            .execute(&a)
            .await
            .unwrap();
        // 符号回填进度表（运行时 CREATE TABLE IF NOT EXISTS 建的派生表）。
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS symbol_backfill_meta (k TEXT PRIMARY KEY, v TEXT, n BIGINT NOT NULL DEFAULT 0)",
        )
        .execute(&a)
        .await
        .unwrap();
        sqlx::query("INSERT INTO symbol_backfill_meta (k, v, n) VALUES ('done_version', NULL, 3)")
            .execute(&a)
            .await
            .unwrap();
        // 旧二进制在新库上启动失败（问题本身）。
        assert!(legacy.run(&a).await.is_err(), "旧迁移器应拒绝含 0008 的库");

        // 预演：报告四步（删启动时补建的索引、删列、删派生表、删迁移记录），不改库。
        let plan = downgrade_to_v7(&pool, false).await.unwrap();
        assert_eq!(plan.dialect, "sqlite");
        assert_eq!(plan.from_version, Some(8));
        assert_eq!(plan.statements.len(), 4, "{plan:?}");
        assert!(!plan.applied);
        assert_eq!(
            count(
                &a,
                "SELECT COUNT(*) FROM _sqlx_migrations WHERE version = 8"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &a,
                "SELECT COUNT(*) FROM pragma_table_info('chains') WHERE name = 'last_used_at'"
            )
            .await,
            1
        );

        let done = downgrade_to_v7(&pool, true).await.unwrap();
        assert!(done.applied);
        assert_eq!(done.statements, plan.statements);
        // 幂等：再降一次什么都不做。
        let again = downgrade_to_v7(&pool, true).await.unwrap();
        assert_eq!(again.from_version, Some(LEGACY_SCHEMA_VERSION));
        assert!(again.statements.is_empty() && !again.applied, "{again:?}");

        // 只跑 0001–0007 的库。
        let (_pool_b, b) = memory_db_legacy(&legacy).await;
        assert_eq!(schema(&a).await, schema(&b).await);
        assert_eq!(applied(&a).await, applied(&b).await);
        // 旧二进制启动：旧迁移器在降级后的库上通过（不再 VersionMissing、校验和一致）。
        legacy.run(&a).await.unwrap();
        // 数据保留。
        assert_eq!(count(&a, "SELECT COUNT(*) FROM chains").await, 1);
        assert_eq!(count(&a, "SELECT COUNT(*) FROM chain_members").await, 1);

        // 再次升级：0008 重新应用，已有链回填 last_used_at。
        migrate(&pool).await.unwrap();
        assert_eq!(
            count(
                &a,
                "SELECT COUNT(*) FROM _sqlx_migrations WHERE version = 8"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &a,
                "SELECT COUNT(*) FROM chains WHERE last_used_at IS NOT NULL"
            )
            .await,
            1
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    async fn memory_db_legacy(legacy: &Migrator) -> (DbPool, SqlitePool) {
        let pool = crate::connect("sqlite+aiosqlite:///:memory:", 1, 0)
            .await
            .unwrap();
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!()
        };
        let sqlite = sqlite.clone();
        legacy.run(&sqlite).await.unwrap();
        (pool, sqlite)
    }

    /// 库里有比 0008 更新的迁移、或有失败未清理的迁移时拒绝，且不改库；没有迁移表的库（不是 OCE 元数据库）拒绝。
    #[tokio::test]
    async fn downgrade_refuses_unknown_or_dirty_versions() {
        let (pool, a) = memory_db().await;
        sqlx::query(
            "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
             VALUES (9, 'future', 1, x'00', 0)",
        )
        .execute(&a)
        .await
        .unwrap();
        let err = downgrade_to_v7(&pool, true).await.unwrap_err();
        assert!(err.to_string().contains('9'), "{err}");
        assert_eq!(
            count(
                &a,
                "SELECT COUNT(*) FROM pragma_table_info('chains') WHERE name = 'last_used_at'"
            )
            .await,
            1,
            "拒绝时不改库"
        );
        sqlx::query("UPDATE _sqlx_migrations SET version = 0, success = 0 WHERE version = 9")
            .execute(&a)
            .await
            .unwrap();
        assert!(
            downgrade_to_v7(&pool, true).await.is_err(),
            "失败未清理的迁移"
        );
        assert_eq!(
            count(
                &a,
                "SELECT COUNT(*) FROM _sqlx_migrations WHERE version = 8"
            )
            .await,
            1
        );

        let empty = crate::connect("sqlite+aiosqlite:///:memory:", 1, 0)
            .await
            .unwrap();
        assert!(downgrade_to_v7(&empty, false).await.is_err());
    }

    fn file_url(path: &Path) -> String {
        format!("sqlite+aiosqlite:///{}", path.display())
    }

    /// 配错到别的使用 SQLx 的项目（恰好也有 0008、有同名表列）：版本集合或 checksum 对不上就拒绝，一个字节都不改。
    #[tokio::test]
    async fn downgrade_refuses_foreign_sqlx_database() {
        let dir = temp_dir("foreign");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("other.db");
        {
            let pool = SqlitePool::connect(&format!("sqlite://{}?mode=rwc", path.display()))
                .await
                .unwrap();
            sqlx::raw_sql(
                "CREATE TABLE _sqlx_migrations (version BIGINT PRIMARY KEY, description TEXT NOT NULL, \
                 installed_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, success BOOLEAN NOT NULL, \
                 checksum BLOB NOT NULL, execution_time BIGINT NOT NULL);\
                 CREATE TABLE chains (chain_id TEXT, last_used_at TEXT);",
            )
            .execute(&pool)
            .await
            .unwrap();
            for v in 1..=8 {
                sqlx::query(
                    "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
                     VALUES (?, 'x', 1, x'0102', 0)",
                )
                .bind(v)
                .execute(&pool)
                .await
                .unwrap();
            }
            pool.close().await;
        }
        let before = std::fs::read(&path).unwrap();
        let url = file_url(&path);
        for apply in [false, true] {
            let pool = crate::connect_for_downgrade(&url, apply).await.unwrap();
            let err = downgrade_to_v7(&pool, apply).await.unwrap_err();
            assert!(err.to_string().contains("checksum"), "{err}");
            pool.close().await;
        }
        assert_eq!(std::fs::read(&path).unwrap(), before, "拒绝时不改库");

        // 版本集合对不上（缺 0003）同样拒绝，哪怕 checksum 都对得上。
        let (mem, a) = memory_db().await;
        sqlx::query("DELETE FROM _sqlx_migrations WHERE version = 3")
            .execute(&a)
            .await
            .unwrap();
        let err = downgrade_to_v7(&mem, true).await.unwrap_err();
        assert!(err.to_string().contains("版本集合"), "{err}");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 预演：只读连接，不创建文件、不改日志模式（回滚日志模式的库不会被切成 WAL）、库字节不变；
    /// 文件不存在时报错且不创建；`apply` 才写，并且仍不切日志模式。
    #[tokio::test]
    async fn downgrade_preview_is_read_only_and_keeps_journal_mode() {
        let dir = temp_dir("readonly");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("oce.db");
        let url = file_url(&path);
        assert!(crate::connect_for_downgrade(&url, false).await.is_err());
        assert!(!path.exists(), "不创建文件");
        {
            let options = SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Delete);
            let pool = SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(options)
                .await
                .unwrap();
            migrate(&DbPool::Sqlite(pool.clone())).await.unwrap();
            pool.close().await;
        }
        let header = |p: &Path| std::fs::read(p).unwrap()[18];
        assert_eq!(header(&path), 1, "回滚日志模式");
        let before = std::fs::read(&path).unwrap();
        let pool = crate::connect_for_downgrade(&url, false).await.unwrap();
        let plan = downgrade_to_v7(&pool, true).await;
        // 只读连接上即便误传 apply 也写不进去。
        assert!(plan.is_err(), "只读连接不能写");
        let plan = downgrade_to_v7(&pool, false).await.unwrap();
        assert_eq!(plan.statements.len(), 2, "{plan:?}");
        assert!(!plan.has_chunks);
        pool.close().await;
        assert_eq!(std::fs::read(&path).unwrap(), before, "预演不改库");
        assert!(!dir.join("oce.db-wal").exists());

        let pool = crate::connect_for_downgrade(&url, true).await.unwrap();
        let done = downgrade_to_v7(&pool, true).await.unwrap();
        assert!(done.applied);
        pool.close().await;
        assert_eq!(header(&path), 1, "apply 也不切日志模式");
        let _ = std::fs::remove_dir_all(dir);
    }
}
