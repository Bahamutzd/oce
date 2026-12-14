//! 双方言连接抽象。
//!
//! 仓储方法的 SQL 只写一份：用 `on!` 宏把同一段函数体分别针对 SQLite / PostgreSQL 展开，
//! 占位符差异（`?` / `$n`）由 `sqlx::QueryBuilder` 自动处理，因此这里没有手写的占位符转换。

use std::sync::Arc;

use oce_core::OceError;
use oce_db::{DbPool, MAX_BIND_PARAMS};
use sqlx::{PgConnection, Postgres, SqliteConnection, SqlitePool, Transaction};
use tokio::sync::Mutex;

/// 借用的连接（事务内或池连接），按方言分派。
pub(crate) enum Conn<'a> {
    Sqlite(&'a mut SqliteConnection),
    Pg(&'a mut PgConnection),
}

/// `IN (...)` 列表的分批大小：给同一条语句里的其它绑定参数留出余量。
pub(crate) const IN_BATCH: usize = MAX_BIND_PARAMS - 100;

/// 多行 INSERT 每批行数（`columns` = 每行绑定参数个数）。
///
/// 这类 `push_values` 语句的 SQL 文本随实际行数变化，按连接的 prepared-statement 缓存
/// （sqlx 默认每连接 100 条）会留下大量不同形状、最大约 3 万绑定参数的语句。
/// 因此所有 `push_values` 的执行处都用 `.persistent(false)`：不进缓存、用完即释放；
/// 固定 SQL 与 SELECT 仍走默认缓存。cc-switch 实测建索引后 RSS 约少 30 MB，耗时无差异。
pub(crate) fn rows_per_batch(columns: usize) -> usize {
    (MAX_BIND_PARAMS / columns.max(1)).max(1)
}

pub(crate) fn db_err(err: sqlx::Error) -> OceError {
    OceError::infra(err)
}

/// 针对当前方言展开同一段 sqlx 代码。`$db` 是展开处可用的方言类型别名（`Sqlite` / `Postgres`），
/// `$c` 是 `&mut` 具体连接。函数体必须返回 `Result<_, sqlx::Error>`。
macro_rules! on {
    ($conn:expr, |$c:ident, $db:ident| $body:block) => {{
        let r: ::std::result::Result<_, ::sqlx::Error> = match &mut *$conn {
            $crate::conn::Conn::Sqlite(inner) => {
                #[allow(dead_code)]
                type $db = ::sqlx::Sqlite;
                let $c: &mut ::sqlx::SqliteConnection = &mut **inner;
                async { $body }.await
            }
            $crate::conn::Conn::Pg(inner) => {
                #[allow(dead_code)]
                type $db = ::sqlx::Postgres;
                let $c: &mut ::sqlx::PgConnection = &mut **inner;
                async { $body }.await
            }
        };
        r.map_err($crate::conn::db_err)
    }};
}
pub(crate) use on;

/// PostgreSQL：在当前事务里按主键顺序 `FOR UPDATE` 锁住 `table` 里 `key IN keys` 的行（不存在的键忽略）；
/// SQLite 无操作（写事务以 `BEGIN IMMEDIATE` 开启，整库只有一个写者）。
///
/// 用于「先锁候选行、再用新语句复核」：读已提交下，单条 `... NOT EXISTS (...) FOR UPDATE` 等到行锁后只按新行版本
/// 重算本表的条件，关联表仍用语句开始时的旧快照；先单独加锁、再开新语句复核，就能看到锁释放前提交的关联行。
/// 各写入方按同一顺序（主键升序）加锁，避免交错死锁。`keys` 必须已去重、不超过 [`IN_BATCH`]。
pub(crate) async fn pg_lock_rows(
    conn: &mut Conn<'_>,
    table: &str,
    key: &str,
    keys: &[String],
) -> Result<(), OceError> {
    let Conn::Pg(c) = conn else {
        return Ok(());
    };
    if keys.is_empty() {
        return Ok(());
    }
    let mut sorted: Vec<&String> = keys.iter().collect();
    sorted.sort_unstable();
    let mut qb = sqlx::QueryBuilder::<Postgres>::new(format!(
        "SELECT {key} FROM {table} WHERE {key} IN ("
    ));
    let mut list = qb.separated(", ");
    for k in &sorted {
        list.push_bind(k.as_str());
    }
    qb.push(format!(") ORDER BY {key} FOR UPDATE"));
    qb.build()
        .persistent(false)
        .fetch_all(&mut **c)
        .await
        .map_err(db_err)?;
    Ok(())
}

/// SQLite：让这条连接把页缓存还给分配器（`PRAGMA shrink_memory`）；其它方言无操作。
/// 每条池连接默认带约 2 MB 页缓存，大范围读（标识符签名、整库同步）之后不释放就是常驻内存。
pub(crate) async fn shrink(conn: &mut Conn<'_>) {
    if let Conn::Sqlite(c) = conn {
        let _ = sqlx::query("PRAGMA shrink_memory").execute(&mut **c).await;
    }
}

/// 对池里当前空闲的每条 SQLite 连接做一次 [`shrink`]（同步结束后调用）。
pub(crate) async fn shrink_idle(pool: &DbPool) {
    let DbPool::Sqlite(pool) = pool else { return };
    let mut held = Vec::new();
    for _ in 0..pool.options().get_max_connections() {
        match pool.try_acquire() {
            Some(conn) => held.push(conn),
            None => break,
        }
    }
    for conn in &mut held {
        let _ = sqlx::query("PRAGMA shrink_memory")
            .execute(&mut **conn)
            .await;
    }
}

/// 只读连接的页缓存预算：SQLite 默认值（2000 KiB）。写事务开始时 [`begin`] 把连接设成 16MB，
/// 写入静默后 [`release_idle`] 把空闲连接恢复成这个值，后续借到这条连接的只读查询不会再把页缓存涨回 16MB。
const SQLITE_READ_CACHE_PRAGMA: &str = "PRAGMA cache_size = -2000";

/// 写入静默后释放元数据库连接缓存：对池里当前空闲的每条连接恢复只读页缓存预算并 `shrink_memory`
/// （页缓存归还分配器）。忙连接不抢，留到下一次。返回处理的连接数。不改变任何数据与查询结果。
///
/// sqlx 自己会关闭空闲超过 10 分钟、或存活超过 30 分钟的连接，但这期间（以及一直被零星查询使用的连接）
/// 写事务留下的最多 16MB 页缓存会一直常驻；这里在写入静默后尽早还回去。
pub(crate) async fn release_idle(pool: &SqlitePool) -> usize {
    let mut held = Vec::new();
    for _ in 0..pool.size() {
        match pool.try_acquire() {
            Some(conn) => held.push(conn),
            None => break,
        }
    }
    for conn in &mut held {
        let _ = sqlx::query(SQLITE_READ_CACHE_PRAGMA)
            .execute(&mut **conn)
            .await;
        let _ = sqlx::query("PRAGMA shrink_memory")
            .execute(&mut **conn)
            .await;
    }
    held.len()
}

/// 事务（按方言）。
pub(crate) enum Tx {
    Sqlite(Transaction<'static, sqlx::Sqlite>),
    Pg(Transaction<'static, Postgres>),
}

impl Tx {
    pub(crate) fn conn(&mut self) -> Conn<'_> {
        match self {
            Tx::Sqlite(tx) => Conn::Sqlite(tx),
            Tx::Pg(tx) => Conn::Pg(tx),
        }
    }
}

/// 一个事务，被三个仓储视图共享。`None` 表示已提交/回滚。
pub(crate) struct Shared {
    pub(crate) tx: Mutex<Option<Tx>>,
}

/// 取得共享事务的连接：`acquire!(self.shared, conn)`。
macro_rules! acquire {
    ($shared:expr, $conn:ident) => {
        let mut guard = $shared.tx.lock().await;
        let tx = guard
            .as_mut()
            .ok_or_else(|| ::oce_core::OceError::infra("transaction already finished"))?;
        let mut $conn = tx.conn();
    };
}
pub(crate) use acquire;

/// 从池里借一条连接并执行（事务外只读查询用）。
macro_rules! with_pool_conn {
    ($pool:expr, $conn:ident, $body:block) => {{
        match $pool {
            ::oce_db::DbPool::Sqlite(pool) => {
                let mut pooled = pool.acquire().await.map_err($crate::conn::db_err)?;
                let mut $conn = $crate::conn::Conn::Sqlite(&mut *pooled);
                $body
            }
            ::oce_db::DbPool::Postgres(pool) => {
                let mut pooled = pool.acquire().await.map_err($crate::conn::db_err)?;
                let mut $conn = $crate::conn::Conn::Pg(&mut *pooled);
                $body
            }
        }
    }};
}
pub(crate) use with_pool_conn;

/// 写事务连接的 SQLite 调优（均为连接级设置，不改变持久性：`synchronous=NORMAL` 与 WAL 保持不变）。
/// 池在 `oce-db` 里建，这里每次开事务时补设一次（几条 PRAGMA，微秒级）：
/// - `wal_autocheckpoint`：默认 1000 页（4MB）就在提交线程里做一次带 fsync 的 checkpoint，
///   索引写入（symbol_occurrences 有 3 个索引）几乎每两批就触发一次，实测 `COMMIT` 占 chunk_write 的 70%。
///   常规的 checkpoint 改由 [`WalCheckpointer`] 在提交之后另起连接做（PASSIVE，不挡写者），
///   这里只留一个很大的兜底阈值（5 万页 ≈ 200MB）：后台 checkpoint 被长读事务挡住时 WAL 仍有上界。
/// - `cache_size`（16MB）减少大索引的页换入换出。它是「每个写过的池连接」各自一份且不会归还（池默认 5 条连接），
///   原先的 64MB 乘连接数是纯 RSS 开销：openidea 实测降到 16MB 后建索引耗时不变（130s），索引期 RSS 低 20–27MB；
///   只读连接（含 `begin_read`）不设置，保持 SQLite 默认小缓存。`temp_store=MEMORY` 避免排序/索引临时文件。
const SQLITE_WRITE_PRAGMAS: [&str; 3] = [
    "PRAGMA wal_autocheckpoint = 50000",
    "PRAGMA cache_size = -16384",
    "PRAGMA temp_store = MEMORY",
];

/// 开始事务。SQLite 用 `BEGIN IMMEDIATE`：先拿写锁，避免「先读后写」升级时
/// 因快照过期立即报 SQLITE_BUSY_SNAPSHOT；多个写事务靠 busy_timeout 排队。
pub(crate) async fn begin(pool: &DbPool) -> Result<Tx, OceError> {
    match pool {
        DbPool::Sqlite(pool) => {
            let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(db_err)?;
            {
                let mut conn = Conn::Sqlite(&mut tx);
                on!(&mut conn, |c, Db| {
                    for pragma in SQLITE_WRITE_PRAGMAS {
                        sqlx::query(pragma).execute(&mut *c).await?;
                    }
                    Ok::<_, sqlx::Error>(())
                })?;
            }
            Ok(Tx::Sqlite(tx))
        }
        DbPool::Postgres(pool) => Ok(Tx::Pg(pool.begin().await.map_err(db_err)?)),
    }
}

/// 开始只读事务：SQLite 用延迟 `BEGIN`（首次读才取 WAL 读快照，不占写锁，也不与写事务排队）；
/// PostgreSQL 用 `REPEATABLE READ READ ONLY`，保证多次读取同一快照。不设写调优 PRAGMA，也就不会
/// 把只读连接的页缓存放大。
pub(crate) async fn begin_read(pool: &DbPool) -> Result<Tx, OceError> {
    match pool {
        DbPool::Sqlite(pool) => Ok(Tx::Sqlite(pool.begin_with("BEGIN").await.map_err(db_err)?)),
        DbPool::Postgres(pool) => Ok(Tx::Pg(
            pool.begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .await
                .map_err(db_err)?,
        )),
    }
}

/// 把一个值序列按 `size` 分批（至少一批以内的元素；空输入无批次）。
pub(crate) fn batches<T>(items: &[T], size: usize) -> impl Iterator<Item = &[T]> {
    items.chunks(size.max(1))
}

/// 去重并保持首次出现顺序。
pub(crate) fn dedup_names(names: &[String]) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    names
        .iter()
        .filter(|n| seen.insert(n.as_str()))
        .cloned()
        .collect()
}

/// 向 QueryBuilder 追加 `(?, ?, ...)` 形式的 IN 列表。
pub(crate) fn push_in_list<'a, DB>(qb: &mut sqlx::QueryBuilder<'a, DB>, items: &'a [String])
where
    DB: sqlx::Database,
    &'a str: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
{
    qb.push("(");
    let mut sep = qb.separated(", ");
    for item in items {
        sep.push_bind(item.as_str());
    }
    sep.push_unseparated(")");
}

/// 库里的整数列在领域层是 u32 的场景：负值/溢出收敛为 0，不让脏数据 panic。
pub(crate) fn to_u32(value: i64) -> u32 {
    u32::try_from(value).unwrap_or(0)
}

/// 构造带绑定参数的 QueryBuilder：SQL 文本里用 `{}` 当占位符，按顺序绑定实参，
/// 方言相关的 `?` / `$n` 由 QueryBuilder 生成。
macro_rules! qb {
    ($db:ty; $sql:expr; $($arg:expr),* $(,)?) => {{
        let mut parts = $sql.split("{}");
        let mut builder = ::sqlx::QueryBuilder::<$db>::new(parts.next().unwrap_or(""));
        $(
            builder.push_bind($arg);
            builder.push(parts.next().unwrap_or(""));
        )*
        builder
    }};
}
pub(crate) use qb;

/// 后台 WAL checkpoint：把 checkpoint（写回主库文件并 fsync）移出提交路径。
///
/// 大库建索引时，提交线程里的自动 checkpoint 占 `COMMIT` 耗时的约 2/3（openidea 实测每次提交 ~130ms → ~50ms），
/// 而写者一直持有写锁，等于所有写入都在等磁盘。`PASSIVE` checkpoint 不阻塞写者和读者，
/// 所以每隔若干次提交在**另一条池连接**上异步做一次。持久性不变：`synchronous=NORMAL` 下提交本来就不 fsync WAL，
/// 数据在 checkpoint 完成前靠 WAL 保护，崩溃恢复与原来一致。
/// 同一时刻只跑一个 checkpoint；失败只记日志（下次提交再试，WAL 有 `wal_autocheckpoint` 兜底）。
///
/// 同时负责「写入静默后释放连接缓存」（见 [`release_idle`]）：每次写提交后若还没有排队的释放任务就排一个，
/// 任务等到一个完整周期（`oce_alloc::sqlite_idle_release`，默认 30 秒）里没有新提交、且池里此刻没有连接在用，
/// 才释放一次；之后再有写提交会重新排队。
#[derive(Default)]
pub(crate) struct WalCheckpointer {
    commits: Arc<std::sync::atomic::AtomicU64>,
    running: Arc<std::sync::atomic::AtomicBool>,
    /// 后台 checkpoint 执行完成（无论成败）的次数，供测试独立观察后台任务确实跑过。
    completed: Arc<std::sync::atomic::AtomicU64>,
    /// 是否已排队一个「写入静默后释放连接缓存」的任务。
    release_pending: Arc<std::sync::atomic::AtomicBool>,
    /// 空闲释放执行完成的次数（测试观察用）。
    released: Arc<std::sync::atomic::AtomicU64>,
    /// 测试用：覆盖释放周期（`None` 用进程级配置 `oce_alloc::sqlite_idle_release`）。
    idle_period: Option<std::time::Duration>,
}

/// 每多少次写提交触发一次后台 checkpoint（约 8 批 × 数 MB 脏页，A/B 中 4 与 8 相当）。
const CHECKPOINT_EVERY_COMMITS: u64 = 8;

impl WalCheckpointer {
    #[cfg(test)]
    pub(crate) fn completed(&self) -> u64 {
        self.completed.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn idle_releases(&self) -> u64 {
        self.released.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// 在一次成功的写提交之后调用；非 SQLite、单连接（内存库）池不做。
    pub(crate) fn after_commit(&self, pool: &DbPool) {
        use std::sync::atomic::Ordering::{AcqRel, Relaxed, Release};
        let DbPool::Sqlite(pool) = pool else { return };
        // 内存库只有一条连接，后台任务会和调用方抢它。
        if pool.options().get_max_connections() <= 1 {
            return;
        }
        let n = self.commits.fetch_add(1, Relaxed) + 1;
        self.schedule_idle_release(pool);
        if n % CHECKPOINT_EVERY_COMMITS != 0 || self.running.swap(true, AcqRel) {
            return;
        }
        let pool = pool.clone();
        let running = self.running.clone();
        let completed = self.completed.clone();
        tokio::spawn(async move {
            if let Err(e) = sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
                .execute(&pool)
                .await
            {
                tracing::debug!(error = %e, "后台 WAL checkpoint 失败");
            }
            completed.fetch_add(1, Relaxed);
            running.store(false, Release);
        });
    }

    fn schedule_idle_release(&self, pool: &SqlitePool) {
        use std::sync::atomic::Ordering::{AcqRel, Relaxed, Release};
        let Some(period) = self.idle_period.or_else(oce_alloc::sqlite_idle_release) else {
            return;
        };
        if self.release_pending.swap(true, AcqRel) {
            return;
        }
        let pool = pool.clone();
        let commits = self.commits.clone();
        let pending = self.release_pending.clone();
        let released = self.released.clone();
        tokio::spawn(async move {
            let mut seen = commits.load(Relaxed);
            loop {
                tokio::time::sleep(period).await;
                if pool.is_closed() {
                    pending.store(false, Release);
                    return;
                }
                let now = commits.load(Relaxed);
                // 这个周期里有新提交，或此刻还有连接在用（查询正在进行）：再等一个周期，热查询期间不动。
                if now != seen || pool.num_idle() < pool.size() as usize {
                    seen = now;
                    continue;
                }
                break;
            }
            // 先清标记再释放：释放期间到来的提交会重新排队一轮，不会漏。
            pending.store(false, Release);
            let n = release_idle(&pool).await;
            if n > 0 {
                // 归还的页缓存回到 glibc 后仍计入 RSS：请后台整理任务择机还给系统（有防抖）。
                oce_alloc::request_trim();
            }
            released.fetch_add(1, Relaxed);
            tracing::debug!(connections = n, "元数据库写入静默，已释放连接页缓存");
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use super::*;

    static SEQ: AtomicU64 = AtomicU64::new(0);

    async fn file_pool() -> DbPool {
        let n = SEQ.fetch_add(1, Ordering::SeqCst);
        let path =
            std::env::temp_dir().join(format!("oce-store-conn-test-{}-{n}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let url = format!("sqlite+aiosqlite:///{}", path.display());
        oce_db::connect_and_migrate(&url, 4, 0).await.unwrap()
    }

    /// 用写事务（16MB 预算）写一张探测表，让写连接的页缓存涨上来。
    async fn write_probe(pool: &DbPool, rows: usize) {
        let mut tx = begin(pool).await.unwrap();
        let Tx::Sqlite(t) = &mut tx else {
            unreachable!()
        };
        sqlx::query("CREATE TABLE IF NOT EXISTS probe (x BLOB)")
            .execute(&mut **t)
            .await
            .unwrap();
        for _ in 0..rows {
            sqlx::query("INSERT INTO probe VALUES (randomblob(4000))")
                .execute(&mut **t)
                .await
                .unwrap();
        }
        let Tx::Sqlite(t) = tx else { unreachable!() };
        t.commit().await.unwrap();
    }

    async fn wait_all_idle(pool: &SqlitePool) {
        for _ in 0..200 {
            if pool.num_idle() >= pool.size() as usize {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("连接没有全部回到空闲队列");
    }

    /// release_idle：空闲连接的页缓存预算恢复成只读默认值，数据与查询结果不变。
    #[tokio::test]
    async fn release_idle_restores_read_budget_and_keeps_data() {
        let pool = file_pool().await;
        let DbPool::Sqlite(sp) = &pool else {
            unreachable!()
        };
        write_probe(&pool, 300).await;
        // sqlx 归还连接是异步的：等写事务的连接回到空闲队列（后台释放任务也是等到池里全部空闲才动手）。
        wait_all_idle(sp).await;
        let n = release_idle(sp).await;
        assert!(n >= 1, "至少有一条空闲连接被处理");
        // 同时借出池里全部连接，逐条确认预算已恢复（新开的连接本来就是默认值）。
        let mut held = Vec::new();
        for _ in 0..sp.size() {
            held.push(sp.acquire().await.unwrap());
        }
        for conn in &mut held {
            let size: i64 = sqlx::query_scalar("PRAGMA cache_size")
                .fetch_one(&mut **conn)
                .await
                .unwrap();
            assert_eq!(size, -2000);
        }
        drop(held);
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM probe")
            .fetch_one(sp)
            .await
            .unwrap();
        assert_eq!(count, 300);
        // 写事务照常把预算设回 16MB。
        let mut tx = begin(&pool).await.unwrap();
        let Tx::Sqlite(t) = &mut tx else {
            unreachable!()
        };
        let size: i64 = sqlx::query_scalar("PRAGMA cache_size")
            .fetch_one(&mut **t)
            .await
            .unwrap();
        assert_eq!(size, -16384);
    }

    /// 写提交后排队的释放任务：连续提交期间不释放，静默一个周期后释放一次；之后的提交重新排队。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn idle_release_waits_for_write_quiet() {
        let pool = file_pool().await;
        let cp = WalCheckpointer {
            idle_period: Some(Duration::from_millis(300)),
            ..Default::default()
        };
        for _ in 0..12 {
            write_probe(&pool, 5).await;
            cp.after_commit(&pool);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(cp.idle_releases(), 0, "持续写入期间不释放");
        let wait = |want: u64| {
            let cp = &cp;
            async move {
                for _ in 0..100 {
                    if cp.idle_releases() >= want {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                cp.idle_releases()
            }
        };
        assert_eq!(wait(1).await, 1, "静默一个周期后释放一次");
        assert!(!cp.release_pending.load(Ordering::SeqCst));
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(cp.idle_releases(), 1, "没有新写入就不重复释放");
        write_probe(&pool, 5).await;
        cp.after_commit(&pool);
        assert_eq!(wait(2).await, 2, "新的写入之后再释放一次");
    }
}
