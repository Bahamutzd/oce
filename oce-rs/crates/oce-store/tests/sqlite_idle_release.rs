//! 元数据库写入静默后释放连接页缓存：用进程级 `sqlite3_memory_used` 测出释放前后的变化。
//!
//! 单独一个测试二进制、只有这一个用例：`sqlite3_memory_used` 是进程级计数，和别的测试并行会互相干扰；
//! 也只有独立进程才能放心地把释放周期调短（`oce_alloc::set_sqlite_idle_release` 是进程级配置）。
//!
//! 场景与生产一致：建索引的写事务把连接的页缓存预算设成 16MB；sqlx 池按先进先出轮换空闲连接，
//! 写事务之间别的连接提交过就会让本连接的缓存在下个事务开始时作废，所以写入本身留下的缓存不多；
//! 真正常驻的是之后的读查询——它们借到这些 16MB 预算的连接，把读过的页一直留在缓存里。

use std::time::Duration;

use oce_core::chunk::Chunk;
use oce_core::ports::UnitOfWorkFactory;
use oce_db::DbPool;
use oce_store::SqlUnitOfWorkFactory;

fn used() -> i64 {
    oce_alloc::sqlite_memory().used_bytes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_db_releases_page_cache_after_write_quiet() {
    // 周期取 2 秒：写入与随后几次全表读远短于它，测量「释放前」时后台任务还不会动手。
    oce_alloc::set_sqlite_idle_release(Some(Duration::from_secs(2)));
    let path =
        std::env::temp_dir().join(format!("oce-store-idle-release-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite+aiosqlite:///{}", path.display());
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    let DbPool::Sqlite(sp) = &pool else {
        unreachable!()
    };
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let base = used();
    // 30 个写事务 × 100 个 4 KiB 正文的 chunk ≈ 12 MiB。
    let body = "y".repeat(4096);
    for batch in 0..30 {
        let chunks: Vec<Chunk> = (0..100)
            .map(|i| Chunk::new("", format!("{batch}-{i} {body}"), 1, 1, None).unwrap())
            .collect();
        let uow = factory.begin().await.unwrap();
        uow.chunks().save_many(&chunks).await.unwrap();
        uow.commit().await.unwrap();
    }
    // 写入结束后的读查询：池轮换借出各条连接，写过的连接按 16MB 预算把读到的页留在缓存里。
    let mut total = 0i64;
    for _ in 0..6 {
        total = sqlx::query_scalar("SELECT SUM(LENGTH(content)) FROM chunks")
            .fetch_one(sp)
            .await
            .unwrap();
    }
    assert!(total >= 3000 * 4096);
    let filled = used();
    let grown = filled - base;
    println!("SQLite 内存：基线 {base}，写入与读取后 {filled}（+{grown}）");
    assert!(
        grown >= 4 << 20,
        "写入与读取后页缓存应明显增长：{base} -> {filled}"
    );

    // 静默一个周期、池里没有连接在用时释放；最多等 20 秒。
    let mut now = filled;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        now = used();
        if filled - now >= grown / 2 {
            break;
        }
    }
    println!("SQLite 内存：写入静默释放后 {now}（-{}）", filled - now);
    assert!(
        filled - now >= grown / 2,
        "写入静默后应归还至少一半新增的 SQLite 内存：{filled} -> {now}"
    );

    // 数据不变；释放后各连接回到只读预算，同样的读查询不再把缓存涨回 16MB 量级。
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM chunks")
        .fetch_one(sp)
        .await
        .unwrap();
    assert_eq!(count, 3000);
    for _ in 0..6 {
        let again: i64 = sqlx::query_scalar("SELECT SUM(LENGTH(content)) FROM chunks")
            .fetch_one(sp)
            .await
            .unwrap();
        assert_eq!(again, total);
    }
    let reread = used();
    println!("SQLite 内存：释放后再做同样的读取 {reread}");
    assert!(
        reread - base < grown / 2,
        "只读预算下读缓存应明显小于释放前：{reread} vs 释放前 {filled}"
    );
    drop(pool);
    let _ = std::fs::remove_file(&path);
}
