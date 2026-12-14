//! 链最后使用时间的仓储测试（SQLite 临时文件库）。

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use oce_core::chunk::sha256_hex;
use oce_core::ports::UnitOfWorkFactory;
use oce_db::DbPool;

use super::*;

static SEQ: AtomicU64 = AtomicU64::new(0);

async fn sqlite_pool() -> DbPool {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let path =
        std::env::temp_dir().join(format!("oce-store-gc-test-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite+aiosqlite:///{}", path.display());
    oce_db::connect_and_migrate(&url, 4, 0).await.unwrap()
}

fn bname(i: usize) -> String {
    sha256_hex(format!("gc-blob-{i}").as_bytes())
}

fn days_ago(days: i64) -> DateTime<Utc> {
    Utc::now() - ChronoDuration::days(days)
}

/// 把链的同步与使用时间都改到 `at`（模拟很久没用的链）；`last_used_at = None` 模拟迁移前 / 未写该列的行。
async fn backdate_chain(
    pool: &DbPool,
    chain_id: &str,
    at: DateTime<Utc>,
    used: Option<DateTime<Utc>>,
) {
    let DbPool::Sqlite(sp) = pool else {
        unreachable!()
    };
    sqlx::query("UPDATE chains SET updated_at = ?, last_used_at = ? WHERE chain_id = ?")
        .bind(at)
        .bind(used)
        .bind(chain_id)
        .execute(sp)
        .await
        .unwrap();
}

fn set(names: &[String]) -> BTreeSet<String> {
    names.iter().cloned().collect()
}

/// 只检索、不同步的链：`updated_at` 很旧，但 `last_used_at` 在 TTL 内就不过期；`last_used_at` 为空时按 `updated_at`。
#[tokio::test]
async fn chain_last_used_keeps_retrieval_only_chain_alive() {
    let pool = sqlite_pool().await;
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let uow = factory.begin().await.unwrap();
    let used = uow.chains().create(&[bname(1)]).await.unwrap();
    let legacy = uow.chains().create(&[bname(2)]).await.unwrap();
    uow.commit().await.unwrap();

    // 新建的链 last_used_at = created_at = updated_at。
    let uow = factory.begin_read().await.unwrap();
    let summaries = uow.chains().list_summaries().await.unwrap();
    assert_eq!(summaries.len(), 2);
    for s in &summaries {
        assert_eq!(s.last_used_at, s.updated_at);
        assert_eq!(s.total_blobs, 1);
        assert_eq!(s.version, 1);
    }
    drop(uow);

    backdate_chain(&pool, &used.chain_id, days_ago(40), Some(days_ago(40))).await;
    backdate_chain(&pool, &legacy.chain_id, days_ago(40), None).await;
    let uow = factory.begin().await.unwrap();
    assert_eq!(
        set(&uow.chains().find_expired(30).await.unwrap()),
        set(&[used.chain_id.clone(), legacy.chain_id.clone()])
    );
    uow.chains().touch_last_used(&used.chain_id).await.unwrap();
    assert_eq!(
        uow.chains().find_expired(30).await.unwrap(),
        vec![legacy.chain_id.clone()],
        "检索使用过的链在 TTL 内不过期"
    );
    let summaries = uow.chains().list_summaries().await.unwrap();
    let s = summaries
        .iter()
        .find(|s| s.chain_id == used.chain_id)
        .unwrap();
    assert!(s.last_used_at > s.updated_at);
    assert_eq!(s.last_active_at(), s.last_used_at);
    let l = summaries
        .iter()
        .find(|s| s.chain_id == legacy.chain_id)
        .unwrap();
    assert_eq!(l.last_used_at, l.updated_at, "空列按 updated_at 回落");
    uow.commit().await.unwrap();
}
