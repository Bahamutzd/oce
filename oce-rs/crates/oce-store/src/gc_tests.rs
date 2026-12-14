//! 安全 GC 的仓储测试：链最后使用时间、存活链保护、复核删除、按链删除的引用判定（SQLite 临时文件库）。

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use oce_core::blob::Blob;
use oce_core::chunk::{Chunk, ChunkRef, sha256_hex};
use oce_core::ports::{UnitOfWork, UnitOfWorkFactory};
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

/// 每个 blob 带一个独有 chunk（`chunk_links` 计数用），`last_seen` 为给定时间。
async fn save_blobs(uow: &dyn UnitOfWork, items: &[(usize, DateTime<Utc>)]) {
    let mut chunks = Vec::new();
    let mut blobs = Vec::new();
    for (i, seen) in items {
        let c = Chunk::new("", format!("content of {i}"), 1, 1, None).unwrap();
        let mut b = Blob::new(bname(*i), format!("f{i}.py")).unwrap();
        b.add_chunk(ChunkRef::new(c.content_hash.clone(), 1, 1).unwrap());
        b.last_seen = *seen;
        chunks.push(c);
        blobs.push(b);
    }
    uow.chunks().save_many(&chunks).await.unwrap();
    uow.blobs().save_many(&blobs).await.unwrap();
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

    // 条件删除：仍过期的删，刚用过的不删。
    let cutoff = days_ago(30);
    assert!(
        !uow.chains()
            .delete_if_expired(&used.chain_id, cutoff)
            .await
            .unwrap()
    );
    assert!(
        uow.chains()
            .delete_if_expired(&legacy.chain_id, cutoff)
            .await
            .unwrap()
    );
    assert!(!uow.chains().exists(&legacy.chain_id).await.unwrap());
    assert!(
        uow.chains()
            .get_members(&legacy.chain_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(uow.chains().exists(&used.chain_id).await.unwrap());
    uow.commit().await.unwrap();
}

/// GC 候选只含「过期且不被任何存活链引用」的 blob；分页游标每行只返回一次；复核删除不删被引用 / 新近的 blob。
#[tokio::test]
async fn gc_candidates_skip_blobs_of_live_chains() {
    let pool = sqlite_pool().await;
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let uow = factory.begin().await.unwrap();
    let old = days_ago(40);
    save_blobs(
        &*uow,
        &[(1, old), (2, old), (3, old), (4, old), (5, Utc::now())],
    )
    .await;
    // A 存活（成员 1、2）；B 过期（成员 2、3，2 与 A 共享）；4 不属于任何链；5 新近上传。
    let a = uow.chains().create(&[bname(1), bname(2)]).await.unwrap();
    let b = uow.chains().create(&[bname(2), bname(3)]).await.unwrap();
    uow.commit().await.unwrap();
    backdate_chain(&pool, &b.chain_id, old, Some(old)).await;

    let cutoff = days_ago(30);
    let uow = factory.begin_read().await.unwrap();
    let all = uow
        .blobs()
        .find_unreferenced_expired(cutoff, None, 100)
        .await
        .unwrap();
    let mut expected = vec![bname(3), bname(4)];
    expected.sort();
    assert_eq!(
        all, expected,
        "过期链 B 尚未删除时它独有的 blob 也算候选（dry_run 与实删一致）"
    );
    let first = uow
        .blobs()
        .find_unreferenced_expired(cutoff, None, 1)
        .await
        .unwrap();
    assert_eq!(first, expected[..1]);
    let second = uow
        .blobs()
        .find_unreferenced_expired(cutoff, Some(&first[0]), 1)
        .await
        .unwrap();
    assert_eq!(second, expected[1..]);
    assert!(
        uow.blobs()
            .find_unreferenced_expired(cutoff, Some(&second[0]), 1)
            .await
            .unwrap()
            .is_empty()
    );
    drop(uow);

    // 复核删除：B 还在时 3 仍被引用（复核看任何链，不论是否过期），删不掉；B 删掉后才删。
    let uow = factory.begin().await.unwrap();
    let names = vec![bname(1), bname(3), bname(4), bname(5)];
    let deleted = uow
        .blobs()
        .delete_unreferenced(&names, Some(cutoff))
        .await
        .unwrap();
    assert_eq!(deleted.blob_names, vec![bname(4)]);
    assert_eq!(deleted.chunk_links, 1);
    assert!(
        uow.chains()
            .delete_if_expired(&b.chain_id, cutoff)
            .await
            .unwrap()
    );
    let deleted = uow
        .blobs()
        .delete_unreferenced(&names, Some(cutoff))
        .await
        .unwrap();
    assert_eq!(deleted.blob_names, vec![bname(3)]);
    assert_eq!(deleted.chunk_links, 1);
    let exists = uow.blobs().exists_many(&names).await.unwrap();
    assert!(
        exists[&bname(1)] && exists[&bname(5)],
        "存活链成员与新近 blob 保留"
    );
    assert!(!exists[&bname(3)] && !exists[&bname(4)]);
    assert!(
        uow.blobs().exists(&bname(2)).await.unwrap(),
        "与存活链共享的 blob 保留"
    );
    assert_eq!(
        uow.chains().get_members(&a.chain_id).await.unwrap(),
        BTreeSet::from([bname(1), bname(2)])
    );
    uow.commit().await.unwrap();
}

/// 按链删除：把要删的链当作已删除来判定引用；共享 blob 只要还被另一条链引用就不删。
#[tokio::test]
async fn unreferenced_after_chain_delete_keeps_shared_blobs() {
    let pool = sqlite_pool().await;
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let uow = factory.begin().await.unwrap();
    let now = Utc::now();
    save_blobs(&*uow, &[(1, now), (2, now), (3, now)]).await;
    let a = uow.chains().create(&[bname(1), bname(2)]).await.unwrap();
    let c = uow.chains().create(&[bname(2), bname(3)]).await.unwrap();
    // 成员里有一个从未上传的名字：不出现在结果里。
    uow.chains()
        .apply_checkpoint(&a.chain_id, &[bname(9)], &[])
        .await
        .unwrap();

    let members: Vec<String> = uow
        .chains()
        .get_members(&a.chain_id)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        uow.blobs()
            .find_unreferenced(&members, std::slice::from_ref(&a.chain_id))
            .await
            .unwrap(),
        vec![bname(1)]
    );
    // 两条链都要删时，共享的 2 也只属于它们。
    assert_eq!(
        set(&uow
            .blobs()
            .find_unreferenced(&members, &[a.chain_id.clone(), c.chain_id.clone()])
            .await
            .unwrap()),
        set(&[bname(1), bname(2)])
    );
    assert!(
        uow.blobs()
            .find_unreferenced(&members, &[])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(uow.blobs().count_chunk_links(&members).await.unwrap(), 2);

    uow.chains().delete(&a.chain_id).await.unwrap();
    let deleted = uow
        .blobs()
        .delete_unreferenced(&members, None)
        .await
        .unwrap();
    assert_eq!(deleted.blob_names, vec![bname(1)]);
    assert!(uow.blobs().exists(&bname(2)).await.unwrap());
    assert_eq!(
        uow.chains().get_members(&c.chain_id).await.unwrap(),
        BTreeSet::from([bname(2), bname(3)])
    );
    uow.commit().await.unwrap();
}
