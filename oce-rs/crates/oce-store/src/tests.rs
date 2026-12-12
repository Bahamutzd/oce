//! 仓储测试：SQLite 临时文件库（内存库只有单连接，事务与 lookup 会互相占用）；
//! PostgreSQL 仅在设置 `OCE_TEST_PG_URL` 时运行。

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use oce_core::blob::{Blob, BlobStatus};
use oce_core::chunk::{Chunk, sha256_hex};
use oce_core::ports::{ChunkLookup, ExactSearchStore, UnitOfWorkFactory};
use oce_core::symbols::{SymbolKind, SymbolOccurrence};
use oce_db::DbPool;

use super::*;

static SEQ: AtomicU64 = AtomicU64::new(0);

async fn sqlite_pool() -> DbPool {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!("oce-store-test-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite+aiosqlite:///{}", path.display());
    oce_db::connect_and_migrate(&url, 4, 0).await.unwrap()
}

fn bname(i: usize) -> String {
    sha256_hex(format!("blob-{i}").as_bytes())
}

fn chunk(content: &str) -> Chunk {
    let lines = u32::try_from(content.lines().count().max(1)).unwrap();
    Chunk::new("", content, 1, lines, None).unwrap()
}

fn blob(i: usize, path: &str, chunks: &[(&Chunk, u32, u32)]) -> Blob {
    let mut b = Blob::new(bname(i), path).unwrap();
    for (c, s, e) in chunks {
        b.add_chunk(oce_core::chunk::ChunkRef::new(c.content_hash.clone(), *s, *e).unwrap());
    }
    b
}

async fn commit(
    factory: &SqlUnitOfWorkFactory,
    f: impl AsyncFnOnce(&dyn oce_core::ports::UnitOfWork),
) {
    let uow = factory.begin().await.unwrap();
    f(&*uow).await;
    uow.commit().await.unwrap();
}

/// 双方言共用的基本往返：保存 -> 读取 -> 回滚不可见 -> 删除级联。
async fn roundtrip(pool: DbPool) {
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let (c1, c2) = (chunk("fn a() {}\nfn b() {}"), chunk("struct X;"));
    let b = blob(1, "src/a.rs", &[(&c1, 1, 2), (&c2, 3, 3)]);

    // 丢弃未提交的 UoW 等同回滚
    {
        let uow = factory.begin().await.unwrap();
        uow.chunks()
            .save_many(&[c1.clone(), c2.clone()])
            .await
            .unwrap();
        uow.blobs().save(&b).await.unwrap();
    }
    let uow = factory.begin().await.unwrap();
    assert!(!uow.blobs().exists(&b.blob_name).await.unwrap());
    assert!(uow.chunks().get(&c1.content_hash).await.unwrap().is_none());
    uow.rollback().await.unwrap();

    commit(&factory, async |uow| {
        uow.chunks()
            .save_many(&[c1.clone(), c2.clone()])
            .await
            .unwrap();
        uow.blobs().save(&b).await.unwrap();
    })
    .await;

    let uow = factory.begin().await.unwrap();
    let got = uow.blobs().get(&b.blob_name).await.unwrap().unwrap();
    assert_eq!(got.path, "src/a.rs");
    assert_eq!(got.status, BlobStatus::Pending);
    assert_eq!(got.chunks, b.chunks);
    let chunk = uow.chunks().get(&c1.content_hash).await.unwrap().unwrap();
    assert_eq!(chunk.content, c1.content);
    assert_eq!((chunk.start_line, chunk.end_line), (1, 2));
    uow.blobs().delete(&b.blob_name).await.unwrap();
    assert!(uow.chunks().get(&c1.content_hash).await.unwrap().is_none());
    uow.commit().await.unwrap();
}

#[tokio::test]
async fn sqlite_roundtrip() {
    roundtrip(sqlite_pool().await).await;
}

#[tokio::test]
async fn postgres_roundtrip_when_configured() {
    let Ok(url) = std::env::var("OCE_TEST_PG_URL") else {
        return;
    };
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    // PG 库跨测试共享（`postgres_batch_write_paths_when_configured` 也用 blob 1），先清掉本测试用到的 blob，
    // 否则「未提交不可见」的断言会被别的测试留下的同名 blob 误伤。
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    commit(&factory, async |uow| {
        uow.blobs().delete_many(&[bname(1)]).await.unwrap();
    })
    .await;
    roundtrip(pool).await;
}

#[tokio::test]
async fn blob_upsert_overwrites_fields_and_chunks() {
    let factory = SqlUnitOfWorkFactory::new(sqlite_pool().await);
    let (c1, c2, c3) = (chunk("one"), chunk("two"), chunk("three"));
    let uow = factory.begin().await.unwrap();
    uow.chunks()
        .save_many(&[c1.clone(), c2.clone(), c3.clone()])
        .await
        .unwrap();
    let mut b = blob(1, "a.py", &[(&c1, 1, 1), (&c2, 2, 2)]);
    uow.blobs().save(&b).await.unwrap();

    // 覆盖写：chunk 列表被替换，顺序按新的 chunk_index；状态与字段被更新
    b.chunks.clear();
    b.add_chunk(c3.to_ref());
    b.add_chunk(c1.to_ref());
    b.mark_ready();
    b.language = Some("python".into());
    uow.blobs().save(&b).await.unwrap();
    let got = uow.blobs().get(&b.blob_name).await.unwrap().unwrap();
    assert_eq!(got.status, BlobStatus::Ready);
    assert_eq!(got.language.as_deref(), Some("python"));
    assert_eq!(got.chunks, vec![c3.to_ref(), c1.to_ref()]);

    // 空 chunks 的再次保存不清空已有关联
    let mut bare = Blob::new(bname(1), "a.py").unwrap();
    bare.mark_ready();
    uow.blobs().save(&bare).await.unwrap();
    assert_eq!(
        uow.blobs()
            .get(&bname(1))
            .await
            .unwrap()
            .unwrap()
            .chunks
            .len(),
        2
    );

    let many = uow.blobs().get_many(&[bname(1), bname(99)]).await.unwrap();
    assert_eq!(many.len(), 1);
    let ex = uow
        .blobs()
        .exists_many(&[bname(1), bname(99)])
        .await
        .unwrap();
    assert_eq!((ex[&bname(1)], ex[&bname(99)]), (true, false));
}

#[tokio::test]
async fn pending_and_staging_flow() {
    let factory = SqlUnitOfWorkFactory::new(sqlite_pool().await);
    let uow = factory.begin().await.unwrap();
    let mut ready = Blob::new(bname(2), "r.py").unwrap();
    ready.mark_ready();
    uow.blobs()
        .save_many(&[Blob::new(bname(1), "p.py").unwrap(), ready])
        .await
        .unwrap();

    assert_eq!(
        uow.blobs().list_pending_names().await.unwrap(),
        vec![bname(1)]
    );
    assert_eq!(uow.blobs().find_pending(None).await.unwrap().len(), 1);
    assert_eq!(
        uow.blobs()
            .find_pending(Some(&[bname(2)]))
            .await
            .unwrap()
            .len(),
        0
    );
    assert!(
        uow.blobs()
            .find_pending(Some(&[]))
            .await
            .unwrap()
            .is_empty()
    );

    // 空串 staging 与「不存在」可区分；重复保存幂等
    assert_eq!(uow.blobs().get_staging(&bname(1)).await.unwrap(), None);
    uow.blobs().save_staging(&bname(1), "").await.unwrap();
    uow.blobs()
        .save_staging(&bname(1), "ignored")
        .await
        .unwrap();
    assert_eq!(
        uow.blobs().get_staging(&bname(1)).await.unwrap().as_deref(),
        Some("")
    );
    assert!(
        uow.blobs()
            .find_stale_with_staging(24, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        uow.blobs().find_stale_with_staging(-1, 10).await.unwrap(),
        vec![bname(1)]
    );
    uow.blobs().delete_staging(&bname(1)).await.unwrap();
    assert_eq!(uow.blobs().get_staging(&bname(1)).await.unwrap(), None);
    uow.commit().await.unwrap();
}

#[tokio::test]
async fn expiry_and_touch() {
    let factory = SqlUnitOfWorkFactory::new(sqlite_pool().await);
    let uow = factory.begin().await.unwrap();
    let mut old = Blob::new(bname(1), "old.py").unwrap();
    old.last_seen = Utc::now() - ChronoDuration::days(40);
    let mut old2 = Blob::new(bname(2), "old2.py").unwrap();
    old2.last_seen = Utc::now() - ChronoDuration::days(50);
    let fresh = Blob::new(bname(3), "new.py").unwrap();
    uow.blobs().save_many(&[old, old2, fresh]).await.unwrap();

    assert_eq!(
        uow.blobs().find_expired(30, 100).await.unwrap(),
        vec![bname(2), bname(1)]
    );
    assert_eq!(uow.blobs().find_expired(30, 1).await.unwrap().len(), 1);
    uow.blobs()
        .touch_last_seen(&[bname(1), bname(2)])
        .await
        .unwrap();
    assert!(uow.blobs().find_expired(30, 100).await.unwrap().is_empty());
    uow.commit().await.unwrap();
}

#[tokio::test]
async fn delete_cascades_and_cleans_only_orphan_chunks() {
    let factory = SqlUnitOfWorkFactory::new(sqlite_pool().await);
    let (shared, only_a) = (chunk("shared"), chunk("only a"));
    let uow = factory.begin().await.unwrap();
    uow.chunks()
        .save_many(&[shared.clone(), only_a.clone()])
        .await
        .unwrap();
    uow.blobs()
        .save_many(&[
            blob(1, "a.py", &[(&shared, 1, 1), (&only_a, 2, 2)]),
            blob(2, "b.py", &[(&shared, 1, 1)]),
        ])
        .await
        .unwrap();
    uow.blobs().save_staging(&bname(1), "x").await.unwrap();
    let sym = SymbolOccurrence {
        identifier: "foo".into(),
        kind: SymbolKind::Definition,
        start_line: 2,
        end_line: 2,
    };
    uow.blobs()
        .save_symbols(&bname(1), &[(only_a.content_hash.clone(), sym)])
        .await
        .unwrap();

    uow.blobs().delete_many(&[bname(1)]).await.unwrap();
    assert!(!uow.blobs().exists(&bname(1)).await.unwrap());
    assert_eq!(uow.blobs().get_staging(&bname(1)).await.unwrap(), None);
    assert!(
        uow.chunks()
            .get(&only_a.content_hash)
            .await
            .unwrap()
            .is_none(),
        "孤儿 chunk 应被清理"
    );
    assert!(
        uow.chunks()
            .get(&shared.content_hash)
            .await
            .unwrap()
            .is_some(),
        "仍被 b 引用"
    );
    assert_eq!(
        uow.blobs()
            .get(&bname(2))
            .await
            .unwrap()
            .unwrap()
            .chunks
            .len(),
        1
    );
    uow.blobs()
        .delete_many(&[bname(2), bname(2)])
        .await
        .unwrap();
    assert!(
        uow.chunks()
            .get(&shared.content_hash)
            .await
            .unwrap()
            .is_none()
    );
    uow.commit().await.unwrap();
}

#[tokio::test]
async fn chain_lifecycle() {
    let factory = SqlUnitOfWorkFactory::new(sqlite_pool().await);
    let uow = factory.begin().await.unwrap();
    let chain = uow
        .chains()
        .create(&[bname(1), bname(2), bname(2)])
        .await
        .unwrap();
    assert_eq!(chain.version, 1);
    assert_eq!(chain.chain_id.len(), 32);
    assert_eq!(chain.members.len(), 2);

    let v = uow
        .chains()
        .apply_checkpoint(&chain.chain_id, &[bname(3)], &[bname(1)])
        .await
        .unwrap();
    assert_eq!(v, Some(2));
    let got = uow.chains().get(&chain.chain_id).await.unwrap().unwrap();
    assert_eq!(got.version, 2);
    assert_eq!(got.members, BTreeSet::from([bname(2), bname(3)]));
    assert_eq!(
        uow.chains().get_members(&chain.chain_id).await.unwrap(),
        got.members
    );
    assert_eq!(
        uow.chains()
            .apply_checkpoint("missing", &[], &[])
            .await
            .unwrap(),
        None
    );
    assert!(uow.chains().get("missing").await.unwrap().is_none());
    assert!(uow.chains().exists(&chain.chain_id).await.unwrap());

    // touch_members 只更新已存在 blob 的 last_seen
    let mut old = Blob::new(bname(2), "b.py").unwrap();
    old.last_seen = Utc::now() - ChronoDuration::days(90);
    uow.blobs().save(&old).await.unwrap();
    assert_eq!(
        uow.blobs().find_expired(30, 10).await.unwrap(),
        vec![bname(2)]
    );
    uow.chains().touch_members(&chain.chain_id).await.unwrap();
    assert!(uow.blobs().find_expired(30, 10).await.unwrap().is_empty());

    assert!(uow.chains().find_expired(30).await.unwrap().is_empty());
    assert_eq!(
        uow.chains().find_expired(-1).await.unwrap(),
        vec![chain.chain_id.clone()]
    );
    uow.chains().delete(&chain.chain_id).await.unwrap();
    assert!(!uow.chains().exists(&chain.chain_id).await.unwrap());
    uow.commit().await.unwrap();
}

#[tokio::test]
async fn concurrent_checkpoints_do_not_lose_updates() {
    let pool = sqlite_pool().await;
    let factory = std::sync::Arc::new(SqlUnitOfWorkFactory::new(pool));
    let uow = factory.begin().await.unwrap();
    let chain = uow.chains().create(&[]).await.unwrap();
    uow.commit().await.unwrap();

    let mut tasks = Vec::new();
    for i in 0..8usize {
        let (factory, id) = (factory.clone(), chain.chain_id.clone());
        tasks.push(tokio::spawn(async move {
            let uow = factory.begin().await.unwrap();
            let v = uow
                .chains()
                .apply_checkpoint(&id, &[bname(100 + i)], &[])
                .await
                .unwrap()
                .unwrap();
            uow.commit().await.unwrap();
            v
        }));
    }
    let mut versions = Vec::new();
    for t in tasks {
        versions.push(t.await.unwrap());
    }
    versions.sort_unstable();
    assert_eq!(versions, (2..=9).collect::<Vec<_>>());
    let uow = factory.begin().await.unwrap();
    let got = uow.chains().get(&chain.chain_id).await.unwrap().unwrap();
    assert_eq!((got.version, got.members.len()), (9, 8));
}

#[tokio::test]
async fn find_pending_for_blobs_orders_and_limits() {
    let factory = SqlUnitOfWorkFactory::new(sqlite_pool().await);
    let (c1, c2, c3) = (chunk("c1"), chunk("c2"), chunk("c3"));
    let uow = factory.begin().await.unwrap();
    uow.chunks()
        .save_many(&[c1.clone(), c2.clone(), c3.clone()])
        .await
        .unwrap();
    let mut ready = blob(3, "ready.py", &[(&c1, 1, 1)]);
    ready.mark_ready();
    uow.blobs()
        .save_many(&[
            blob(1, "a.py", &[(&c3, 1, 1), (&c1, 2, 2)]),
            blob(2, "b.py", &[(&c2, 1, 1)]),
            ready,
        ])
        .await
        .unwrap();
    uow.chunks()
        .mark_embedded(std::slice::from_ref(&c1.content_hash))
        .await
        .unwrap();

    let names = [bname(1), bname(2), bname(3)];
    let all = uow
        .chunks()
        .find_pending_for_blobs(&names, None)
        .await
        .unwrap();
    // ready 的 blob 被排除；blob 内按 chunk_index；blob 间按名字
    let mut expect_names = vec![bname(1), bname(2)];
    expect_names.sort();
    let got_names: Vec<_> = all
        .iter()
        .map(|l| l.blob_name.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    assert_eq!(got_names, expect_names);
    assert_eq!(all.len(), 3);
    let a: Vec<_> = all
        .iter()
        .filter(|l| l.blob_name == bname(1))
        .map(|l| l.content.as_str())
        .collect();
    assert_eq!(a, ["c3", "c1"]);
    assert_eq!(
        all[0].path,
        if all[0].blob_name == bname(1) {
            "a.py"
        } else {
            "b.py"
        }
    );
    assert_eq!(
        uow.chunks()
            .find_pending_for_blobs(&names, Some(2))
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(
        uow.chunks()
            .find_pending_for_blobs(&[], None)
            .await
            .unwrap()
            .is_empty()
    );
    uow.commit().await.unwrap();
}

#[tokio::test]
async fn chunk_lookup_first_chunks_and_chain_members() {
    let pool = sqlite_pool().await;
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let (c1, c2) = (chunk("later"), chunk("first"));
    let uow = factory.begin().await.unwrap();
    uow.chunks()
        .save_many(&[c1.clone(), c2.clone()])
        .await
        .unwrap();
    uow.blobs()
        .save_many(&[
            blob(1, "a.py", &[(&c1, 10, 12), (&c2, 1, 3)]),
            Blob::new(bname(2), "empty.py").unwrap(),
        ])
        .await
        .unwrap();
    let chain = uow.chains().create(&[bname(1)]).await.unwrap();
    uow.commit().await.unwrap();

    let lookup = SqlChunkLookup::new(pool);
    let firsts = lookup
        .first_chunks(&[bname(1), bname(2), bname(3)])
        .await
        .unwrap();
    assert_eq!(firsts.len(), 1);
    assert_eq!(
        (
            firsts[0].content.as_str(),
            firsts[0].start_line,
            firsts[0].path.as_str()
        ),
        ("first", 1, "a.py")
    );
    assert!(lookup.first_chunks(&[]).await.unwrap().is_empty());
    assert_eq!(
        lookup.chain_members(&chain.chain_id).await.unwrap(),
        Some(BTreeSet::from([bname(1)]))
    );
    assert_eq!(lookup.chain_members("nope").await.unwrap(), None);
}

#[tokio::test]
async fn symbol_search_scoring_scope_and_limits() {
    let pool = sqlite_pool().await;
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let (ca, cb) = (chunk("def handler(): pass"), chunk("class Handler: pass"));
    let uow = factory.begin().await.unwrap();
    uow.chunks()
        .save_many(&[ca.clone(), cb.clone()])
        .await
        .unwrap();
    uow.blobs()
        .save_many(&[
            blob(1, "a.py", &[(&ca, 1, 1)]),
            blob(2, "b.py", &[(&cb, 1, 1)]),
        ])
        .await
        .unwrap();
    let sym = |id: &str, kind| SymbolOccurrence {
        identifier: id.into(),
        kind,
        start_line: 1,
        end_line: 1,
    };
    uow.blobs()
        .save_symbols(
            &bname(1),
            &[
                (
                    ca.content_hash.clone(),
                    sym("handler", SymbolKind::Definition),
                ),
                (ca.content_hash.clone(), sym("/api/x", SymbolKind::Endpoint)),
                (ca.content_hash.clone(), sym("/api/x", SymbolKind::Endpoint)),
            ],
        )
        .await
        .unwrap();
    uow.blobs()
        .save_symbols(
            &bname(2),
            &[(
                cb.content_hash.clone(),
                sym("Handler", SymbolKind::Definition),
            )],
        )
        .await
        .unwrap();
    uow.commit().await.unwrap();

    let store = SymbolSearchStore::new(pool.clone(), 2, Duration::from_secs(2));
    let ids = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();

    // endpoint 与 definition 命中同一 chunk：取最高分，且只出现一次（小写 handler 不会命中 Handler）
    let hits = store
        .search_exact(&ids(&["handler", "/api/x"]), None, 10)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(
        (hits[0].blob_name.as_str(), hits[0].score),
        (bname(1).as_str(), 1.0)
    );
    assert_eq!(hits[0].path, "a.py");

    // 写法精确的排在大小写变体命中的前面
    let hits = store
        .search_exact(&ids(&["Handler"]), None, 10)
        .await
        .unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].blob_name, bname(2));
    assert!(hits[0].score > hits[1].score);

    // scope 过滤 / 空 scope / 超大 scope / top_k / 空标识符
    let scoped = store
        .search_exact(&ids(&["Handler"]), Some(&[bname(1)]), 10)
        .await
        .unwrap();
    assert_eq!(scoped.len(), 1);
    assert_eq!(scoped[0].blob_name, bname(1));
    assert!(
        store
            .search_exact(&ids(&["Handler"]), Some(&[]), 10)
            .await
            .unwrap()
            .is_empty()
    );
    let big = vec![bname(1), bname(2), bname(3)];
    assert!(
        store
            .search_exact(&ids(&["Handler"]), Some(&big), 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .search_exact(&ids(&["Handler"]), None, 1)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        store
            .search_exact(&ids(&["", "nope"]), None, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(store.search_exact(&[], None, 10).await.unwrap().is_empty());
    assert_eq!(SymbolSearchStore::score_by_kind("endpoint"), 1.0);
}

/// 超时只由一层负责：直接调用存储时保持原有降级（存储层超时返回空的成功结果）；`with_timeout(None)` 时
/// 存储层不计时，超时由调用方观察到（生产检索链路由管线计时并记为 TimedOut，不会被内层抢先转成「正常完成」）。
#[tokio::test]
async fn symbol_search_timeout_can_be_left_to_the_caller() {
    let pool = sqlite_pool().await;
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let c = chunk("def handler(): pass");
    let uow = factory.begin().await.unwrap();
    uow.chunks()
        .save_many(std::slice::from_ref(&c))
        .await
        .unwrap();
    uow.blobs()
        .save_many(&[blob(1, "a.py", &[(&c, 1, 1)])])
        .await
        .unwrap();
    uow.blobs()
        .save_symbols(
            &bname(1),
            &[(
                c.content_hash.clone(),
                SymbolOccurrence {
                    identifier: "handler".into(),
                    kind: SymbolKind::Definition,
                    start_line: 1,
                    end_line: 1,
                },
            )],
        )
        .await
        .unwrap();
    uow.commit().await.unwrap();
    let ids = vec!["handler".to_owned()];

    // 占满连接池：查询一直等连接，相当于 SQL 阻塞。
    let DbPool::Sqlite(sp) = &pool else {
        unreachable!("测试库是 SQLite")
    };
    let mut held = Vec::new();
    for _ in 0..sp.options().get_max_connections() {
        held.push(sp.acquire().await.unwrap());
    }
    let store_timed = SymbolSearchStore::new(pool.clone(), 0, Duration::from_millis(100));
    assert!(
        store_timed
            .search_exact(&ids, None, 10)
            .await
            .unwrap()
            .is_empty(),
        "直接调用存储：存储层超时降级为空结果"
    );
    let caller_timed = store_timed.clone().with_timeout(None);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(400),
            caller_timed.search_exact(&ids, None, 10)
        )
        .await
        .is_err(),
        "存储层不计时：超时只由调用方观察到"
    );
    drop(held);
    assert_eq!(
        caller_timed
            .search_exact(&ids, None, 10)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn large_lists_are_batched() {
    let pool = sqlite_pool().await;
    let factory = SqlUnitOfWorkFactory::new(pool);
    let uow = factory.begin().await.unwrap();
    // 超过单语句绑定上限的 IN 列表 / 多行插入
    let n = oce_db::MAX_BIND_PARAMS + 2_000;
    let names: Vec<String> = (0..n).map(bname).collect();
    let blobs: Vec<Blob> = names
        .iter()
        .take(n)
        .map(|nm| Blob::new(nm.clone(), "p").unwrap())
        .collect();
    uow.blobs().save_many(&blobs).await.unwrap();
    let ex = uow.blobs().exists_many(&names).await.unwrap();
    assert_eq!(ex.len(), n);
    assert!(ex.values().all(|v| *v));
    assert_eq!(uow.blobs().get_many(&names).await.unwrap().len(), n);
    assert_eq!(
        uow.blobs().find_pending(Some(&names)).await.unwrap().len(),
        n
    );
    let chunks: Vec<Chunk> = (0..n).map(|i| chunk(&format!("c{i}"))).collect();
    uow.chunks().save_many(&chunks).await.unwrap();
    let hashes: Vec<String> = chunks.iter().map(|c| c.content_hash.clone()).collect();
    assert_eq!(uow.chunks().get_many(&hashes).await.unwrap().len(), n);
    uow.chunks().mark_embedded(&hashes).await.unwrap();
    uow.blobs().delete_many(&names).await.unwrap();
    assert!(
        uow.blobs()
            .exists_many(&names)
            .await
            .unwrap()
            .values()
            .all(|v| !*v)
    );
    uow.commit().await.unwrap();
}

#[tokio::test]
async fn mark_status_if_only_updates_matching_status() {
    let factory = SqlUnitOfWorkFactory::new(sqlite_pool().await);
    let uow = factory.begin().await.unwrap();
    let mut ready = Blob::new(bname(2), "r.py").unwrap();
    ready.mark_ready();
    uow.blobs()
        .save_many(&[Blob::new(bname(1), "p.py").unwrap(), ready])
        .await
        .unwrap();
    let names = [bname(1), bname(2)];

    // 只有仍为 pending 的 blob 被置 error；ready 的保持不变。
    let n = uow
        .blobs()
        .mark_status_if(&names, BlobStatus::Pending, BlobStatus::Error, Some("boom"))
        .await
        .unwrap();
    assert_eq!(n, 1);
    let got = uow.blobs().get_many(&names).await.unwrap();
    assert_eq!(got[&bname(1)].status, BlobStatus::Error);
    assert_eq!(got[&bname(1)].error_message.as_deref(), Some("boom"));
    assert_eq!(got[&bname(2)].status, BlobStatus::Ready);

    // 来源状态不符时不更新；置 ready 会清空 error_message。
    let n = uow
        .blobs()
        .mark_status_if(&names, BlobStatus::Pending, BlobStatus::Ready, None)
        .await
        .unwrap();
    assert_eq!(n, 0);
    let n = uow
        .blobs()
        .mark_status_if(&names, BlobStatus::Error, BlobStatus::Ready, None)
        .await
        .unwrap();
    assert_eq!(n, 1);
    let got = uow.blobs().get(&bname(1)).await.unwrap().unwrap();
    assert_eq!((got.status, got.error_message), (BlobStatus::Ready, None));

    // 重试计数只对 pending 生效。
    assert!(
        !uow.blobs()
            .increment_retry_if_pending(&bname(1))
            .await
            .unwrap()
    );
    uow.blobs()
        .save(&Blob::new(bname(3), "q.py").unwrap())
        .await
        .unwrap();
    assert!(
        uow.blobs()
            .increment_retry_if_pending(&bname(3))
            .await
            .unwrap()
    );
    assert_eq!(
        uow.blobs()
            .get(&bname(3))
            .await
            .unwrap()
            .unwrap()
            .retry_count,
        1
    );
    uow.commit().await.unwrap();
}

/// 批量写入：staging 多行读写删、chunk 关联 + 符号一次落库；不触碰 blob 行的 status。
async fn batch_write_paths(pool: DbPool) {
    let factory = SqlUnitOfWorkFactory::new(pool);
    let (c1, c2, c3) = (chunk("fn a() {}"), chunk("fn b() {}"), chunk("fn c() {}"));
    let (b1, b2) = (blob(1, "a.rs", &[]), blob(2, "b.rs", &[]));
    commit(&factory, async |uow| {
        uow.chunks()
            .save_many(&[c1.clone(), c2.clone(), c3.clone()])
            .await
            .unwrap();
        uow.blobs()
            .save_many(&[b1.clone(), b2.clone()])
            .await
            .unwrap();
        uow.blobs()
            .save_staging_many(&[
                (b1.blob_name.clone(), "one".to_owned()),
                (b2.blob_name.clone(), String::new()),
            ])
            .await
            .unwrap();
        // 已存在的 staging 不被覆盖
        uow.blobs()
            .save_staging_many(&[(b1.blob_name.clone(), "other".to_owned())])
            .await
            .unwrap();
    })
    .await;

    // 另一个任务先把 b1 置 ready；随后较晚的切块写入不能把状态改回 pending
    commit(&factory, async |uow| {
        let n = uow
            .blobs()
            .mark_status_if(
                std::slice::from_ref(&b1.blob_name),
                BlobStatus::Pending,
                BlobStatus::Ready,
                None,
            )
            .await
            .unwrap();
        assert_eq!(n, 1);
    })
    .await;

    let sym = |id: &str| {
        (
            c1.content_hash.clone(),
            SymbolOccurrence {
                identifier: id.to_owned(),
                kind: SymbolKind::Definition,
                start_line: 1,
                end_line: 1,
            },
        )
    };
    let writes = vec![
        oce_core::ports::ChunkedBlobWrite {
            blob_name: b1.blob_name.clone(),
            chunks: vec![c1.to_ref(), c2.to_ref()],
            symbols: vec![sym("a"), sym("b")],
        },
        oce_core::ports::ChunkedBlobWrite {
            blob_name: b2.blob_name.clone(),
            chunks: vec![c3.to_ref(), c1.to_ref()],
            symbols: vec![sym("a")],
        },
    ];
    commit(&factory, async |uow| {
        uow.blobs().save_chunk_links(&writes).await.unwrap();
        // 覆盖写：重复调用结果不变（先删后插）
        uow.blobs().save_chunk_links(&writes).await.unwrap();
    })
    .await;

    let uow = factory.begin().await.unwrap();
    let got = uow
        .blobs()
        .get_many(&[b1.blob_name.clone(), b2.blob_name.clone()])
        .await
        .unwrap();
    assert_eq!(
        got[&b1.blob_name].status,
        BlobStatus::Ready,
        "status 不能被回退"
    );
    assert_eq!(got[&b1.blob_name].chunks, vec![c1.to_ref(), c2.to_ref()]);
    assert_eq!(got[&b2.blob_name].status, BlobStatus::Pending);
    assert_eq!(got[&b2.blob_name].chunks, vec![c3.to_ref(), c1.to_ref()]);

    let staging = uow
        .blobs()
        .get_staging_many(&[b1.blob_name.clone(), b2.blob_name.clone(), bname(99)])
        .await
        .unwrap();
    assert_eq!(staging.len(), 2);
    assert_eq!(staging[&b1.blob_name], "one");
    assert_eq!(staging[&b2.blob_name], "");
    uow.blobs()
        .delete_staging_many(&[b1.blob_name.clone(), b2.blob_name.clone()])
        .await
        .unwrap();
    assert!(
        uow.blobs()
            .get_staging_many(std::slice::from_ref(&b1.blob_name))
            .await
            .unwrap()
            .is_empty()
    );
    uow.commit().await.unwrap();
}

#[tokio::test]
async fn sqlite_batch_write_paths() {
    batch_write_paths(sqlite_pool().await).await;
}

#[tokio::test]
async fn postgres_batch_write_paths_when_configured() {
    let Ok(url) = std::env::var("OCE_TEST_PG_URL") else {
        return;
    };
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    // PG 库跨测试共享，先清掉本测试用到的 blob。
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    commit(&factory, async |uow| {
        uow.blobs()
            .delete_many(&[bname(1), bname(2)])
            .await
            .unwrap();
    })
    .await;
    batch_write_paths(pool.clone()).await;
    content_sizes_match_get_many(pool).await;
}

/// `content_sizes` 只读大小列，结果必须与 `get_many` 的 `content_size` 一致；缺失名字不出现。
async fn content_sizes_match_get_many(pool: DbPool) {
    let factory = SqlUnitOfWorkFactory::new(pool);
    let (c1, c2) = (chunk("fn a() {}"), chunk("fn b() {}"));
    let mut b1 = blob(11, "a.rs", &[(&c1, 1, 1)]);
    b1.content_size = 1234;
    let b2 = blob(12, "b.rs", &[(&c2, 1, 1)]);
    commit(&factory, async |uow| {
        uow.chunks()
            .save_many(&[c1.clone(), c2.clone()])
            .await
            .unwrap();
        uow.blobs()
            .save_many(&[b1.clone(), b2.clone()])
            .await
            .unwrap();
    })
    .await;
    let names = vec![
        b1.blob_name.clone(),
        b2.blob_name.clone(),
        bname(99),
        b1.blob_name.clone(),
    ];
    let uow = factory.begin_read().await.unwrap();
    let sizes = uow.blobs().content_sizes(&names).await.unwrap();
    let full = uow.blobs().get_many(&names).await.unwrap();
    uow.rollback().await.unwrap();
    assert_eq!(sizes.len(), 2);
    assert_eq!(sizes[&b1.blob_name], 1234);
    for (name, size) in &sizes {
        assert_eq!(*size, full[name].content_size);
    }
    assert!(!sizes.contains_key(&bname(99)));
    assert!(
        factory
            .begin_read()
            .await
            .unwrap()
            .blobs()
            .content_sizes(&[])
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn sqlite_content_sizes_match_get_many() {
    content_sizes_match_get_many(sqlite_pool().await).await;
}

/// 作用域跟随出现位置：同一内容在两个文件里可带不同的 scope，读回（blob / pending / first_chunks）保持一致。
#[tokio::test]
async fn chunk_scope_follows_occurrence() {
    let pool = sqlite_pool().await;
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let c = chunk("def run(self): pass");
    let mut with_scope = blob(1, "a.py", &[(&c, 1, 1)]);
    with_scope.chunks[0].scope = Some("class A".into());
    let without = blob(2, "b.py", &[(&c, 1, 1)]);
    commit(&factory, async |uow| {
        uow.chunks()
            .save_many(std::slice::from_ref(&c))
            .await
            .unwrap();
        uow.blobs()
            .save_many(&[with_scope.clone(), without.clone()])
            .await
            .unwrap();
    })
    .await;

    let uow = factory.begin().await.unwrap();
    let names = [bname(1), bname(2)];
    let mut scopes: Vec<_> = uow
        .chunks()
        .find_pending_for_blobs(&names, None)
        .await
        .unwrap()
        .into_iter()
        .map(|l| (l.path, l.scope))
        .collect();
    scopes.sort();
    assert_eq!(
        scopes,
        [
            ("a.py".to_owned(), Some("class A".to_owned())),
            ("b.py".to_owned(), None)
        ]
    );
    let loaded = uow.blobs().get(&bname(1)).await.unwrap().unwrap();
    assert_eq!(loaded.chunks[0].scope.as_deref(), Some("class A"));
    let first = SqlChunkLookup::new(pool)
        .first_chunks(&names)
        .await
        .unwrap();
    assert!(first.iter().any(|l| l.scope.as_deref() == Some("class A")));
    uow.rollback().await.unwrap();
}

/// 后台 WAL checkpoint：多次提交后数据完整，且后台 checkpoint 任务确实被触发并执行完。
#[tokio::test]
async fn background_wal_checkpoint_keeps_data_and_advances() {
    const COMMITS: usize = 20;
    let pool = sqlite_pool().await;
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    for i in 0..COMMITS {
        let c = chunk(&format!("content {i}"));
        commit(&factory, async |uow| {
            uow.chunks()
                .save_many(std::slice::from_ref(&c))
                .await
                .unwrap();
        })
        .await;
    }
    let DbPool::Sqlite(sp) = &pool else { return };
    // 只观察后台任务自己的完成计数，测试不执行 checkpoint（PRAGMA wal_checkpoint 本身会做被验证的工作）。
    // 20 次提交应至少触发 2 次，最多等 5 秒。
    for _ in 0..50 {
        if factory.checkpoints_completed() >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        factory.checkpoints_completed() >= 1,
        "后台 checkpoint 未执行"
    );
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM chunks")
        .fetch_one(sp)
        .await
        .unwrap();
    assert_eq!(n, i64::try_from(COMMITS).unwrap());
}
