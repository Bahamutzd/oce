//! 嵌入输入指纹（增量复用向量）与正文去重（[`ContentOptions`]）的测试。

use std::io::Write as _;

use oce_core::chunk::sha256_hex;

use super::*;

fn blob(n: usize) -> String {
    format!("{n:064x}")
}

fn key(n: u8) -> EmbedKey {
    [n; 32]
}

/// 确定性伪随机向量（xorshift）。
fn vecf(seed: u64, dim: usize) -> Vec<f32> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..dim)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            ((x >> 40) as f32 / (1u64 << 24) as f32) * 2.0 - 1.0
        })
        .collect()
}

/// 长短不一的正文（几十字节到约 4KB），content_hash 与真实数据一样是正文的 sha256。
fn content(i: usize) -> String {
    let body = "let value = compute(input, factor);\n".repeat(1 + (i * 37) % 110);
    format!("fn f{i}() {{\n{body}}}\n")
}

fn item(i: usize, blob_name: &str, dim: usize) -> VectorItem {
    let content = content(i);
    VectorItem {
        chunk_id: format!("c{i:05}"),
        content_hash: sha256_hex(content.as_bytes()),
        content,
        blob_name: blob_name.into(),
        path: format!("src/m{}.rs", i % 13),
        start_line: 1 + i as u32,
        end_line: 5 + i as u32,
        dense_vector: vecf(i as u64 + 1, dim),
        embed_key: None,
    }
}

/// 模拟元数据库：建 sqlx 迁移表（有它才算 OCE 的库，身份由向量库首次绑定时生成）、`blobs` 与
/// `chunks(content_hash, content)`，登记并写入给定条目的 blob 与正文。
fn write_meta(path: &Path, items: &[VectorItem]) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS _sqlx_migrations (version BIGINT PRIMARY KEY, installed_on TEXT NOT NULL);\
         INSERT OR IGNORE INTO _sqlx_migrations (version, installed_on) VALUES (1, 'x');\
         CREATE TABLE IF NOT EXISTS blobs (blob_name TEXT PRIMARY KEY);\
         CREATE TABLE IF NOT EXISTS chunks (content_hash TEXT PRIMARY KEY, content TEXT NOT NULL, \
         content_size INTEGER NOT NULL DEFAULT 0)",
    )
    .unwrap();
    for it in items {
        conn.execute(
            "INSERT OR IGNORE INTO blobs (blob_name) VALUES (?1)",
            [&it.blob_name],
        )
        .unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO chunks (content_hash, content) VALUES (?1, ?2)",
            [&it.content_hash, &it.content],
        )
        .unwrap();
    }
}

fn dedup(meta: &Path, vacuum: bool) -> ContentOptions {
    ContentOptions {
        meta_db: Some(meta.to_path_buf()),
        dedup: true,
        vacuum,
        ..Default::default()
    }
}

async fn open_content(
    db: &Path,
    dim: usize,
    resident: bool,
    content: ContentOptions,
) -> OceResult<EmbeddedVectorStore> {
    EmbeddedVectorStore::open_with_content_opts(db, dim, false, false, resident, content).await
}

/// 等后台正文迁移与 VACUUM 结束。
async fn settle(s: &EmbeddedVectorStore) {
    for _ in 0..1000 {
        if s.content_settled() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("正文迁移没有结束: {:?}", s.content_stat());
}

/// 向量库里各行实际存的正文（按 chunk_id 排序）。
fn stored(db: &Path) -> Vec<(String, String)> {
    let conn = rusqlite::Connection::open(db).unwrap();
    let mut stmt = conn
        .prepare("SELECT chunk_id, content FROM chunks ORDER BY chunk_id")
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

type HitKey = (String, String, String, u64, String, u32, u32);

fn hit_key(h: &SearchHit) -> HitKey {
    (
        h.blob_name.clone(),
        h.path.clone(),
        h.content.clone(),
        h.score.to_bits(),
        h.content_hash.clone(),
        h.start_line,
        h.end_line,
    )
}

/// 固定的一组检索（批量与单条、全库与 scope、多个 top_k）的全部结果。
async fn snapshot(s: &EmbeddedVectorStore, dim: usize) -> Vec<Vec<HitKey>> {
    let queries: Vec<(String, Vec<f32>)> = (0..4)
        .map(|i| (format!("q{i}"), vecf(1000 + i, dim)))
        .collect();
    let scope = vec![blob(1), blob(3), blob(5), blob(11)];
    let mut out = Vec::new();
    for allowed in [None, Some(scope.as_slice())] {
        for k in [1usize, 7, 40] {
            for hits in s.search_batch(&queries, allowed, k, -2.0).await.unwrap() {
                out.push(hits.iter().map(hit_key).collect());
            }
            let single = s.search("", &queries[0].1, allowed, k, 0.0).await.unwrap();
            out.push(single.iter().map(hit_key).collect());
        }
    }
    out
}

/// 按嵌入输入指纹取回的是写入时的原始向量（逐位相同），重启后仍在；chunk 与路径两张表各查各的；
/// 没记指纹的行、维度与当前配置不符的行不会被取到。
#[tokio::test]
async fn embed_keys_return_raw_vectors_bitwise_and_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("v.db");
    let dim = 8;
    let mut items: Vec<VectorItem> = (0..5).map(|i| item(i, &blob(1), dim)).collect();
    for (i, it) in items.iter_mut().enumerate() {
        it.embed_key = (i < 4).then(|| key(i as u8));
    }
    // 同一指纹的第二行（另一个 blob 里逐字相同的输入）：取哪一行都是同一个向量。
    let mut twin = item(0, &blob(2), dim);
    twin.chunk_id = "twin".into();
    twin.embed_key = Some(key(0));
    items.push(twin);
    let path_doc = PathDoc {
        path_id: "path_x".into(),
        blob_name: blob(1),
        path: "src/x.rs".into(),
        path_document: "src x rs".into(),
        path_vector: vecf(77, dim),
        embed_key: Some(key(9)),
    };
    let bits = |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
    let check = |s: EmbeddedVectorStore, items: Vec<VectorItem>, doc: PathDoc| async move {
        let got = s
            .vectors_by_embed_keys(&[key(0), key(1), key(1), key(7), key(4), key(9)])
            .await
            .unwrap();
        assert_eq!(got.len(), 2, "只有 key0/key1 是 chunk 表里的指纹");
        assert_eq!(bits(&got[&key(0)]), bits(&items[0].dense_vector));
        assert_eq!(bits(&got[&key(1)]), bits(&items[1].dense_vector));
        let paths = s
            .path_vectors_by_embed_keys(&[key(9), key(0)])
            .await
            .unwrap();
        assert_eq!(paths.len(), 1);
        assert_eq!(bits(&paths[&key(9)]), bits(&doc.path_vector));
        assert!(s.vectors_by_embed_keys(&[]).await.unwrap().is_empty());
    };
    {
        let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        PathSearchStore::insert(&s, std::slice::from_ref(&path_doc))
            .await
            .unwrap();
        check(s, items.clone(), path_doc.clone()).await;
    }
    let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
        .await
        .unwrap();
    check(s, items.clone(), path_doc.clone()).await;
    // 换了维度（同一文件按 4 维打开）：旧行的向量长度不符，一律不复用。
    let s = EmbeddedVectorStore::open_with_opts(&db, 4, false, false, false)
        .await
        .unwrap();
    assert!(
        s.vectors_by_embed_keys(&[key(0), key(1)])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        s.path_vectors_by_embed_keys(&[key(9)])
            .await
            .unwrap()
            .is_empty()
    );
}

/// 初版（schema 0）的向量库原地升级：加 `embed_key` 列与部分索引、建 `oce_meta`，旧行照常检索、
/// 没有指纹（不复用）；旧版本按列名插入的写法在新表上仍然有效。
#[tokio::test]
async fn upgrades_schema_zero_database_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("v.db");
    let dim = 4;
    let old = item(1, &blob(1), dim);
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE chunks (chunk_id TEXT PRIMARY KEY, content_hash TEXT NOT NULL, \
             content TEXT NOT NULL, blob_name TEXT NOT NULL, path TEXT NOT NULL, \
             start_line INTEGER NOT NULL, end_line INTEGER NOT NULL, vector BLOB NOT NULL);
             CREATE INDEX idx_chunks_blob ON chunks(blob_name);
             CREATE TABLE paths (path_id TEXT PRIMARY KEY, blob_name TEXT NOT NULL, \
             path TEXT NOT NULL, path_document TEXT NOT NULL, vector BLOB NOT NULL);
             CREATE INDEX idx_paths_blob ON paths(blob_name);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO chunks (chunk_id, content_hash, content, blob_name, path, start_line, end_line, vector) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            rusqlite::params![
                old.chunk_id,
                old.content_hash,
                old.content,
                old.blob_name,
                old.path,
                old.start_line,
                old.end_line,
                encode_vector(&old.dense_vector)
            ],
        )
        .unwrap();
    }
    let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
        .await
        .unwrap();
    let hits = s
        .search("", &old.dense_vector, None, 3, -2.0)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].content, old.content);
    let mut tagged = item(2, &blob(2), dim);
    tagged.embed_key = Some(key(2));
    s.upsert(&[tagged.clone()]).await.unwrap();
    let got = s.vectors_by_embed_keys(&[key(2), key(1)]).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(s.content_stat().state, "local");
    drop(s);
    let conn = rusqlite::Connection::open(&db).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, SCHEMA_VERSION);
    for (table, index) in [
        ("chunks", "idx_chunks_embed_key"),
        ("paths", "idx_paths_embed_key"),
    ] {
        let n: i64 = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM pragma_table_info('{table}') WHERE name = 'embed_key'"
                ),
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "{table}");
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?1",
                [index],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "{index}");
    }
    let null_keys: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM chunks WHERE embed_key IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(null_keys, 1, "存量行没有指纹");
    // 旧版本二进制（不认识 embed_key）的写法：按列名插入，新列取 NULL。
    let legacy = item(3, &blob(3), dim);
    conn.execute(
        "INSERT OR REPLACE INTO chunks (chunk_id, content_hash, content, blob_name, path, start_line, end_line, vector) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        rusqlite::params![
            legacy.chunk_id,
            legacy.content_hash,
            legacy.content,
            legacy.blob_name,
            legacy.path,
            legacy.start_line,
            legacy.end_line,
            encode_vector(&legacy.dense_vector)
        ],
    )
    .unwrap();
    drop(conn);
    // 再次打开（已是 schema 1）幂等。
    let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
        .await
        .unwrap();
    assert_eq!(s.stats().await.unwrap().collections[0].rows, 3);
}

/// 正文去重全流程：旧库（各行都有正文）按 `dedup` 打开后在线分批去掉正文、做 VACUUM，期间与之后检索结果
/// （顺序、分数位模式、正文、行号）与正文留在向量库的对照库逐位相同；元数据库缺行的少数行保留本行正文并照常返回；
/// 正文常驻模式从元数据库加载正文，结果同样一致；关闭开关后正文补回，旧方式打开也一致。
#[tokio::test]
async fn dedup_content_migrates_online_and_keeps_results_bitwise() {
    crate::kernel::set_min_shard_work(64);
    let dim = 16;
    let rows = 320;
    let (dl, dd) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (local_db, db) = (dl.path().join("v.db"), dd.path().join("v.db"));
    let meta = dd.path().join("meta.db");
    let items: Vec<VectorItem> = (0..rows).map(|i| item(i, &blob(i % 13), dim)).collect();
    // 覆盖写若干行（换正文与 blob），再删一个 blob：与线上的增删改一样。
    let rewritten: Vec<VectorItem> = (0..20)
        .map(|i| {
            let mut it = item(rows + i, &blob(11), dim);
            it.chunk_id = format!("c{:05}", i * 3);
            it
        })
        .collect();
    // 元数据库缺最前面 4 行的正文（孤儿 / 不一致的行）：去重时保留本行正文，回读退回向量库。
    let orphans = 4;
    write_meta(&meta, &items[orphans..]);
    write_meta(&meta, &rewritten);
    let reference = {
        let s = EmbeddedVectorStore::open_with_opts(&local_db, dim, false, false, false)
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        s.upsert(&rewritten).await.unwrap();
        s.delete(&[blob(4)]).await.unwrap();
        snapshot(&s, dim).await
    };
    {
        let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        s.upsert(&rewritten).await.unwrap();
        s.delete(&[blob(4)]).await.unwrap();
        assert_eq!(snapshot(&s, dim).await, reference);
    }
    let before = db_file_bytes(&db);
    let s = open_content(&db, dim, false, dedup(&meta, true))
        .await
        .unwrap();
    // 迁移进行中（与迁移任务并发）结果就已经一致。
    assert_eq!(snapshot(&s, dim).await, reference, "迁移中");
    settle(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.state, "meta");
    assert_eq!(stat.read_from, "meta_db");
    assert_eq!(stat.vacuum, "done", "{stat:?}");
    let contents = stored(&db);
    let kept: Vec<&str> = contents
        .iter()
        .filter(|(_, c)| !c.is_empty())
        .map(|(id, _)| id.as_str())
        .collect();
    assert_eq!(
        kept,
        ["c00001", "c00002"],
        "只有元数据库缺行的（未被覆盖写的）孤儿保留正文"
    );
    let stripped = contents.iter().filter(|(_, c)| c.is_empty()).count() as i64;
    assert_eq!(stat.migrated_rows, stripped);
    assert_eq!(snapshot(&s, dim).await, reference, "迁移后");
    let after = db_file_bytes(&db);
    assert!(
        after * 2 < before,
        "VACUUM 后文件应明显变小：{before} -> {after}"
    );
    // 去重之后的新写入不带正文，检索照样拿到正文。
    let fresh = item(5000, &blob(20), dim);
    write_meta(&meta, std::slice::from_ref(&fresh));
    s.upsert(std::slice::from_ref(&fresh)).await.unwrap();
    let hit = s
        .search("", &fresh.dense_vector, Some(&[blob(20)]), 1, -2.0)
        .await
        .unwrap();
    assert_eq!(hit[0].content, fresh.content);
    assert!(
        stored(&db)
            .iter()
            .any(|(id, c)| id == &fresh.chunk_id && c.is_empty())
    );
    s.delete(&[blob(20)]).await.unwrap();
    drop(s);

    // 已去重的库再打开：没有迁移、直接从元数据库回读。
    let s = open_content(&db, dim, false, dedup(&meta, true))
        .await
        .unwrap();
    assert!(s.content_settled());
    assert_eq!(snapshot(&s, dim).await, reference, "重启");
    drop(s);
    // 正文常驻：启动时从元数据库加载正文。
    let s = open_content(&db, dim, true, dedup(&meta, true))
        .await
        .unwrap();
    assert_eq!(snapshot(&s, dim).await, reference, "常驻");
    drop(s);

    // 关闭开关：正文补回，状态回到 local；之后不带元数据库（旧方式）打开也一致。
    let off = ContentOptions {
        meta_db: Some(meta.clone()),
        dedup: false,
        vacuum: true,
        ..Default::default()
    };
    let s = open_content(&db, dim, false, off).await.unwrap();
    assert_eq!(snapshot(&s, dim).await, reference, "补回中");
    settle(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.state, "local");
    assert_eq!(stat.read_from, "vector_db");
    assert!(stored(&db).iter().all(|(_, c)| !c.is_empty()));
    drop(s);
    let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
        .await
        .unwrap();
    assert_eq!(snapshot(&s, dim).await, reference, "旧方式");
}

/// 正文已去掉的库，当前却没有可用的元数据库（改成了 PostgreSQL、文件丢了）：拒绝打开，而不是返回空正文。
#[tokio::test]
async fn deduped_store_refuses_to_open_without_meta_db() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let items: Vec<VectorItem> = (0..10).map(|i| item(i, &blob(1), 4)).collect();
    write_meta(&meta, &items);
    {
        let s = open_content(&db, 4, false, dedup(&meta, false))
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        settle(&s).await;
        // 全新的库没有可去掉的正文，不欠 VACUUM。
        assert_eq!(s.content_stat().vacuum, "none");
    }
    let err = EmbeddedVectorStore::open_with_opts(&db, 4, false, false, false)
        .await
        .err()
        .expect("应拒绝打开");
    assert!(err.to_string().contains("元数据库"), "{err}");
    let missing = ContentOptions {
        meta_db: Some(dir.path().join("gone.db")),
        dedup: true,
        vacuum: false,
        ..Default::default()
    };
    assert!(open_content(&db, 4, false, missing).await.is_err());
}

/// 迁移可中断：只做了一部分（游标已落盘）就退出，下次打开从游标接着做，不重做前半段。
#[tokio::test]
async fn interrupted_migration_resumes_from_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let rows = 2500;
    let items: Vec<VectorItem> = (0..rows).map(|i| item(i, &blob(i % 3), dim)).collect();
    write_meta(&meta, &items);
    let reference = {
        let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        snapshot(&s, dim).await
    };
    // 手动做第一批（rowid 1..=1000）并把状态记成「正在去掉」，模拟中途停服。
    {
        let mut conn = open_writer(&db).unwrap();
        kv_set(&conn, META_STATE, Some(ContentState::Stripping.as_str())).unwrap();
        let pool = ReaderPool::new(meta.clone());
        let batch = migrate_batch(
            &mut conn,
            &pool,
            ContentState::Stripping,
            0,
            MIGRATE_BATCH_ROWS,
            false,
        )
        .unwrap();
        assert_eq!(batch.changed, MIGRATE_BATCH_ROWS);
        assert!(!batch.done && batch.stalled.is_none());
        assert_eq!(kv_get(&conn, META_CURSOR).unwrap().as_deref(), Some("1000"));
    }
    let s = open_content(&db, dim, false, dedup(&meta, false))
        .await
        .unwrap();
    assert_eq!(snapshot(&s, dim).await, reference);
    settle(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.state, "meta");
    assert_eq!(
        stat.migrated_rows,
        rows as i64 - MIGRATE_BATCH_ROWS,
        "只做剩下的部分"
    );
    assert!(stored(&db).iter().all(|(_, c)| c.is_empty()));
    assert_eq!(snapshot(&s, dim).await, reference);
}

/// 去重模式下命中的正文在元数据库和向量库都找不到（写入悬而未决 / 数据不一致）：重扫用尽后丢弃该命中，
/// 不返回空正文；其余命中照常返回。
#[tokio::test]
async fn meta_readback_drops_hits_missing_everywhere() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..3)
        .map(|i| {
            let mut it = item(i, &blob(i), dim);
            it.dense_vector = vec![1.0 - i as f32 * 0.1, i as f32 * 0.1, 0.0, 0.0];
            it
        })
        .collect();
    write_meta(&meta, &items[1..]);
    let s = open_content(&db, dim, false, dedup(&meta, false))
        .await
        .unwrap();
    settle(&s).await;
    s.upsert(&items).await.unwrap();
    let hits = s
        .search("", &[1.0, 0.0, 0.0, 0.0], None, 3, -2.0)
        .await
        .unwrap();
    assert_eq!(hits.len(), 2);
    assert!(hits.iter().all(|h| h.content_hash != items[0].content_hash));
    assert!(hits.iter().all(|h| !h.content.is_empty()));
}

/// 检索热路径的回读延迟：同一份数据、同一组查询，正文留在向量库（按 chunk_id 回读）与去重后
/// （按 content_hash 从元数据库回读）交替各跑几轮取中位数。只防止数量级退化（例如退回逐条读取）；
/// 绝对值是 debug 构建下的参考，写到 stderr（不经测试输出捕获，CI 日志里可见）。
#[tokio::test]
async fn readback_latency_meta_vs_local() {
    let dim = 64;
    let rows = 4000;
    let (dl, dd) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let meta = dd.path().join("meta.db");
    let items: Vec<VectorItem> = (0..rows).map(|i| item(i, &blob(i % 50), dim)).collect();
    write_meta(&meta, &items);
    let local = EmbeddedVectorStore::open_with_opts(dl.path().join("v.db"), dim, true, true, false)
        .await
        .unwrap();
    local.upsert(&items).await.unwrap();
    let deduped = EmbeddedVectorStore::open_with_content_opts(
        dd.path().join("v.db"),
        dim,
        true,
        true,
        false,
        dedup(&meta, false),
    )
    .await
    .unwrap();
    settle(&deduped).await;
    deduped.upsert(&items).await.unwrap();
    let queries: Vec<Vec<f32>> = (0..60).map(|i| vecf(7000 + i, dim)).collect();
    for q in &queries[..5] {
        let x = local.search("", q, None, 30, -2.0).await.unwrap();
        let y = deduped.search("", q, None, 30, -2.0).await.unwrap();
        assert_eq!(
            x.iter().map(hit_key).collect::<Vec<_>>(),
            y.iter().map(hit_key).collect::<Vec<_>>()
        );
    }
    // 只测回读本身：同一批 top-30 候选（正文为 chunk_id 占位）反复回读。
    let raw: Vec<Vec<Vec<SearchHit>>> = queries
        .iter()
        .map(|q| {
            let st = local.state.read().unwrap();
            scan_chunks(&st, None, &[normalized(q)], dim, 30, -2.0, false)
        })
        .collect();
    let time_fill = |reader: &ContentReader| {
        let t = Instant::now();
        for hits in &raw {
            let mut probe = hits.clone();
            assert!(reader.fill(&mut probe, false).unwrap());
            assert_eq!(probe[0].len(), 30);
        }
        t.elapsed().as_secs_f64() * 1e6 / raw.len() as f64
    };
    let time_search = |s: &EmbeddedVectorStore| {
        let s = s.clone();
        let queries = queries.clone();
        async move {
            let t = Instant::now();
            for q in &queries {
                let hits = s.search("", q, None, 30, -2.0).await.unwrap();
                assert_eq!(hits.len(), 30);
            }
            t.elapsed().as_secs_f64() * 1e6 / queries.len() as f64
        }
    };
    let (lr, dr) = (local.content_reader(), deduped.content_reader());
    let (mut fill_l, mut fill_d, mut search_l, mut search_d) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for _ in 0..5 {
        fill_l.push(time_fill(&lr));
        fill_d.push(time_fill(&dr));
        search_l.push(time_search(&local).await);
        search_d.push(time_search(&deduped).await);
    }
    let median = |v: &mut Vec<f64>| {
        v.sort_by(f64::total_cmp);
        v[v.len() / 2]
    };
    let (fl, fd, sl, sd) = (
        median(&mut fill_l),
        median(&mut fill_d),
        median(&mut search_l),
        median(&mut search_d),
    );
    let _ = writeln!(
        std::io::stderr(),
        "[vec8] 回读延迟（{rows} 行 × {dim} 维，top-30，中位数，debug 构建）：\
         仅回读 向量库 {fl:.0} µs / 元数据库 {fd:.0} µs；整次检索 向量库 {sl:.0} µs / 元数据库 {sd:.0} µs"
    );
    assert!(fd < fl * 3.0 + 500.0, "回读变慢过多：{fl:.0} -> {fd:.0} µs");
    assert!(sd < sl * 3.0 + 500.0, "检索变慢过多：{sl:.0} -> {sd:.0} µs");
}

/// 延后拉起（装配层按启动顺序安排）：打开时不迁移、读照常走元数据库；拉起后迁移立即进行，VACUUM 等门控放行；
/// 停机让任务退出，欠着的 VACUUM 留到下次启动再做。
#[tokio::test]
async fn deferred_migration_waits_for_gate_and_stops_on_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..1500).map(|i| item(i, &blob(i % 5), dim)).collect();
    write_meta(&meta, &items);
    let reference = {
        let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        snapshot(&s, dim).await
    };
    let deferred = ContentOptions {
        defer_start: true,
        ..dedup(&meta, true)
    };
    let s = open_content(&db, dim, false, deferred).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stat = s.content_stat();
    assert_eq!((stat.state.as_str(), stat.migrated_rows), ("stripping", 0));
    assert_eq!(
        snapshot(&s, dim).await,
        reference,
        "未拉起时照常从元数据库回读"
    );

    let (release, gate) = tokio::sync::oneshot::channel::<()>();
    s.start_content_migration(Some(Box::pin(async move {
        let _ = gate.await;
    })));
    for _ in 0..1000 {
        if s.content_stat().state == "meta" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let stat = s.content_stat();
    assert_eq!(stat.state, "meta");
    assert_eq!(stat.migrated_rows, items.len() as i64);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        s.content_stat().vacuum,
        "pending",
        "门控没放行，不做 VACUUM"
    );
    let started = Instant::now();
    s.shutdown_content_migration().await;
    assert!(started.elapsed() < Duration::from_secs(5), "停机及时返回");
    drop(release);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(s.content_stat().vacuum, "pending");
    assert_eq!(snapshot(&s, dim).await, reference);
    drop(s);

    // 下次启动（不延后）把欠着的 VACUUM 做掉。
    let s = open_content(&db, dim, false, dedup(&meta, true))
        .await
        .unwrap();
    settle(&s).await;
    assert_eq!(s.content_stat().vacuum, "done");
    assert_eq!(snapshot(&s, dim).await, reference);
}

/// 在模拟元数据库里建 `blobs` 表并登记这些 blob（补回正文据此区分孤儿行与缺正文的有效行）。
fn write_meta_blobs(path: &Path, names: &[String]) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch("CREATE TABLE IF NOT EXISTS blobs (blob_name TEXT PRIMARY KEY)")
        .unwrap();
    for name in names {
        conn.execute(
            "INSERT OR IGNORE INTO blobs (blob_name) VALUES (?1)",
            [name],
        )
        .unwrap();
    }
}

/// 模拟 OCE 元数据库的身份：sqlx 迁移表（有它才算 oce 的库）+ `oce_meta` 里的稳定实例标识。
fn write_meta_identity(path: &Path, id: &str) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS _sqlx_migrations (version BIGINT PRIMARY KEY, installed_on TEXT NOT NULL);\
         INSERT OR IGNORE INTO _sqlx_migrations (version, installed_on) VALUES (1, 'x');\
         CREATE TABLE IF NOT EXISTS oce_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    )
    .unwrap();
    conn.execute(
        "INSERT OR REPLACE INTO oce_meta (key, value) VALUES ('instance_id', ?1)",
        [id],
    )
    .unwrap();
}

/// 等后台正文迁移任务退出（补回停在 refilling 时 `settle` 等不到）。
async fn task_done(s: &EmbeddedVectorStore) {
    for _ in 0..1000 {
        if s.content_task_finished() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("正文迁移任务没有退出: {:?}", s.content_stat());
}

/// 关闭去重补回正文时，元数据库缺了部分仍有效（blob 仍登记）的行的正文：不推进到 `local`，保持 `refilling`
/// 并给出缺失行数与原因；blob 已不在元数据库里的孤儿行被删掉、不挡完成。补齐元数据库后下次启动补完、回到 `local`。
#[tokio::test]
async fn refill_with_missing_content_stays_refilling_until_complete() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    // 十个 blob：2 的正文之后从元数据库丢失（blob 仍在）；10 是孤儿（blob 与正文都已不在元数据库，占 10%，低于清理的安全阈值）；其余正常。
    let items: Vec<VectorItem> = (0..30).map(|i| item(i, &blob(1 + i % 10), dim)).collect();
    write_meta(&meta, &items);
    write_meta_blobs(&meta, &(1..=10).map(blob).collect::<Vec<_>>());
    write_meta_identity(&meta, "id-a");
    {
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        drop(s);
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        settle(&s).await;
        assert_eq!(s.content_stat().state, "meta");
        assert!(stored(&db).iter().all(|(_, c)| c.is_empty()));
    }
    // 元数据库：blob 10 整个删掉（孤儿），blob 2 的 chunk 正文丢失。
    {
        let conn = rusqlite::Connection::open(&meta).unwrap();
        conn.execute("DELETE FROM blobs WHERE blob_name = ?1", [blob(10)])
            .unwrap();
        for it in items
            .iter()
            .filter(|it| it.blob_name == blob(2) || it.blob_name == blob(10))
        {
            conn.execute(
                "DELETE FROM chunks WHERE content_hash = ?1",
                [&it.content_hash],
            )
            .unwrap();
        }
    }
    let off = |meta: &Path| ContentOptions {
        meta_db: Some(meta.to_path_buf()),
        dedup: false,
        vacuum: false,
        ..Default::default()
    };
    let s = open_content(&db, dim, false, off(&meta)).await.unwrap();
    task_done(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.state, "refilling", "{stat:?}");
    assert_eq!(stat.read_from, "meta_db");
    assert_eq!(stat.missing_rows, 3, "blob 2 的 3 行缺正文");
    assert_eq!(stat.orphan_rows_deleted, 3, "blob 10 的 3 行是孤儿");
    assert!(stat.last_error.unwrap().contains("refilling"));
    let rows = stored(&db);
    assert_eq!(rows.len(), 27, "孤儿行已删");
    assert_eq!(rows.iter().filter(|(_, c)| c.is_empty()).count(), 3);
    drop(s);
    // 状态与游标都已落盘：重启仍是 refilling，不会把缺正文的库当成补完。
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        assert_eq!(
            kv_get(&conn, META_STATE).unwrap().as_deref(),
            Some("refilling")
        );
        assert_eq!(kv_get(&conn, META_REFILL_MISSING).unwrap(), None);
    }
    // 补齐元数据库里的正文后再启动：补完，回到 local，所有行都有正文。
    write_meta(&meta, &items);
    let s = open_content(&db, dim, false, off(&meta)).await.unwrap();
    settle(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.state, "local", "{stat:?}");
    assert_eq!(stat.missing_rows, 0);
    assert!(stored(&db).iter().all(|(_, c)| !c.is_empty()));
}

/// 正文已去掉之后元数据库被换掉（身份不同）或成了新建的空库：拒绝打开并说明原因，不会读出空正文、
/// 也不会在关闭去重时把「找不到正文」当成补完。
#[tokio::test]
async fn deduped_store_refuses_replaced_or_empty_meta_db() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..10).map(|i| item(i, &blob(1), dim)).collect();
    write_meta(&meta, &items);
    write_meta_identity(&meta, "id-orig");
    {
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        drop(s);
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        settle(&s).await;
        assert_eq!(s.content_stat().state, "meta");
    }
    // 同一个库（例如从备份恢复）：照常打开。
    open_content(&db, dim, false, dedup(&meta, false))
        .await
        .unwrap();

    // 换成另一个库（身份不同），哪怕正文都在。
    let other = dir.path().join("other.db");
    write_meta(&other, &items);
    write_meta_identity(&other, "id-other");
    for options in [
        dedup(&other, false),
        ContentOptions {
            meta_db: Some(other.clone()),
            dedup: false,
            vacuum: false,
            ..Default::default()
        },
    ] {
        let err = open_content(&db, dim, false, options)
            .await
            .err()
            .expect("身份不同应拒绝");
        assert!(err.to_string().contains("不是去掉正文时用的那个"), "{err}");
    }

    // DB_URL 指错、新建出来的空库（没有迁移表也没有正文）。
    let empty = dir.path().join("empty.db");
    rusqlite::Connection::open(&empty)
        .unwrap()
        .execute_batch("CREATE TABLE chunks (content_hash TEXT PRIMARY KEY, content TEXT NOT NULL)")
        .unwrap();
    let blank = tempfile::tempdir().unwrap();
    let db2 = blank.path().join("v.db");
    std::fs::copy(&db, &db2).unwrap();
    let wal = dir.path().join("v.db-wal");
    if wal.exists() {
        std::fs::copy(&wal, blank.path().join("v.db-wal")).unwrap();
    }
    // 去掉身份记录，只靠「元数据库是空的」判定。
    rusqlite::Connection::open(&db2)
        .unwrap()
        .execute("DELETE FROM oce_meta WHERE key = ?1", [META_DB_IDENTITY])
        .unwrap();
    let err = open_content(&db2, dim, false, dedup(&empty, false))
        .await
        .err()
        .expect("空元数据库应拒绝");
    assert!(err.to_string().contains("空的"), "{err}");
}

/// 停机信号一到就调用的 `request_stop_content_migration` 不等待：等门控 / 静默的后台任务随即退出；
/// 之后的 `shutdown_content_migration` 及时返回，且返回时写闸空闲（阻塞线程里没有还在写库的迁移或 VACUUM）。
#[tokio::test]
async fn stop_request_ends_task_and_shutdown_leaves_write_gate_free() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..300).map(|i| item(i, &blob(i % 5), dim)).collect();
    write_meta(&meta, &items);
    {
        let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
    }
    let deferred = ContentOptions {
        defer_start: true,
        ..dedup(&meta, true)
    };
    let s = open_content(&db, dim, false, deferred).await.unwrap();
    let (_release, gate) = tokio::sync::oneshot::channel::<()>();
    s.start_content_migration(Some(Box::pin(async move {
        let _ = gate.await;
    })));
    for _ in 0..1000 {
        if s.content_stat().state == "meta" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(s.content_stat().vacuum, "pending");
    assert!(!s.content_task_finished(), "还在等门控");
    s.request_stop_content_migration();
    for _ in 0..200 {
        if s.content_task_finished() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(s.content_task_finished(), "停机信号后任务随即退出");
    let started = Instant::now();
    s.shutdown_content_migration().await;
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(s.write_gate.try_lock().is_ok(), "写闸空闲");
    assert_eq!(s.content_stat().vacuum, "pending", "VACUUM 留到下次启动");
}

/// 普通迁移批次也受停机信号控制：信号先到时一批都不做（批间检查），迁移状态与游标不动，
/// 停机返回时写闸空闲、没有迁移还在写库；下次启动再正常做完。
#[tokio::test]
async fn stop_request_prevents_next_migration_batch() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let rows = 2500;
    let items: Vec<VectorItem> = (0..rows).map(|i| item(i, &blob(i % 3), dim)).collect();
    write_meta(&meta, &items);
    {
        let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
    }
    let deferred = ContentOptions {
        defer_start: true,
        ..dedup(&meta, false)
    };
    let s = open_content(&db, dim, false, deferred).await.unwrap();
    s.request_stop_content_migration();
    s.start_content_migration(None);
    s.shutdown_content_migration().await;
    assert!(s.content_task_finished());
    assert!(s.write_gate.try_lock().is_ok(), "写闸空闲");
    let stat = s.content_stat();
    assert_eq!(stat.state, "stripping", "没做完：状态留待下次启动");
    assert_eq!(stat.migrated_rows, 0, "停机信号先到，一批都没做");
    drop(s);
    let s = open_content(&db, dim, false, dedup(&meta, false))
        .await
        .unwrap();
    settle(&s).await;
    assert_eq!(s.content_stat().state, "meta");
    assert_eq!(s.content_stat().migrated_rows, rows as i64);
}

/// 向量库里没有记录元数据库身份（旧版本建的库）、正文已在元数据库：能打开，但不做任何破坏性清理——
/// 孤儿向量不删，补回时它们按缺正文处理、保持 `refilling`。
#[tokio::test]
async fn unconfirmed_identity_never_deletes_orphans() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..30).map(|i| item(i, &blob(1 + i % 3), dim)).collect();
    write_meta(&meta, &items);
    write_meta_blobs(&meta, &[blob(1), blob(2), blob(3)]);
    write_meta_identity(&meta, "id-a");
    {
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        drop(s);
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        settle(&s).await;
        assert_eq!(s.content_stat().state, "meta");
    }
    {
        // 从 schema 0 升级时先记录了稳定标识。
        let conn = rusqlite::Connection::open(&db).unwrap();
        assert_eq!(
            kv_get(&conn, META_DB_IDENTITY).unwrap().as_deref(),
            Some("id-a")
        );
        // 抹掉记录，模拟「内容状态已是 meta、没有身份记录」的向量库；元数据库删掉 blob 3（像是错库）。
        conn.execute("DELETE FROM oce_meta WHERE key = ?1", [META_DB_IDENTITY])
            .unwrap();
        let conn = rusqlite::Connection::open(&meta).unwrap();
        conn.execute("DELETE FROM blobs WHERE blob_name = ?1", [blob(3)])
            .unwrap();
        for it in items.iter().filter(|it| it.blob_name == blob(3)) {
            conn.execute(
                "DELETE FROM chunks WHERE content_hash = ?1",
                [&it.content_hash],
            )
            .unwrap();
        }
    }
    let off = ContentOptions {
        meta_db: Some(meta.clone()),
        dedup: false,
        vacuum: false,
        ..Default::default()
    };
    let s = open_content(&db, dim, false, off).await.unwrap();
    task_done(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.state, "refilling", "{stat:?}");
    assert_eq!(stat.orphan_rows_deleted, 0);
    assert_eq!(stat.missing_rows, 10);
    assert_eq!(stored(&db).len(), 30, "没有删任何行");
    let conn = rusqlite::Connection::open(&db).unwrap();
    assert_eq!(kv_get(&conn, META_DB_IDENTITY).unwrap(), None, "不自动绑定");
}

/// 身份完全匹配时元数据库 chunks 为空也能启动（GC 清空后崩溃留下的合法空库），但孤儿占比 100% 超过安全阈值，
/// 判定疑似配置错误：不清孤儿（宁可留着）、报表给出原因；孤儿占比低于阈值时才清理，并同步内存向量表。
#[tokio::test]
async fn matched_identity_sweeps_only_below_orphan_ratio_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    // 10 个 blob、每个 3 行。
    let items: Vec<VectorItem> = (0..30).map(|i| item(i, &blob(1 + i % 10), dim)).collect();
    write_meta(&meta, &items);
    write_meta_identity(&meta, "id-b");
    {
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        PathSearchStore::insert(
            &s,
            &[PathDoc {
                path_id: "p1".into(),
                blob_name: blob(1),
                path: "a.rs".into(),
                path_document: "a.rs".into(),
                path_vector: vecf(99, dim),
                embed_key: None,
            }],
        )
        .await
        .unwrap();
        drop(s);
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        settle(&s).await;
    }
    // 元数据库里只剩 1 个 blob（孤儿 90%）：身份匹配、启动成功，但拒绝清理。
    let all_blobs: Vec<String> = (1..=10).map(blob).collect();
    {
        let conn = rusqlite::Connection::open(&meta).unwrap();
        conn.execute("DELETE FROM blobs WHERE blob_name <> ?1", [blob(1)])
            .unwrap();
    }
    let s = open_content(&db, dim, false, dedup(&meta, false))
        .await
        .expect("身份匹配的库应能启动");
    task_done(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.orphan_rows_deleted, 0);
    assert!(
        stat.sweep_skipped
            .as_deref()
            .unwrap_or("")
            .contains("安全阈值"),
        "{stat:?}"
    );
    assert_eq!(stored(&db).len(), 30, "一行都没删");
    assert_eq!(s.stats().await.unwrap().collections[0].rows, 30);
    drop(s);

    // 只丢 2 个 blob（孤儿 20% 以内，这里 6 行 = 20%，不超过）：清理，路径向量与内存表一并同步。
    write_meta_blobs(&meta, &all_blobs[..8]);
    let s = open_content(&db, dim, false, dedup(&meta, false))
        .await
        .unwrap();
    task_done(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.sweep_skipped, None, "{stat:?}");
    assert_eq!(stat.orphan_rows_deleted, 6, "blob 9、10 各 3 行");
    assert_eq!(stored(&db).len(), 24);
    assert_eq!(s.stats().await.unwrap().collections[0].rows, 24);
    let hits = s
        .search("", &items[8].dense_vector, Some(&[blob(9)]), 5, -2.0)
        .await
        .unwrap();
    assert!(hits.is_empty(), "内存表已同步");
}

/// 同样是空 chunks，但向量库没有身份记录（像是 DB_URL 指错）：仍然拒绝，不删任何东西。
#[tokio::test]
async fn unknown_identity_with_empty_meta_still_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..10).map(|i| item(i, &blob(1), dim)).collect();
    write_meta(&meta, &items);
    write_meta_identity(&meta, "id-c");
    {
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        drop(s);
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        settle(&s).await;
    }
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute("DELETE FROM oce_meta WHERE key = ?1", [META_DB_IDENTITY])
        .unwrap();
    rusqlite::Connection::open(&meta)
        .unwrap()
        .execute_batch("DELETE FROM chunks")
        .unwrap();
    let err = open_content(&db, dim, false, dedup(&meta, false))
        .await
        .err()
        .expect("应拒绝");
    assert!(err.to_string().contains("空的"), "{err}");
    assert_eq!(stored(&db).len(), 10);
}

/// 补回正文宣布完成之前做全表核验：游标已在末尾（例如旧版本跳过缺失正文后留下的非零游标）、
/// 前面却还有空正文行时，不回到 local，游标归零、保持 refilling 重补一遍。
#[tokio::test]
async fn refill_final_check_catches_rows_behind_stale_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..30).map(|i| item(i, &blob(1 + i % 3), dim)).collect();
    write_meta(&meta, &items);
    write_meta_blobs(&meta, &[blob(1), blob(2), blob(3)]);
    write_meta_identity(&meta, "id-d");
    {
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        drop(s);
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        settle(&s).await;
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        kv_set(&conn, META_STATE, Some("refilling")).unwrap();
        kv_set(&conn, META_CURSOR, Some("1000000")).unwrap();
    }
    let off = ContentOptions {
        meta_db: Some(meta.clone()),
        dedup: false,
        vacuum: false,
        ..Default::default()
    };
    let s = open_content(&db, dim, false, off.clone()).await.unwrap();
    task_done(&s).await;
    assert_eq!(
        s.content_stat().state,
        "refilling",
        "{:?}",
        s.content_stat()
    );
    assert!(
        stored(&db).iter().all(|(_, c)| c.is_empty()),
        "游标之前的行没被补"
    );
    drop(s);
    // 游标已归零：下一次启动完整补一遍。
    let s = open_content(&db, dim, false, off).await.unwrap();
    settle(&s).await;
    assert_eq!(s.content_stat().state, "local");
    assert!(stored(&db).iter().all(|(_, c)| !c.is_empty()));
}

/// 生产（`3e2e8da`）形态的向量库：schema 0、没有 `oce_meta`、各行都带正文。
fn write_schema0_vector_db(db: &Path, items: &[VectorItem]) {
    let conn = rusqlite::Connection::open(db).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE chunks (chunk_id TEXT PRIMARY KEY, content_hash TEXT NOT NULL, \
         content TEXT NOT NULL, blob_name TEXT NOT NULL, path TEXT NOT NULL, \
         start_line INTEGER NOT NULL, end_line INTEGER NOT NULL, vector BLOB NOT NULL);
         CREATE INDEX idx_chunks_blob ON chunks(blob_name);
         CREATE TABLE paths (path_id TEXT PRIMARY KEY, blob_name TEXT NOT NULL, \
         path TEXT NOT NULL, path_document TEXT NOT NULL, vector BLOB NOT NULL);
         CREATE INDEX idx_paths_blob ON paths(blob_name);",
    )
    .unwrap();
    for it in items {
        conn.execute(
            "INSERT INTO chunks (chunk_id, content_hash, content, blob_name, path, start_line, end_line, vector) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            rusqlite::params![
                it.chunk_id,
                it.content_hash,
                it.content,
                it.blob_name,
                it.path,
                it.start_line,
                it.end_line,
                encode_vector(&it.dense_vector)
            ],
        )
        .unwrap();
    }
}

fn recorded_identity(db: &Path) -> Option<String> {
    let conn = rusqlite::Connection::open(db).unwrap();
    kv_get(&conn, META_DB_IDENTITY).unwrap()
}

/// 真实生产路径：schema 0、正文在向量库、没有任何身份记录，配对正确的元数据库（blob 都登记、正文都在）：
/// 关联核验通过 → 记录元数据库的 UUID 身份、去掉正文、检索结果与去重前逐位相同。
#[tokio::test]
async fn production_schema0_first_upgrade_binds_after_association_check() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..120).map(|i| item(i, &blob(i % 12), dim)).collect();
    write_meta(&meta, &items);
    write_schema0_vector_db(&db, &items);
    let reference = {
        let local = dir.path().join("ref.db");
        std::fs::copy(&db, &local).unwrap();
        let s = EmbeddedVectorStore::open_with_opts(&local, dim, false, false, false)
            .await
            .unwrap();
        snapshot(&s, dim).await
    };
    let s = open_content(&db, dim, false, dedup(&meta, false))
        .await
        .unwrap();
    settle(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.state, "meta", "{stat:?}");
    assert_eq!(stat.bind_blocked, None);
    assert_eq!(stat.sweep_skipped, None);
    assert!(stored(&db).iter().all(|(_, c)| c.is_empty()));
    assert_eq!(snapshot(&s, dim).await, reference);
    let id = recorded_identity(&db).expect("已绑定");
    assert_eq!(
        meta_identity(&meta, false).unwrap().as_deref(),
        Some(id.as_str())
    );
    assert!(!is_legacy_identity(&id));
}

/// 生产路径配错元数据库：配成新建的空库、或别的非空 OCE 库（blob 对不上）。关联核验不过：保持 local、
/// 不记录身份、不去正文、不删任何向量，原因进报表，服务照常启动、检索不受影响；恢复正确的元数据库后正常升级。
#[tokio::test]
async fn production_schema0_wrong_meta_db_never_strips_or_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let (db, good) = (dir.path().join("v.db"), dir.path().join("good.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..60).map(|i| item(i, &blob(i % 6), dim)).collect();
    write_meta(&good, &items);
    write_schema0_vector_db(&db, &items);

    // 新建的空元数据库（DB_URL 指错时正常启动会建出来）。
    let empty = dir.path().join("empty.db");
    write_meta(&empty, &[]);
    // 另一个非空库：只有 1 个与向量库相同的 blob，其余是别人的。
    let other = dir.path().join("other.db");
    let foreign: Vec<VectorItem> = (0..30)
        .map(|i| item(1000 + i, &blob(100 + i % 5), dim))
        .collect();
    write_meta(&other, &foreign);
    write_meta(&other, &items[..1]);

    for wrong in [&empty, &other] {
        let s = open_content(&db, dim, false, dedup(wrong, false))
            .await
            .unwrap();
        task_done(&s).await;
        let stat = s.content_stat();
        assert_eq!(stat.state, "local", "{stat:?}");
        assert!(stat.bind_blocked.is_some(), "{stat:?}");
        assert_eq!(stat.orphan_rows_deleted, 0);
        assert_eq!(stored(&db).len(), 60);
        assert!(stored(&db).iter().all(|(_, c)| !c.is_empty()), "没去正文");
        assert_eq!(recorded_identity(&db), None, "不记录身份");
        let hits = s
            .search("", &items[0].dense_vector, None, 3, -2.0)
            .await
            .unwrap();
        assert_eq!(hits[0].content, items[0].content, "检索不受影响");
    }
    // 恢复正确的元数据库：正常升级。
    let s = open_content(&db, dim, false, dedup(&good, false))
        .await
        .unwrap();
    settle(&s).await;
    assert_eq!(s.content_stat().state, "meta");
    assert!(recorded_identity(&db).is_some());
}

/// 元数据库身份写不进去（这里让 `oce_meta` 是个视图）：不得进入 stripping，新写入仍带正文。
#[tokio::test]
async fn meta_identity_write_failure_stays_local() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..20).map(|i| item(i, &blob(i % 4), dim)).collect();
    write_meta(&meta, &items);
    rusqlite::Connection::open(&meta)
        .unwrap()
        .execute_batch("CREATE VIEW oce_meta AS SELECT 'k' AS key, 'v' AS value")
        .unwrap();
    write_schema0_vector_db(&db, &items);
    let s = open_content(&db, dim, false, dedup(&meta, false))
        .await
        .unwrap();
    task_done(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.state, "local", "{stat:?}");
    assert!(stat.bind_blocked.unwrap().contains("身份"));
    let fresh = item(500, &blob(1), dim);
    s.upsert(std::slice::from_ref(&fresh)).await.unwrap();
    assert!(
        stored(&db)
            .iter()
            .any(|(id, c)| id == &fresh.chunk_id && !c.is_empty()),
        "新写入仍带正文"
    );
    assert_eq!(recorded_identity(&db), None);
}

/// 向量库已记录了不同的 UUID 身份、正文仍在向量库（补回过的库）：不静默覆盖，保持 local。
#[tokio::test]
async fn local_store_with_different_recorded_identity_is_not_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..20).map(|i| item(i, &blob(i % 4), dim)).collect();
    write_meta(&meta, &items);
    write_meta_identity(&meta, "id-new");
    write_schema0_vector_db(&db, &items);
    {
        let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
            .await
            .unwrap();
        drop(s);
        let conn = rusqlite::Connection::open(&db).unwrap();
        kv_set(&conn, META_DB_IDENTITY, Some("id-old")).unwrap();
    }
    let s = open_content(&db, dim, false, dedup(&meta, false))
        .await
        .unwrap();
    task_done(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.state, "local");
    assert!(stat.bind_blocked.unwrap().contains("拒绝覆盖"));
    assert_eq!(recorded_identity(&db).as_deref(), Some("id-old"));
    assert!(stored(&db).iter().all(|(_, c)| !c.is_empty()));
}

/// `98b77ac` 记录的是迁移时间戳身份：视为未知身份，正确的元数据库经关联核验后换成 UUID 身份、照常启动；
/// 配错的元数据库则保持未确认（不清孤儿），而不是当成换库拒绝启动。
#[tokio::test]
async fn legacy_timestamp_identity_is_rebound_after_association_check() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..30).map(|i| item(i, &blob(i % 5), dim)).collect();
    write_meta(&meta, &items);
    {
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        drop(s);
        let s = open_content(&db, dim, false, dedup(&meta, false))
            .await
            .unwrap();
        settle(&s).await;
        assert_eq!(s.content_stat().state, "meta");
    }
    let stamp = "2026-12-13 12:00:00";
    assert!(is_legacy_identity(stamp));
    assert!(!is_legacy_identity("0a1b2c3d-1111-2222-3333-444455556666"));
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        kv_set(&conn, META_DB_IDENTITY, Some(stamp)).unwrap();
    }
    // 配错的库（blob 对不上）：能打开、未确认、不换身份。
    let wrong = dir.path().join("wrong.db");
    let foreign: Vec<VectorItem> = (0..10)
        .map(|i| item(2000 + i, &blob(50 + i), dim))
        .collect();
    write_meta(&wrong, &foreign);
    let s = open_content(&db, dim, false, dedup(&wrong, false))
        .await
        .unwrap();
    task_done(&s).await;
    assert!(s.content_stat().sweep_skipped.is_some());
    assert_eq!(recorded_identity(&db).as_deref(), Some(stamp));
    drop(s);
    // 正确的库：换成 UUID 身份、确认。
    let s = open_content(&db, dim, false, dedup(&meta, false))
        .await
        .unwrap();
    task_done(&s).await;
    let stat = s.content_stat();
    assert_eq!(stat.state, "meta");
    assert_eq!(stat.bind_blocked, None);
    assert_eq!(stat.sweep_skipped, None);
    let id = recorded_identity(&db).unwrap();
    assert_eq!(meta_identity(&meta, false).unwrap(), Some(id));
}

/// 补回遇到「行已消失」（累计缺失的行后来被 GC 删掉）不会卡住：完成与否以事务内实际剩余的空正文行为准。
#[tokio::test]
async fn refill_completes_when_missing_rows_vanished_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let (db, meta) = (dir.path().join("v.db"), dir.path().join("meta.db"));
    let dim = 4;
    let items: Vec<VectorItem> = (0..2500).map(|i| item(i, &blob(i % 5), dim)).collect();
    write_meta(&meta, &items);
    // 向量库：全部空正文（已去重）、状态 refilling；元数据库缺前两行的正文（blob 仍登记）。
    {
        let s = EmbeddedVectorStore::open_with_opts(&db, dim, false, false, false)
            .await
            .unwrap();
        s.upsert(&items).await.unwrap();
        drop(s);
        let conn = open_writer(&db).unwrap();
        conn.execute("UPDATE chunks SET content = ''", []).unwrap();
        kv_set(&conn, META_STATE, Some("refilling")).unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&meta).unwrap();
        for it in &items[..2] {
            conn.execute(
                "DELETE FROM chunks WHERE content_hash = ?1",
                [&it.content_hash],
            )
            .unwrap();
        }
    }
    let mut conn = open_writer(&db).unwrap();
    let pool = ReaderPool::new(meta.clone());
    // 第一批（非最后）遇到 2 行缺正文。
    let first = migrate_batch(&mut conn, &pool, ContentState::Refilling, 0, 1000, false).unwrap();
    assert_eq!(first.missing, 2);
    // 这两行被 GC 删掉了。
    conn.execute(
        "DELETE FROM chunks WHERE chunk_id IN (?1, ?2)",
        [&items[0].chunk_id, &items[1].chunk_id],
    )
    .unwrap();
    let rest = migrate_batch(&mut conn, &pool, ContentState::Refilling, 1000, 2500, true).unwrap();
    assert!(rest.done && rest.stalled.is_none(), "{rest:?}");
    assert_eq!(kv_get(&conn, META_STATE).unwrap().as_deref(), Some("local"));
}
