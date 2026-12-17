//! 标识符出现位置召回的集成测试：SQLite 临时文件库；PostgreSQL 仅在设置 `OCE_TEST_PG_URL` 时运行。

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use oce_core::blob::Blob;
use oce_core::chunk::{Chunk, ChunkRef, sha256_hex};
use oce_core::ports::{IdentSearchStore, UnitOfWorkFactory};
use oce_core::search::IdentTerm;
use oce_db::DbPool;

use crate::{SqlIdentSearchStore, SqlUnitOfWorkFactory};

static SEQ: AtomicU64 = AtomicU64::new(0);

async fn sqlite_pool() -> DbPool {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!("oce-ident-test-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite+aiosqlite:///{}", path.display());
    oce_db::connect_and_migrate(&url, 4, 0).await.unwrap()
}

/// 测试用 blob 名：带标签避免 PG 共享库里互相干扰。
fn bname(tag: &str, i: usize) -> String {
    sha256_hex(format!("ident-{tag}-{i}").as_bytes())
}

/// (路径, 正文)；每个文件一个 blob、一个 chunk。
async fn seed(pool: &DbPool, tag: &str, start: usize, files: &[(String, String)]) -> Vec<String> {
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let uow = factory.begin().await.unwrap();
    let mut names = Vec::new();
    for (offset, (path, content)) in files.iter().enumerate() {
        let lines = u32::try_from(content.lines().count().max(1)).unwrap();
        let chunk = Chunk::new("", content.as_str(), 1, lines, None).unwrap();
        uow.chunks()
            .save_many(std::slice::from_ref(&chunk))
            .await
            .unwrap();
        let name = bname(tag, start + offset);
        let mut blob = Blob::new(name.clone(), path.as_str()).unwrap();
        blob.add_chunk(ChunkRef::new(chunk.content_hash.clone(), 1, lines).unwrap());
        uow.blobs().save_many(&[blob]).await.unwrap();
        names.push(name);
    }
    uow.commit().await.unwrap();
    names
}

fn terms(items: &[&str]) -> Vec<IdentTerm> {
    items.iter().map(|s| IdentTerm::strong(*s)).collect()
}

fn paths(hits: &[oce_core::search::SearchHit]) -> Vec<&str> {
    hits.iter().map(|h| h.path.as_str()).collect()
}

/// 双方言共用：子串命中引用、scope 过滤、增量与跨进程可见。
async fn substring_scope_and_incremental(pool: DbPool, tag: &str, needle: &str) {
    // needle 形如 `QzBCryptTag`：只出现在 JmsfQz...ServiceImpl 与引用处，大小写不敏感的子串。
    let store = SqlIdentSearchStore::new(pool.clone());
    let files = vec![
        (
            "svc/JmsfImpl.java".to_owned(),
            format!(
                "public class Jmsf{needle}ServiceImpl implements PasswordService {{\n  void hash() {{}}\n}}"
            ),
        ),
        (
            "web/Login.java".to_owned(),
            format!("class Login {{ void f() {{ new Jmsf{needle}ServiceImpl().hash(); }} }}"),
        ),
        (
            "web/Other.java".to_owned(),
            "class Other { int x; }".to_owned(),
        ),
        (
            "out/OutOfScope.java".to_owned(),
            format!("class OutOfScope {{ {needle} y; }}"),
        ),
    ];
    let names = seed(&pool, tag, 0, &files).await;
    store.sync_now().await.unwrap();
    let scope: Vec<String> = names[..3].to_vec();

    // 小写写法也能命中，含引用（Login.java 只是引用）；scope 外的文件不出现。
    let lower = needle.to_ascii_lowercase();
    let recall = store
        .search_ident(&terms(&[lower.as_str()]), &scope, 10, 2)
        .await
        .unwrap();
    assert!(recall.index_pending.is_none());
    let found: BTreeSet<&str> = paths(&recall.hits).into_iter().collect();
    assert_eq!(
        found,
        BTreeSet::from(["svc/JmsfImpl.java", "web/Login.java"]),
        "{found:?}"
    );
    assert!(recall.hits.iter().all(|h| !h.content.is_empty()));
    // 文件名含标识符的排在前面。
    assert_eq!(recall.hits[0].path, "svc/JmsfImpl.java");

    // 增量：新 chunk 提交后，下一次查询（指纹变化）就能看到；另一个 store 实例（模拟别的进程）同样。
    let more = seed(
        &pool,
        tag,
        10,
        &[(
            "web/Fresh.java".to_owned(),
            format!("class Fresh {{ Jmsf{needle}ServiceImpl z; }}"),
        )],
    )
    .await;
    let mut wider = scope.clone();
    wider.extend(more);
    for s in [&store, &SqlIdentSearchStore::new(pool.clone())] {
        let recall = s
            .search_ident(&terms(&[lower.as_str()]), &wider, 10, 2)
            .await
            .unwrap();
        assert!(recall.index_pending.is_none(), "{:?}", recall.index_pending);
        assert!(
            paths(&recall.hits).contains(&"web/Fresh.java"),
            "{:?}",
            paths(&recall.hits)
        );
    }
}

#[tokio::test]
async fn sqlite_substring_scope_and_incremental() {
    substring_scope_and_incremental(sqlite_pool().await, "sub", "QzBCryptSqlite").await;
}

#[tokio::test]
async fn postgres_substring_scope_and_incremental_when_configured() {
    let Ok(url) = std::env::var("OCE_TEST_PG_URL") else {
        return;
    };
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    let tag = format!("pg-{}", std::process::id());
    substring_scope_and_incremental(pool, &tag, &format!("QzBCryptPg{}", std::process::id())).await;
}

/// 注解「处理用法」排在只是贴了注解的业务代码前面；Controller 再多也挤不满候选池。
async fn annotation_handlers_first(pool: DbPool, tag: &str, ann: &str) {
    let mut files: Vec<(String, String)> = (0..80)
        .map(|i| {
            (
                format!("web/Ctl{i}.java"),
                format!("@RestController\npublic class Ctl{i} {{\n  @{ann}\n  @GetMapping(\"/x{i}\")\n  String x() {{ return \"\"; }}\n}}"),
            )
        })
        .collect();
    files.push((
        "cfg/GlobalConfigure.java".to_owned(),
        format!("class GlobalConfigure {{ boolean skip(Method m) {{ return m.isAnnotationPresent({ann}.class); }} }}"),
    ));
    files.push((
        "anno/Def.java".to_owned(),
        format!("public @interface {ann} {{}}"),
    ));
    files.push((
        "proc/Processor.java".to_owned(),
        format!("class Processor {{ void p(Method m) {{ var a = m.getAnnotation({ann}.class); if (x instanceof {ann}) {{}} }} }}"),
    ));
    files.push(("CLAUDE.md".to_owned(), format!("使用 @{ann} 放行接口")));
    let names = seed(&pool, tag, 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();

    let recall = store
        .search_ident(&terms(&[format!("@{ann}").as_str()]), &names, 10, 2)
        .await
        .unwrap();
    let ranked = paths(&recall.hits);
    // 80 个只贴注解的 Controller 与文档都不进入通道输出，交给融合的只有定义/处理类。
    assert_eq!(recall.hits.len(), 3, "{ranked:?}");
    let top3: BTreeSet<&str> = ranked[..3].iter().copied().collect();
    assert_eq!(
        top3,
        BTreeSet::from([
            "anno/Def.java",
            "cfg/GlobalConfigure.java",
            "proc/Processor.java"
        ]),
        "{ranked:?}"
    );
    // 注解贴在 80/84 个文件上（常见），但定义/处理用法只有 3 个文件：保底只取这些，贴注解的 Controller 永远不是保底候选。
    let reserved: Vec<&str> = recall
        .reserved
        .iter()
        .flat_map(|g| g.hits.iter())
        .map(|h| h.path.as_str())
        .collect();
    assert_eq!(reserved.len(), 3, "{reserved:?}");
    assert!(reserved.iter().all(|p| top3.contains(p)), "{reserved:?}");
    assert!(
        recall
            .reserved
            .iter()
            .flat_map(|g| g.hits.iter())
            .all(|h| !h.content.is_empty())
    );
    assert_eq!(ranked.iter().collect::<BTreeSet<_>>().len(), ranked.len());
    assert!(
        ranked
            .iter()
            .all(|p| !p.starts_with("web/") && *p != "CLAUDE.md")
    );
}

#[tokio::test]
async fn sqlite_annotation_handlers_first() {
    annotation_handlers_first(sqlite_pool().await, "anno", "QzIgnoreSqlite").await;
}

#[tokio::test]
async fn postgres_annotation_handlers_first_when_configured() {
    let Ok(url) = std::env::var("OCE_TEST_PG_URL") else {
        return;
    };
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    let pid = std::process::id();
    annotation_handlers_first(pool, &format!("pg-anno-{pid}"), &format!("QzIgnorePg{pid}")).await;
}

#[tokio::test]
async fn multiple_selective_identifiers_are_reserved_and_common_words_are_not() {
    let pool = sqlite_pool().await;
    // 100 个文件：SM4 出现在 6 个，BCrypt 只在 1 个，Feign 出现在 40 个（常见词）。
    let mut files: Vec<(String, String)> = (0..100)
        .map(|i| (format!("src/F{i}.java"), format!("class F{i} {{}}")))
        .collect();
    for (i, file) in files.iter_mut().enumerate().take(6) {
        file.1 = format!("class F{i} {{ void sm4_{i}() {{ SM4 sm4; SM4 sm4b; }} }}");
    }
    files[50].1 = "class JmsfBCryptServiceImpl {}".to_owned();
    files[50].0 = "src/JmsfBCryptServiceImpl.java".to_owned();
    for (i, file) in files.iter_mut().enumerate().skip(60) {
        file.1 = format!("class F{i} {{ Feign feign; }}");
    }
    let names = seed(&pool, "sel", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();

    let recall = store
        .search_ident(&terms(&["SM4", "BCrypt"]), &names, 5, 2)
        .await
        .unwrap();
    assert!(
        paths(&recall.hits).contains(&"src/JmsfBCryptServiceImpl.java"),
        "{:?}",
        paths(&recall.hits)
    );
    assert_eq!(recall.reserve, ["sm4", "bcrypt"]);
    assert!((recall.weight_scale - 1.0).abs() < 1e-9);

    // Feign 命中 40% 的文件：权重大幅下降、不参与保底；与稀有词混用时也不保底（只剩一个选择性标识符）。
    let recall = store
        .search_ident(&terms(&["Feign", "BCrypt"]), &names, 5, 2)
        .await
        .unwrap();
    // Feign 太常见不保底；BCrypt 单独仍保底，且保底候选来自通道排序（带正文）。
    assert_eq!(recall.reserve, ["bcrypt"]);
    assert!(
        recall
            .reserved
            .iter()
            .flat_map(|g| g.hits.iter())
            .any(|h| h.path == "src/JmsfBCryptServiceImpl.java" && !h.content.is_empty())
    );
    let only_feign = store
        .search_ident(&terms(&["Feign"]), &names, 5, 2)
        .await
        .unwrap();
    assert!(only_feign.weight_scale < 0.5, "{}", only_feign.weight_scale);
    assert!(only_feign.reserve.is_empty());
    // 低置信线索：权重再减半，且超过 20% 文件直接丢弃。
    let weak = store
        .search_ident(&[IdentTerm::weak("Feign")], &names, 5, 2)
        .await
        .unwrap();
    assert!(weak.hits.is_empty());
    let weak_rare = store
        .search_ident(&[IdentTerm::weak("Jmsfbcryptserviceimpl")], &names, 5, 2)
        .await
        .unwrap();
    assert_eq!(weak_rare.hits.len(), 1);
    assert!((weak_rare.weight_scale - 0.5).abs() < 1e-9);
    assert!(weak_rare.reserve.is_empty());
}

#[tokio::test]
async fn not_ready_is_reported_not_silently_empty() {
    let pool = sqlite_pool().await;
    let names = seed(
        &pool,
        "pending",
        0,
        &[("a/Foo.java".to_owned(), "class FooBarQux {}".to_owned())],
    )
    .await;
    // 等待上限为 0：首次构建来不及完成，必须明确返回 index_pending，而不是静默空结果。
    let store = SqlIdentSearchStore::new(pool.clone()).with_ready_wait(Duration::ZERO);
    let recall = store
        .search_ident(&terms(&["FooBarQux"]), &names, 5, 2)
        .await
        .unwrap();
    assert!(recall.index_pending.is_some());
    // 构建完成后恢复正常（命中为空也不是 pending）。
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["FooBarQux"]), &names, 5, 2)
        .await
        .unwrap();
    assert!(recall.index_pending.is_none());
    assert_eq!(recall.hits.len(), 1);
    let none = store
        .search_ident(&terms(&["NotThereAtAll"]), &names, 5, 2)
        .await
        .unwrap();
    assert!(none.index_pending.is_none() && none.hits.is_empty());
}

#[tokio::test]
async fn deletion_keeps_old_index_usable_and_rebuild_drops_stale_entries() {
    let pool = sqlite_pool().await;
    let files: Vec<(String, String)> = (0..6)
        .map(|i| {
            (
                format!("f/File{i}.java"),
                format!("class File{i} {{ QzMarkerAlpha m; }}"),
            )
        })
        .collect();
    let names = seed(&pool, "del", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool.clone());
    store.sync_now().await.unwrap();
    // 删除最后一个 blob（模拟 GC）：指纹回退，旧索引继续可用，scope 过滤保证残留条目不进入结果。
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let uow = factory.begin().await.unwrap();
    uow.blobs().delete_many(&names[5..]).await.unwrap();
    uow.commit().await.unwrap();
    let recall = store
        .search_ident(&terms(&["QzMarkerAlpha"]), &names[..5], 20, 2)
        .await
        .unwrap();
    assert!(recall.index_pending.is_none());
    assert_eq!(recall.hits.len(), 5, "{:?}", paths(&recall.hits));
    // 被删 blob 即使还在 scope 里（调用方传了旧名单）也不会被返回。
    let recall = store
        .search_ident(&terms(&["QzMarkerAlpha"]), &names, 20, 2)
        .await
        .unwrap();
    assert!(!recall.hits.iter().any(|h| h.blob_name == names[5]));
    // 显式同步触发整体重建，结果不变。
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["QzMarkerAlpha"]), &names[..5], 20, 2)
        .await
        .unwrap();
    assert_eq!(recall.hits.len(), 5);
}

/// 签名表的条目总数（各段 `n` 之和）。
async fn sig_entries(pool: &DbPool) -> i64 {
    const SQL: &str = "SELECT CAST(COALESCE(SUM(n), 0) AS BIGINT) FROM ident_sig_segs";
    match pool {
        DbPool::Sqlite(p) => sqlx::query_scalar(SQL).fetch_one(p).await.unwrap(),
        DbPool::Postgres(p) => sqlx::query_scalar(SQL).fetch_one(p).await.unwrap(),
    }
}

/// 增量同步只追加首次出现的内容：新 blob 引用已有签名的 chunk（增量同步改了文件、其余片段不变，
/// 或同一份代码换了路径）时不再重复追加；按内容定位仍能找到新旧两个文件。
#[tokio::test]
async fn incremental_sync_does_not_repeat_existing_content() {
    let pool = sqlite_pool().await;
    let shared = "class Shared { QzSharedMarker s; }".to_owned();
    let mut names = seed(
        &pool,
        "dup",
        0,
        &[
            ("a/Shared.java".to_owned(), shared.clone()),
            ("a/B.java".to_owned(), "class B { QzOnlyB b; }".to_owned()),
            ("a/C.java".to_owned(), "class C { QzOnlyC c; }".to_owned()),
        ],
    )
    .await;
    let store = SqlIdentSearchStore::new(pool.clone());
    store.sync_now().await.unwrap();
    assert_eq!(sig_entries(&pool).await, 3);

    names.extend(
        seed(
            &pool,
            "dup",
            10,
            &[
                ("b/Shared.java".to_owned(), shared.clone()),
                ("b/D.java".to_owned(), "class D { QzOnlyD d; }".to_owned()),
            ],
        )
        .await,
    );
    let added = store.sync_now().await.unwrap();
    assert_eq!(added, 1, "只有 D 是新内容");
    assert_eq!(sig_entries(&pool).await, 4);

    let recall = store
        .search_ident(&terms(&["QzSharedMarker"]), &names, 10, 2)
        .await
        .unwrap();
    let found: BTreeSet<&str> = paths(&recall.hits).into_iter().collect();
    assert_eq!(found, BTreeSet::from(["a/Shared.java", "b/Shared.java"]));
    let recall = store
        .search_ident(&terms(&["QzOnlyD"]), &names, 10, 2)
        .await
        .unwrap();
    assert_eq!(paths(&recall.hits), vec!["b/D.java"]);

    // 删掉 D（最大 id，指纹回退 → 整体重建，D 的条目随之消失），再以新 blob 上传同样的内容：
    // 更早的行已不存在，按「首次出现」照常追加，能召回。
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let uow = factory.begin().await.unwrap();
    uow.blobs().delete_many(&names[4..]).await.unwrap();
    uow.commit().await.unwrap();
    store.sync_now().await.unwrap();
    assert_eq!(sig_entries(&pool).await, 3);
    let again = seed(
        &pool,
        "dup",
        20,
        &[("c/D.java".to_owned(), "class D { QzOnlyD d; }".to_owned())],
    )
    .await;
    assert_eq!(store.sync_now().await.unwrap(), 1);
    let recall = store
        .search_ident(&terms(&["QzOnlyD"]), &again, 10, 2)
        .await
        .unwrap();
    assert_eq!(paths(&recall.hits), vec!["c/D.java"]);
}

/// 删掉大量 chunk 而没有新写入（最大 id 不变，走「水位 = 指纹」分支）时，残留条目超过
/// 「chunk 数 × 1.25 + 1000」就整体重建，恰好等于不重建；开始监听之前的同步不做这种整理。
#[tokio::test]
async fn stale_entries_trigger_rebuild_without_new_rows() {
    let pool = sqlite_pool().await;
    let files: Vec<(String, String)> = (0..1_300)
        .map(|i| {
            (
                format!("s/F{i}.java"),
                format!("class F{i} {{ int qzstale{i}; }}"),
            )
        })
        .collect();
    let names = seed(&pool, "stale", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool.clone());
    store.sync_now().await.unwrap();
    assert_eq!(sig_entries(&pool).await, 1_300);
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let delete = |range: std::ops::Range<usize>| {
        let (factory, names) = (&factory, &names);
        async move {
            let uow = factory.begin().await.unwrap();
            uow.blobs().delete_many(&names[range]).await.unwrap();
            uow.commit().await.unwrap();
        }
    };

    // 删前 1060 个（连同不再被引用的 chunk）：最后几行还在，MAX(id) 不变。剩 240：240 + 60 + 1000 = 1300，不重建。
    delete(0..1_060).await;
    store.sync_now().await.unwrap();
    assert_eq!(sig_entries(&pool).await, 1_300);

    // 再删 1 个，剩 239：239 + 59 + 1000 = 1298 < 1300（旧的 2 倍阈值 1478 不会触发）。
    delete(1_060..1_061).await;
    store.sync_before_listen().await.unwrap();
    assert_eq!(sig_entries(&pool).await, 1_300, "监听前的同步不整理");
    store.sync_now().await.unwrap();
    assert_eq!(sig_entries(&pool).await, 239, "超过阈值应重建");

    let recall = store
        .search_ident(&terms(&["qzstale1250"]), &names[1_061..], 5, 2)
        .await
        .unwrap();
    assert!(recall.index_pending.is_none());
    assert_eq!(paths(&recall.hits), vec!["s/F1250.java"]);
}

/// 整体重建做到一半（新一代已写出部分段、还没切换）时扫描只看旧一代：新旧同时可见会重复计数、挤掉候选名额。
/// 模拟：把现有段复制成段号 +100 的「新一代」并写入标记，再删掉旧一代的列。
/// - 标记在时扫描只看旧一代（段 1），新一代即使列齐全也不参与：什么都召回不到；
/// - 下一次同步（含开始监听之前的那次）发现遗留标记：删掉标记之后的段并作废水位，完整重建，
///   旧一代、半成品与标记一起清掉，只剩一份完整签名，水位与行数照常写回。
#[tokio::test]
async fn half_built_generation_is_ignored_and_rebuilt_after_interruption() {
    let pool = sqlite_pool().await;
    let names = seed(
        &pool,
        "gen",
        0,
        &[
            (
                "g/A.java".to_owned(),
                "class A { QzGenMarker a; }".to_owned(),
            ),
            ("g/B.java".to_owned(), "class B { int other; }".to_owned()),
        ],
    )
    .await;
    let store = SqlIdentSearchStore::new(pool.clone());
    store.sync_now().await.unwrap();
    assert_eq!(store.published_segments().await, vec![1]);
    let stride = i64::try_from(crate::ident_rank::SIG_BITS_N).unwrap();
    let DbPool::Sqlite(p) = &pool else {
        unreachable!()
    };
    for sql in [
        "INSERT INTO ident_sig_segs (seg_id, n, hashes) SELECT seg_id + 100, n, hashes FROM ident_sig_segs"
            .to_owned(),
        format!(
            "INSERT INTO ident_sig_cols (ck, bits) SELECT ck + 100 * {stride}, bits FROM ident_sig_cols"
        ),
        format!("DELETE FROM ident_sig_cols WHERE ck < 100 * {stride}"),
        "INSERT INTO ident_sig_meta (k, v) VALUES ('rebuild_from', 101)".to_owned(),
    ] {
        sqlx::query(&sql).execute(p).await.unwrap();
    }
    assert_eq!(
        store.published_segments().await,
        vec![1],
        "未发布的新一代不参与扫描"
    );

    let recall = store
        .search_ident(&terms(&["QzGenMarker"]), &names, 10, 2)
        .await
        .unwrap();
    assert!(recall.index_pending.is_none());
    assert!(recall.hits.is_empty(), "未发布的新一代不应参与扫描");

    store.sync_before_listen().await.unwrap();
    let marker: Option<i64> =
        sqlx::query_scalar("SELECT v FROM ident_sig_meta WHERE k = 'rebuild_from'")
            .fetch_optional(p)
            .await
            .unwrap();
    assert_eq!(marker, None);
    assert_eq!(sig_entries(&pool).await, 2, "重建后只剩一份完整签名");
    let state: Vec<(String, i64)> =
        sqlx::query_as("SELECT k, v FROM ident_sig_meta WHERE k IN ('watermark', 'covered_rows') ORDER BY k")
            .fetch_all(p)
            .await
            .unwrap();
    assert_eq!(state.len(), 2, "水位与行数写回：{state:?}");
    let recall = store
        .search_ident(&terms(&["QzGenMarker"]), &names, 10, 2)
        .await
        .unwrap();
    assert!(recall.index_pending.is_none());
    assert_eq!(paths(&recall.hits), vec!["g/A.java"]);
}

/// 与暴力 grep 对照：候选数不触顶时，签名预过滤 + 验证必须与逐个 chunk 子串匹配得到同一集合（无漏判）。
#[tokio::test]
async fn matches_brute_force_grep() {
    let pool = sqlite_pool().await;
    let words = [
        "alphaBeta",
        "GammaDelta",
        "epsilon_zeta",
        "etaTheta9",
        "IotaKappa",
        "lambda",
        "MuNu",
        "xiOmicron",
    ];
    let files: Vec<(String, String)> = (0..300)
        .map(|i| {
            let a = words[i % words.len()];
            let b = words[(i * 7 + 3) % words.len()];
            let c = words[(i * 5 + 1) % words.len()];
            (
                format!("src/m{i}.java"),
                format!("class M{i} {{\n  {a} x = new {b}();\n  // {c} {i}\n}}"),
            )
        })
        .collect();
    let names = seed(&pool, "brute", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    for needle in [
        "alphabeta",
        "GAMMADELTA",
        "zeta",
        "Theta9",
        "kappa",
        "omicron",
        "mu",
    ] {
        let recall = store
            .search_ident(&terms(&[needle]), &names, 1000, 1000)
            .await
            .unwrap();
        let got: BTreeSet<String> = recall.hits.iter().map(|h| h.blob_name.clone()).collect();
        let lower = needle.to_ascii_lowercase();
        let expected: BTreeSet<String> = files
            .iter()
            .enumerate()
            .filter(|(_, (_, c))| c.to_ascii_lowercase().contains(&lower))
            .map(|(i, _)| names[i].clone())
            .collect();
        if lower.len() >= 3 {
            assert_eq!(got, expected, "needle {needle}");
        }
    }
}

/// 本进程累计 CPU 时间（毫秒，/proc/self/stat 的 utime+stime，分辨率 10 ms，需多次平均）。
fn cpu_ms() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let after = stat.rsplit_once(')').map_or("", |(_, rest)| rest);
    let fields: Vec<&str> = after.split_whitespace().collect();
    let ticks = |i: usize| {
        fields
            .get(i)
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
    };
    (ticks(11) + ticks(12)) * 10.0
}

fn rss_mb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines().find(|l| l.starts_with("VmRSS:")).and_then(|l| {
                l.split_whitespace()
                    .nth(1)
                    .and_then(|v| v.parse::<u64>().ok())
            })
        })
        .map_or(0, |kb| kb / 1024)
}

/// 手工基准，默认忽略：
/// `OCE_IDENT_BENCH_DB=<data-dir>/oce.db OCE_IDENT_BENCH_QUERIES='SM4,BCrypt;@Foo'
///  cargo test -p oce-store bench_existing_db -- --ignored --nocapture`
/// 打印首次构建耗时与常驻内存、每个查询的 p50/p95（毫秒）、命中数，以及同一批标识符的 SQL `LIKE` 全表扫描耗时对照。
#[tokio::test]
#[ignore]
async fn bench_existing_db() {
    let (Ok(db), Ok(queries)) = (
        std::env::var("OCE_IDENT_BENCH_DB"),
        std::env::var("OCE_IDENT_BENCH_QUERIES"),
    ) else {
        return;
    };
    let pool = oce_db::connect_and_migrate(&format!("sqlite+aiosqlite:///{db}"), 4, 0)
        .await
        .unwrap();
    let DbPool::Sqlite(sqlite) = &pool else {
        return;
    };
    let scope: Vec<String> = sqlx::query_scalar("SELECT blob_name FROM blobs")
        .fetch_all(sqlite)
        .await
        .unwrap();
    let rss0 = rss_mb();
    let store = SqlIdentSearchStore::new(pool.clone());
    let t = std::time::Instant::now();
    let added = store.sync_now().await.unwrap();
    println!(
        "scope={} blobs; 启动同步 added={added} 耗时 {:?}；RSS {} MB -> {} MB",
        scope.len(),
        t.elapsed(),
        rss0,
        rss_mb()
    );
    // 第二次同步只比水位。
    let t = std::time::Instant::now();
    store.sync_now().await.unwrap();
    println!("无变化时再次同步 {:?}", t.elapsed());
    for group in queries.split(';') {
        let ids: Vec<IdentTerm> = group
            .split(',')
            .filter(|s| !s.is_empty())
            .map(IdentTerm::strong)
            .collect();
        let mut times = Vec::new();
        let mut last = None;
        let cpu0 = cpu_ms();
        for _ in 0..30 {
            let t = std::time::Instant::now();
            let recall = store.search_ident(&ids, &scope, 12, 2).await.unwrap();
            times.push(t.elapsed().as_secs_f64() * 1000.0);
            last = Some(recall);
        }
        let cpu_per_query = (cpu_ms() - cpu0) / 30.0;
        times.sort_by(f64::total_cmp);
        let recall = last.unwrap();
        // 对照：SQL LIKE 扫描（SQLite，ASCII 大小写不敏感）。
        let mut like_ms = Vec::new();
        for id in &ids {
            let bare = id.text.trim_start_matches('@');
            let t = std::time::Instant::now();
            let n: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM chunks WHERE content LIKE '%' || ? || '%'",
            )
            .bind(bare)
            .fetch_one(sqlite)
            .await
            .unwrap();
            like_ms.push(format!(
                "{bare}:{n}个/{:.0}ms",
                t.elapsed().as_secs_f64() * 1000.0
            ));
        }
        println!(
            "[{group}] CPU {cpu_per_query:.1}ms/次 p50={:.1}ms p95={:.1}ms 命中={} 权重折扣={:.2} 保底={:?} pending={:?} | LIKE 对照 {} | 前3: {:?}",
            times[times.len() / 2],
            times[times.len() * 95 / 100],
            recall.hits.len(),
            recall.weight_scale,
            recall.reserve,
            recall.index_pending,
            like_ms.join(" "),
            recall
                .hits
                .iter()
                .take(3)
                .map(|h| h.path.as_str())
                .collect::<Vec<_>>(),
        );
    }
    println!("RSS 结束 {} MB", rss_mb());
}

/// 段边界：首次构建不满一段（可继续追加），增量追加跨过 4096 的边界后新旧 chunk 都能命中。
#[tokio::test]
async fn incremental_append_crosses_segment_boundary() {
    let pool = sqlite_pool().await;
    let files = |range: std::ops::Range<usize>| -> Vec<(String, String)> {
        range
            .map(|i| {
                (
                    format!("gen/F{i}.rs"),
                    format!("fn f{i}() {{ let zqxmarker{i} = {i}; }}"),
                )
            })
            .collect()
    };
    let mut names = seed(&pool, "seg", 0, &files(0..4090)).await;
    let store = SqlIdentSearchStore::new(pool.clone());
    store.sync_now().await.unwrap();
    names.extend(seed(&pool, "seg", 4090, &files(4090..4120)).await);
    // 指纹变化 -> 查询时同步增量：第 4096 个 chunk 起落到第二段。
    for (needle, expect) in [
        ("zqxmarker0", "gen/F0.rs"),
        ("zqxmarker4089", "gen/F4089.rs"),
        ("zqxmarker4095", "gen/F4095.rs"),
        ("zqxmarker4096", "gen/F4096.rs"),
        ("zqxmarker4119", "gen/F4119.rs"),
    ] {
        let recall = store
            .search_ident(&terms(&[needle]), &names, 5, 2)
            .await
            .unwrap();
        assert!(recall.index_pending.is_none(), "{needle}");
        assert_eq!(
            recall.hits.first().map(|h| h.path.as_str()),
            Some(expect),
            "{needle}"
        );
    }
    // 另一个进程（新实例）直接读到同样的索引，无需重建。
    let other = SqlIdentSearchStore::new(pool);
    let recall = other
        .search_ident(&terms(&["zqxmarker4100"]), &names, 5, 2)
        .await
        .unwrap();
    assert_eq!(recall.hits[0].path, "gen/F4100.rs");
}

/// 单个强且选择性足够的标识符：通道排序前两位（处理类、定义）作为保底候选，带正文，同一文件只取一个。
#[tokio::test]
async fn single_strong_identifier_gets_reserved_handler_chunks() {
    let pool = sqlite_pool().await;
    let mut files: Vec<(String, String)> = (0..300)
        .map(|i| (format!("src/F{i}.java"), format!("class F{i} {{}}")))
        .collect();
    for (i, file) in files.iter_mut().enumerate().take(8) {
        file.1 = format!("@QzIgn\n@GetMapping class F{i} {{}}");
    }
    files[20] = (
        "cfg/GlobalConfigure.java".into(),
        "class G { boolean f(Method m) { return m.isAnnotationPresent(QzIgn.class); } }".into(),
    );
    files[21] = (
        "proc/Checker.java".into(),
        "class C { void c(Method m) { m.getAnnotation(QzIgn.class); } }".into(),
    );
    let names = seed(&pool, "single", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["@QzIgn"]), &names, 5, 2)
        .await
        .unwrap();
    let reserved: Vec<&str> = recall
        .reserved
        .iter()
        .flat_map(|g| g.hits.iter())
        .map(|h| h.path.as_str())
        .collect();
    assert_eq!(
        reserved[..2].iter().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from(["cfg/GlobalConfigure.java", "proc/Checker.java"]),
        "{reserved:?}"
    );
    assert!(
        recall
            .reserved
            .iter()
            .flat_map(|g| g.hits.iter())
            .all(|h| !h.content.is_empty())
    );
    // 弱线索不保底。
    let weak = store
        .search_ident(&[IdentTerm::weak("QzIgn")], &names, 5, 2)
        .await
        .unwrap();
    assert!(weak.reserved.is_empty());
}

/// 签名不得有假阴性：`SM4` 出现在各种形态里（类名、驼峰变量、字符串字面量、全大写/小写）都要与暴力子串匹配一致；
/// 短标识符的候选被上限截断时，日志口径是「验证的/总数」，真命中不能因为误判候选太多而丢失。
#[tokio::test]
async fn short_identifier_matches_brute_force_in_all_forms() {
    let pool = sqlite_pool().await;
    let forms = [
        "public class SM4EnDecryption { }",
        "String sm4Key = load();",
        "Cipher.getInstance(\"SM4/ECB/PKCS5Padding\");",
        "// uses Sm4 engine",
        "x = SM4;",
        "enum Alg { SM4, AES }",
    ];
    let files: Vec<(String, String)> = (0..900)
        .map(|i| {
            let body = if i % 15 == 0 {
                forms[(i / 15) % forms.len()].to_owned()
            } else {
                // 大量不含 SM4 的普通代码：把 3 字节签名的误判候选推多。
                format!("int s{i} = m{i}.apply({i}); String t{i} = \"a{i}b\"; // sm{i} 4{i}")
            };
            (format!("src/F{i}.java"), format!("class F{i} {{ {body} }}"))
        })
        .collect();
    let names = seed(&pool, "sm4forms", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["SM4"]), &names, 1000, 1000)
        .await
        .unwrap();
    let got: BTreeSet<String> = recall.hits.iter().map(|h| h.blob_name.clone()).collect();
    let expected: BTreeSet<String> = files
        .iter()
        .enumerate()
        .filter(|(_, (_, c))| c.to_ascii_lowercase().contains("sm4"))
        .map(|(i, _)| names[i].clone())
        .collect();
    assert!(expected.len() >= 60);
    assert_eq!(got, expected);
}

/// 85 个文件里 82 个只贴了 `@X`、3 个有定义/处理用法：保底只取处理类。
#[tokio::test]
async fn reserve_only_from_handler_usage_when_identifier_is_everywhere() {
    let pool = sqlite_pool().await;
    let mut files: Vec<(String, String)> = (0..300)
        .map(|i| (format!("src/F{i}.java"), format!("class F{i} {{}}")))
        .collect();
    for (i, file) in files.iter_mut().enumerate().take(82) {
        file.1 = format!("@QzAll\n@GetMapping class C{i} {{}}");
    }
    files[100] = (
        "anno/QzAll.java".into(),
        "public @interface QzAll {}".into(),
    );
    files[101] = ("cfg/GlobalConfigure.java".into(), "x(QzAll.class);".into());
    files[102] = (
        "proc/CheckAnnaProcessor.java".into(),
        "m.getAnnotation(QzAll.class); m.isAnnotationPresent(QzAll.class);".into(),
    );
    let names = seed(&pool, "everywhere", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["@QzAll"]), &names, 10, 2)
        .await
        .unwrap();
    let reserved: Vec<&str> = recall
        .reserved
        .iter()
        .flat_map(|g| g.hits.iter())
        .map(|h| h.path.as_str())
        .collect();
    assert_eq!(reserved.len(), 3, "{reserved:?}");
    assert!(
        reserved.iter().all(|p| !p.starts_with("src/")),
        "贴注解的业务代码不能作为保底: {reserved:?}"
    );
    // weak 不保底。
    let weak = store
        .search_ident(&[IdentTerm::weak("QzAll")], &names, 10, 2)
        .await
        .unwrap();
    assert!(weak.reserved.is_empty());
}

/// 强标识符的验证上限足够高：处理类即使排在签名候选的很靠后位置（>300），也能被验证并作为保底。
#[tokio::test]
async fn handler_chunk_deep_in_candidates_is_still_verified() {
    let pool = sqlite_pool().await;
    // 600 个只贴 @QzDeep 的文件（签名候选 600 个，处理类混在其中，位置不定），另有 1500 个无关文件。
    let mut files: Vec<(String, String)> = (0..2100)
        .map(|i| (format!("src/F{i}.java"), format!("class F{i} {{}}")))
        .collect();
    for (i, file) in files.iter_mut().enumerate().take(600) {
        file.1 = format!("@QzDeep\nclass C{i} {{}}");
    }
    files[599] = ("cfg/GlobalConfigure.java".into(), "x(QzDeep.class);".into());
    let names = seed(&pool, "deep", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["@QzDeep"]), &names, 10, 2)
        .await
        .unwrap();
    let reserved: Vec<&str> = recall
        .reserved
        .iter()
        .flat_map(|g| g.hits.iter())
        .map(|h| h.path.as_str())
        .collect();
    assert_eq!(reserved, ["cfg/GlobalConfigure.java"]);
    assert!(recall.reserved[0].top_n);
}

/// 多个标识符：同时含两者的 chunk 通道得分更高，但类名叫 BCrypt 的文件才是 BCrypt 的首选保底；
/// 只贴了 `@X` 的 Controller 永远不是保底候选。
#[tokio::test]
async fn reserve_prefers_filename_match_and_never_plain_annotation_usage() {
    let pool = sqlite_pool().await;
    let mut files: Vec<(String, String)> = (0..300)
        .map(|i| (format!("src/F{i}.java"), format!("class F{i} {{}}")))
        .collect();
    files[0] = (
        "a/C1.java".into(),
        "SM4 s; BCrypt b; SM4 t; BCrypt c;".into(),
    );
    files[1] = (
        "a/C2.java".into(),
        "SM4 s; BCrypt b; SM4 t; BCrypt c;".into(),
    );
    files[2] = (
        "svc/JmsfBCryptServiceImpl.java".into(),
        "class JmsfBCryptServiceImpl {}".into(),
    );
    files[3] = (
        "svc/SM4EnDecryption.java".into(),
        "class SM4EnDecryption {}".into(),
    );
    for (i, file) in files.iter_mut().enumerate().skip(10).take(6) {
        file.1 = format!("@QzMark\nclass Ctl{i} {{}}");
    }
    files[30] = ("cfg/Handler.java".into(), "x(QzMark.class);".into());
    let names = seed(&pool, "pref", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["SM4", "BCrypt"]), &names, 10, 2)
        .await
        .unwrap();
    assert_eq!(recall.reserved.len(), 2);
    assert_eq!(recall.reserved[0].hits[0].path, "svc/SM4EnDecryption.java");
    assert_eq!(
        recall.reserved[1].hits[0].path,
        "svc/JmsfBCryptServiceImpl.java"
    );
    // 注解：普通模式下也只取处理用法，贴注解的 Ctl 不会出现。
    let recall = store
        .search_ident(&terms(&["@QzMark"]), &names, 10, 2)
        .await
        .unwrap();
    let paths: Vec<&str> = recall
        .reserved
        .iter()
        .flat_map(|g| g.hits.iter())
        .map(|h| h.path.as_str())
        .collect();
    assert_eq!(paths, ["cfg/Handler.java"]);
}

/// 库里有多个仓库/历史版本：范围外的命中不能占掉候选名额，当前 scope 内的命中必须全部召回。
#[tokio::test]
async fn out_of_scope_matches_do_not_exhaust_candidate_quota() {
    let pool = sqlite_pool().await;
    let files: Vec<(String, String)> = (0..940)
        .map(|i| {
            (
                format!("repo/F{i}.java"),
                format!("class F{i} {{ int qzFooBar{i}; QzFooBarMarker m; }}"),
            )
        })
        .collect();
    let names = seed(&pool, "scopeq", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    // 当前 checkpoint 只含最后 40 个文件。
    let scope: Vec<String> = names[900..].to_vec();
    let recall = store
        .search_ident(&terms(&["QzFooBarMarker"]), &scope, 100, 100)
        .await
        .unwrap();
    assert_eq!(recall.hits.len(), 40, "{}", recall.hits.len());
}

/// 首次建表失败（这里把池里所有连接临时设成只读）不能被永久缓存：问题消除后下一次查询就恢复。
#[tokio::test]
async fn table_creation_failure_is_retried() {
    let pool = sqlite_pool().await;
    let DbPool::Sqlite(sqlite) = &pool else {
        return;
    };
    let names = seed(
        &pool,
        "retry",
        0,
        &[("a/Foo.java".to_owned(), "class FooBarRetry {}".to_owned())],
    )
    .await;
    let set_query_only = |on: bool| async move {
        let mut held = Vec::new();
        for _ in 0..sqlite.options().get_max_connections() {
            let mut conn = sqlite.acquire().await.unwrap();
            sqlx::query(if on {
                "PRAGMA query_only = 1"
            } else {
                "PRAGMA query_only = 0"
            })
            .execute(&mut *conn)
            .await
            .unwrap();
            held.push(conn);
        }
    };
    set_query_only(true).await;
    let store = SqlIdentSearchStore::new(pool.clone());
    let recall = store
        .search_ident(&terms(&["FooBarRetry"]), &names, 5, 2)
        .await
        .unwrap();
    assert!(recall.index_pending.is_some());
    set_query_only(false).await;
    let recall = store
        .search_ident(&terms(&["FooBarRetry"]), &names, 5, 2)
        .await
        .unwrap();
    assert!(recall.index_pending.is_none(), "{:?}", recall.index_pending);
    assert_eq!(recall.hits.len(), 1);
}

async fn exec(pool: &DbPool, sqlite_sql: &str, pg_sql: &str, a: i64, b: &str) {
    match pool {
        DbPool::Sqlite(p) => {
            sqlx::query(sqlite_sql)
                .bind(a)
                .bind(b)
                .execute(p)
                .await
                .unwrap();
        }
        DbPool::Postgres(p) => {
            sqlx::query(pg_sql)
                .bind(a)
                .bind(b)
                .execute(p)
                .await
                .unwrap();
        }
    }
}

/// PostgreSQL 的 BIGSERIAL 分配顺序不等于提交顺序：id 较小的事务晚提交，MAX(id) 不变，
/// 水位以内多出一行。模拟：新 blob 的 blob_chunks 行 id 改成比水位小的值（MAX 不变）。
async fn late_commit_below_watermark_is_repaired(pool: DbPool, tag: &str, needle: &str) {
    let store = SqlIdentSearchStore::new(pool.clone()).with_gap_check_interval(Duration::ZERO);
    let mut names = seed(
        &pool,
        tag,
        0,
        &[("a/First.java".to_owned(), "class First {}".to_owned())],
    )
    .await;
    store.sync_now().await.unwrap();
    names.extend(
        seed(
            &pool,
            tag,
            1,
            &[(
                "a/Late.java".to_owned(),
                format!("class Late {{ {needle} x; }}"),
            )],
        )
        .await,
    );
    // 把迟到行的 id 挪到水位以下（取一个唯一的、很小的负数）。
    let low = -(i64::from(std::process::id()) * 1000 + 7);
    exec(
        &pool,
        "UPDATE blob_chunks SET id = ? WHERE blob_name = ?",
        "UPDATE blob_chunks SET id = $1 WHERE blob_name = $2",
        low,
        &names[1],
    )
    .await;
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&[needle]), &names, 5, 2)
        .await
        .unwrap();
    assert_eq!(
        recall.hits.first().map(|h| h.path.as_str()),
        Some("a/Late.java"),
        "{:?}",
        recall.index_pending
    );
}

#[tokio::test]
async fn sqlite_late_commit_below_watermark_is_repaired() {
    late_commit_below_watermark_is_repaired(sqlite_pool().await, "late", "QzLateMarkerSqlite")
        .await;
}

#[tokio::test]
async fn postgres_late_commit_below_watermark_is_repaired_when_configured() {
    let Ok(url) = std::env::var("OCE_TEST_PG_URL") else {
        return;
    };
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    let pid = std::process::id();
    late_commit_below_watermark_is_repaired(
        pool,
        &format!("pg-late-{pid}"),
        &format!("QzLateMarkerPg{pid}"),
    )
    .await;
}

/// 数据库层同步锁：别的进程持有租约时本进程不能同时写；租约过期后可接管。
#[tokio::test]
async fn sync_is_serialized_by_a_database_lock() {
    let pool = sqlite_pool().await;
    let DbPool::Sqlite(sqlite) = &pool else {
        return;
    };
    let store = SqlIdentSearchStore::new(pool.clone()).with_lock_wait(Duration::from_millis(300));
    assert!(store.sync_now().await.is_ok()); // 建表
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    // 别的进程持有未过期租约。
    sqlx::query("INSERT OR REPLACE INTO ident_sig_meta (k, v) VALUES ('lock', ?)")
        .bind((now + 100) * 1_000_000)
        .execute(sqlite)
        .await
        .unwrap();
    let names = seed(
        &pool,
        "lock",
        0,
        &[("a/L.java".to_owned(), "class LockMarkerQz {}".to_owned())],
    )
    .await;
    assert!(store.sync_now().await.is_err());
    let wm: Option<i64> = sqlx::query_scalar("SELECT v FROM ident_sig_meta WHERE k = 'watermark'")
        .fetch_optional(sqlite)
        .await
        .unwrap();
    // 被锁住时没有推进水位（水位仍是首次同步空库时的值，不覆盖别人的周期）。
    let fp: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(id), 0) FROM blob_chunks")
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_ne!(wm, Some(fp));
    // 租约过期后可接管，并在结束时释放。
    sqlx::query("UPDATE ident_sig_meta SET v = ? WHERE k = 'lock'")
        .bind((now - 10) * 1_000_000)
        .execute(sqlite)
        .await
        .unwrap();
    store.sync_now().await.unwrap();
    let locks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ident_sig_meta WHERE k = 'lock'")
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(locks, 0);
    let recall = store
        .search_ident(&terms(&["LockMarkerQz"]), &names, 5, 2)
        .await
        .unwrap();
    assert_eq!(recall.hits.len(), 1);
}

/// 两个「进程」（独立实例）同时同步：串行后索引完整、无重复。SQLite 与 PG（门控）共用。
async fn concurrent_syncs_end_consistent(pool: DbPool, tag: &str, needle: &str) {
    let files: Vec<(String, String)> = (0..300)
        .map(|i| {
            (
                format!("c/F{i}.java"),
                format!("class F{i} {{ {needle}{i} v; }}"),
            )
        })
        .collect();
    let names = seed(&pool, tag, 0, &files).await;
    let a = SqlIdentSearchStore::new(pool.clone());
    let b = SqlIdentSearchStore::new(pool.clone());
    let (ra, rb) = tokio::join!(a.sync_now(), b.sync_now());
    ra.unwrap();
    rb.unwrap();
    for store in [&a, &b] {
        for i in [0usize, 150, 299] {
            let recall = store
                .search_ident(&terms(&[format!("{needle}{i}").as_str()]), &names, 5, 2)
                .await
                .unwrap();
            assert!(recall.index_pending.is_none());
            assert_eq!(
                recall.hits.first().map(|h| h.path.clone()),
                Some(format!("c/F{i}.java"))
            );
        }
    }
}

#[tokio::test]
async fn sqlite_concurrent_syncs_end_consistent() {
    concurrent_syncs_end_consistent(sqlite_pool().await, "conc", "QzConcSqlite").await;
}

#[tokio::test]
async fn postgres_concurrent_syncs_end_consistent_when_configured() {
    let Ok(url) = std::env::var("OCE_TEST_PG_URL") else {
        return;
    };
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    let pid = std::process::id();
    concurrent_syncs_end_consistent(pool, &format!("pg-conc-{pid}"), &format!("QzConcPg{pid}x"))
        .await;
}

/// 问句不带 `@`：scope 里有 `@interface X` 就按注解处理，只贴注解的 Controller 不进通道输出与保底。
#[tokio::test]
async fn annotation_detected_from_definition_without_at_sign() {
    let pool = sqlite_pool().await;
    let mut files: Vec<(String, String)> = (0..80)
        .map(|i| {
            (
                format!("web/Ctl{i}.java"),
                format!("@RestController\npublic class Ctl{i} {{\n  @QzNoAt\n  String x() {{ return \"\"; }}\n}}"),
            )
        })
        .collect();
    files.push((
        "anno/QzNoAt.java".to_owned(),
        "public @interface QzNoAt {}".to_owned(),
    ));
    files.push((
        "cfg/GlobalConfigure.java".to_owned(),
        "class GlobalConfigure { boolean skip(Method m) { return m.isAnnotationPresent(QzNoAt.class); } }"
            .to_owned(),
    ));
    files.push((
        "kt/KtAnno.kt".to_owned(),
        "annotation class QzKtAnno\nclass KtCtl { @QzKtAnno fun a() {} }".to_owned(),
    ));
    files.push((
        "kt/KtUse.kt".to_owned(),
        "class KtUse { @QzKtAnno fun b() {} }".to_owned(),
    ));
    let names = seed(&pool, "noat", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();

    let recall = store
        .search_ident(&terms(&["QzNoAt"]), &names, 10, 2)
        .await
        .unwrap();
    let ranked: BTreeSet<&str> = paths(&recall.hits).into_iter().collect();
    assert_eq!(
        ranked,
        BTreeSet::from(["anno/QzNoAt.java", "cfg/GlobalConfigure.java"]),
        "{ranked:?}"
    );
    let reserved: Vec<&str> = recall
        .reserved
        .iter()
        .flat_map(|g| g.hits.iter())
        .map(|h| h.path.as_str())
        .collect();
    assert!(
        reserved.iter().all(|p| !p.starts_with("web/")),
        "{reserved:?}"
    );

    // Kotlin：`annotation class` 同样算定义，只贴注解的 KtUse 被过滤。
    let recall = store
        .search_ident(&terms(&["QzKtAnno"]), &names, 10, 2)
        .await
        .unwrap();
    let ranked: BTreeSet<&str> = paths(&recall.hits).into_iter().collect();
    assert!(
        ranked.contains("kt/KtAnno.kt") && !ranked.contains("kt/KtUse.kt"),
        "{ranked:?}"
    );
}

/// C# 特性与 TS 装饰器同样按定义数据驱动：问句写 `QzSkipAuth`（或 `[QzSkipAuth]`、`@QzSkipAuth`），
/// scope 里有 `class QzSkipAuthAttribute : Attribute` / 带 `SetMetadata` 的装饰器工厂时按注解处理：
/// 定义与处理方（`GetCustomAttribute<…>`、`Reflector`）在前，只贴特性/装饰器的 Controller 不进通道输出。
#[tokio::test]
async fn csharp_and_ts_annotations_detected_from_definition() {
    let pool = sqlite_pool().await;
    let mut files: Vec<(String, String)> = Vec::new();
    for i in 0..60 {
        files.push((
            format!("cs/Ctl{i}.cs"),
            format!("public class Ctl{i}Controller : ControllerBase {{\n  [QzSkipAuth]\n  [HttpGet]\n  public string X() => \"\";\n}}"),
        ));
        files.push((
            format!("ts/ctl{i}.controller.ts"),
            format!("@Controller('c{i}')\nexport class Ctl{i}Controller {{\n  @QzPublic()\n  @Get()\n  find() {{}}\n}}"),
        ));
    }
    files.push((
        "cs/QzSkipAuthAttribute.cs".to_owned(),
        "[AttributeUsage(AttributeTargets.Method)]\npublic sealed class QzSkipAuthAttribute : Attribute { }".to_owned(),
    ));
    files.push((
        "cs/AuthFilter.cs".to_owned(),
        "public class AuthFilter : IAuthorizationFilter {\n  public void OnAuthorization(AuthorizationFilterContext ctx) {\n    if (ctx.ActionDescriptor.EndpointMetadata.OfType<QzSkipAuthAttribute>().Any()) return;\n  }\n}".to_owned(),
    ));
    files.push((
        "ts/public.decorator.ts".to_owned(),
        "export const QzPublic = Reflector.createDecorator<boolean>();".to_owned(),
    ));
    files.push((
        "ts/auth.guard.ts".to_owned(),
        "@Injectable()\nexport class AuthGuard implements CanActivate {\n  canActivate(ctx: ExecutionContext) {\n    const open = this.reflector.get(QzPublic, ctx.getHandler());\n    return open;\n  }\n}".to_owned(),
    ));
    let names = seed(&pool, "cs-ts", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();

    for query in [["QzSkipAuth"], ["@QzSkipAuth"]] {
        let recall = store
            .search_ident(&terms(&query), &names, 10, 2)
            .await
            .unwrap();
        let ranked: BTreeSet<&str> = paths(&recall.hits).into_iter().collect();
        assert_eq!(
            ranked,
            BTreeSet::from(["cs/QzSkipAuthAttribute.cs", "cs/AuthFilter.cs"]),
            "{query:?} {ranked:?}"
        );
    }
    for query in [["QzPublic"], ["@QzPublic"]] {
        let recall = store
            .search_ident(&terms(&query), &names, 10, 2)
            .await
            .unwrap();
        let ranked: BTreeSet<&str> = paths(&recall.hits).into_iter().collect();
        assert_eq!(
            ranked,
            BTreeSet::from(["ts/public.decorator.ts", "ts/auth.guard.ts"]),
            "{query:?} {ranked:?}"
        );
        let reserved: Vec<&str> = recall
            .reserved
            .iter()
            .flat_map(|g| g.hits.iter())
            .map(|h| h.path.as_str())
            .collect();
        assert!(
            reserved.iter().all(|p| !p.contains("controller")),
            "{reserved:?}"
        );
    }
}

/// C# 实体类 `ProductAttribute : BaseEntity<ProductAttribute>`、普通 TS 函数不能被误判为注解：
/// 只是引用它们的文件照常返回。
#[tokio::test]
async fn csharp_entity_and_plain_ts_function_are_not_annotations() {
    let pool = sqlite_pool().await;
    let files: Vec<(String, String)> = vec![
        (
            "cs/QzSkuAttribute.cs".into(),
            "public class QzSkuAttribute : BaseEntity<QzSkuAttribute>, IAttribute { public string Name { get; set; } }".into(),
        ),
        (
            "cs/SkuService.cs".into(),
            "public class SkuService { List<QzSkuAttribute> Load() => db.Set<QzSkuAttribute>().ToList(); }".into(),
        ),
        (
            "cs/SkuController.cs".into(),
            "public class SkuController { QzSkuAttribute Get(int id) => null; }".into(),
        ),
        (
            "ts/format.ts".into(),
            "export function QzFormatDate(d: Date): string {\n  return d.toISOString();\n}".into(),
        ),
        (
            "ts/a.ts".into(),
            "import { QzFormatDate } from './format';\nconst s = QzFormatDate(new Date());".into(),
        ),
        (
            "ts/b.ts".into(),
            "export const label = (d: Date) => QzFormatDate(d);".into(),
        ),
    ];
    let names = seed(&pool, "cs-ts-neg", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["QzSkuAttribute"]), &names, 10, 2)
        .await
        .unwrap();
    assert_eq!(recall.hits.len(), 3, "{:?}", paths(&recall.hits));
    let recall = store
        .search_ident(&terms(&["QzFormatDate"]), &names, 10, 2)
        .await
        .unwrap();
    assert_eq!(recall.hits.len(), 3, "{:?}", paths(&recall.hits));
}

/// 词法没切准、看起来像装饰器工厂的普通常量，以及不带后缀的 C# 特性类：都不做数据驱动判定，引用照常返回。
#[tokio::test]
async fn lookalike_definitions_without_application_keep_references() {
    let pool = sqlite_pool().await;
    let mut files: Vec<(String, String)> = vec![
        (
            "ts/keys.ts".into(),
            "export const QzPermKey = 'perm'\nReflect.defineMetadata(QzPermKey, true, Target)\n"
                .into(),
        ),
        ("ts/a.ts".into(), "SetMetadata(QzPermKey, 1);".into()),
        (
            "ts/b.ts".into(),
            "import { QzPermKey } from './keys'\nuse(QzPermKey)".into(),
        ),
        (
            "cs/QzSkipBare.cs".into(),
            "public class QzSkipBare : Attribute { }".into(),
        ),
        (
            "cs/Process.cs".into(),
            "class P { void Process(QzSkipBare attr) { Log(attr); } }".into(),
        ),
    ];
    for i in 0..5 {
        files.push((
            format!("cs/Ctl{i}.cs"),
            format!("class Ctl{i} {{\n  [QzSkipBare]\n  public string X() => \"\";\n}}"),
        ));
    }
    let names = seed(&pool, "lookalike", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["QzPermKey"]), &names, 10, 2)
        .await
        .unwrap();
    let ranked: BTreeSet<&str> = paths(&recall.hits).into_iter().collect();
    assert_eq!(
        ranked,
        BTreeSet::from(["ts/keys.ts", "ts/a.ts", "ts/b.ts"]),
        "{ranked:?}"
    );
    let recall = store
        .search_ident(&terms(&["QzSkipBare"]), &names, 10, 2)
        .await
        .unwrap();
    let ranked: BTreeSet<&str> = paths(&recall.hits).into_iter().collect();
    assert!(ranked.contains("cs/Process.cs"), "{ranked:?}");
    assert!(ranked.contains("cs/Ctl0.cs"), "{ranked:?}");
}

/// 库里没有注解定义：不过滤（贴注解的 chunk 是仅有的证据）。
#[tokio::test]
async fn no_annotation_definition_means_no_filtering() {
    let pool = sqlite_pool().await;
    let files: Vec<(String, String)> = (0..5)
        .map(|i| {
            (
                format!("web/Ctl{i}.java"),
                format!("class Ctl{i} {{\n  @QzPlain\n  String x() {{ return \"\"; }}\n}}"),
            )
        })
        .collect();
    let names = seed(&pool, "nodef", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["QzPlain"]), &names, 10, 2)
        .await
        .unwrap();
    assert_eq!(recall.hits.len(), 5, "{:?}", paths(&recall.hits));
}

/// 前缀冲突回归：普通类型 `TaskLock` 与注解 `@interface TaskLockGuard` 同在 scope 时，
/// 查询 `TaskLock` 不能被误判为注解（否则真正的 TaskLock 定义与引用会被当作「只贴注解」剔除）。
#[tokio::test]
async fn annotation_definition_of_longer_name_does_not_mark_prefix_as_annotation() {
    let pool = sqlite_pool().await;
    let files: Vec<(String, String)> = vec![
        (
            "lock/TaskLock.java".into(),
            "public class TaskLock { void lock() {} }".into(),
        ),
        (
            "lock/UseA.java".into(),
            "class UseA { TaskLock l = new TaskLock(); }".into(),
        ),
        ("lock/UseB.java".into(), "class UseB { TaskLock l; }".into()),
        (
            "anno/TaskLockGuard.java".into(),
            "public @interface TaskLockGuard {}".into(),
        ),
    ];
    let names = seed(&pool, "prefix", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["TaskLock"]), &names, 10, 2)
        .await
        .unwrap();
    let ranked: BTreeSet<&str> = paths(&recall.hits).into_iter().collect();
    assert!(
        ["lock/TaskLock.java", "lock/UseA.java", "lock/UseB.java"]
            .iter()
            .all(|p| ranked.contains(p)),
        "{ranked:?}"
    );
}

/// 注解噪声剥离后按剩余命中重新计分：同时贴了 `@QzMixAnno` 又调用 SM4 的业务片段只剩 SM4 一个有效命中，
/// 分数（101）低于 SM4 出现两次的片段（102），SM4 的通道保底与排名都落到后者；
/// 剥离前它带着注解的基础分与出现分（共 202）排在前面、占走 SM4 的保底。
#[tokio::test]
async fn stripped_annotation_hits_do_not_keep_their_score() {
    let pool = sqlite_pool().await;
    let mut files: Vec<(String, String)> = vec![
        (
            "anno/QzMixAnno.java".into(),
            "public @interface QzMixAnno {}".into(),
        ),
        (
            "cfg/Handler.java".into(),
            "class Handler { boolean skip(Method m) { return m.isAnnotationPresent(QzMixAnno.class); } }"
                .into(),
        ),
        (
            "web/MixCtl.java".into(),
            "class MixCtl {\n  @QzMixAnno\n  String enc(String x) { return Sm4Util.encrypt(x); }\n}"
                .into(),
        ),
        (
            "crypto/Codec.java".into(),
            "class Codec {\n  String a(String x) { return Sm4Util.encrypt(x); }\n  String b(String x) { return Sm4Util.decrypt(x); }\n}"
                .into(),
        ),
    ];
    files.extend((0..20).map(|i| (format!("src/F{i}.java"), format!("class F{i} {{}}"))));
    let names = seed(&pool, "mixanno", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool);
    store.sync_now().await.unwrap();
    let recall = store
        .search_ident(&terms(&["@QzMixAnno", "SM4"]), &names, 10, 2)
        .await
        .unwrap();
    let ranked = paths(&recall.hits);
    let pos = |p: &str| ranked.iter().position(|x| *x == p);
    // 贴注解又命中 SM4 的片段仍在（保留 SM4 位），但排在 SM4 命中更多的 Codec 之后。
    let (Some(codec), Some(mix)) = (pos("crypto/Codec.java"), pos("web/MixCtl.java")) else {
        panic!("{ranked:?}");
    };
    assert!(codec < mix, "{ranked:?}");
    assert!(pos("anno/QzMixAnno.java").is_some() && pos("cfg/Handler.java").is_some());
}

/// 后台跟随用的落后探测：同步后为空；新写入后返回当前指纹，补齐后又为空；
/// 另一个实例（别的进程或重启后的新 store）看到水位已与指纹一致时直接确认，不要求再同步。
#[tokio::test]
async fn pending_fingerprint_tracks_new_writes_and_other_instances() {
    let pool = sqlite_pool().await;
    let files = |from: usize| -> Vec<(String, String)> {
        (from..from + 3)
            .map(|i| (format!("src/P{i}.java"), format!("class P{i} {{}}")))
            .collect()
    };
    seed(&pool, "follow", 0, &files(0)).await;
    let store = SqlIdentSearchStore::new(pool.clone());
    store.sync_now().await.unwrap();
    assert_eq!(store.pending_fingerprint().await.unwrap(), None);

    seed(&pool, "follow", 3, &files(3)).await;
    let fp = store.pending_fingerprint().await.unwrap();
    assert!(fp.is_some());
    // 未同步之前一直报告落后（探测本身不推进水位）。
    assert_eq!(store.pending_fingerprint().await.unwrap(), fp);
    assert_eq!(store.sync_now().await.unwrap(), 3);
    assert_eq!(store.pending_fingerprint().await.unwrap(), None);

    let other = SqlIdentSearchStore::new(pool.clone());
    assert_eq!(other.pending_fingerprint().await.unwrap(), None);
}

/// 页预热：只读、不改变召回结果；新库（签名表为空）也能跑完。
#[tokio::test]
async fn warm_pages_reads_tables_without_changing_results() {
    let pool = sqlite_pool().await;
    let empty = SqlIdentSearchStore::new(pool.clone());
    let report = empty.warm_pages(Duration::ZERO).await.unwrap();
    assert_eq!((report.tables, report.rows, report.skipped), (5, 0, None));

    let files: Vec<(String, String)> = (0..30)
        .map(|i| {
            let body = if i % 10 == 0 {
                "QzWarmTag".to_owned()
            } else {
                "x".repeat(5_000)
            };
            (
                format!("src/W{i}.java"),
                format!("class W{i} {{ String s = \"{body}\"; }}"),
            )
        })
        .collect();
    let names = seed(&pool, "warm", 0, &files).await;
    let store = SqlIdentSearchStore::new(pool.clone());
    store.sync_now().await.unwrap();
    let before = store
        .search_ident(&terms(&["QzWarmTag"]), &names, 10, 2)
        .await
        .unwrap();
    let report = store.warm_pages(Duration::ZERO).await.unwrap();
    assert_eq!(report.tables, 5);
    // blobs、blob_chunks、chunks 各 30 行，外加签名段与签名列。
    assert!(report.rows >= 90, "{report:?}");
    // 正文 length 迫使读出了溢出页：27 个 5000 字符以上的正文。
    assert!(report.content_bytes >= 27 * 5_000, "{report:?}");
    let after = store
        .search_ident(&terms(&["QzWarmTag"]), &names, 10, 2)
        .await
        .unwrap();
    assert_eq!(paths(&before.hits), paths(&after.hits));
    assert_eq!(paths(&after.hits).len(), 3);
}
