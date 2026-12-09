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
    assert_eq!(recall.hits.len(), 10, "{ranked:?}");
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
    // 每个文件最多 2 个 chunk（这里每文件 1 个 chunk，路径不重复）。
    assert_eq!(ranked.iter().collect::<BTreeSet<_>>().len(), ranked.len());
    // 文档排在业务代码之后（路径先验）。
    if let Some(doc) = ranked.iter().position(|p| *p == "CLAUDE.md") {
        assert!(doc >= 3);
    }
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
    for i in 0..6 {
        files[i].1 = format!("class F{i} {{ void sm4_{i}() {{ SM4 sm4; SM4 sm4b; }} }}");
    }
    files[50].1 = "class JmsfBCryptServiceImpl {}".to_owned();
    files[50].0 = "src/JmsfBCryptServiceImpl.java".to_owned();
    for i in 60..100 {
        files[i].1 = format!("class F{i} {{ Feign feign; }}");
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
    assert!(recall.reserve.is_empty(), "{:?}", recall.reserve);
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
