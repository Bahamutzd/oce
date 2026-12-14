//! 符号存量回填与标识符数据预热（SQLite 临时文件库 + 真实切块器，全部真实运行）：
//! - 回填结果与全新切块逐行一致；分批中途停机后续跑结果相同、计数不重复；版本已是最新时不重跑；
//! - 标识符预热在后台进行（`start` 立即返回），完成后状态可见；跟随任务在新写入后自动补齐签名。

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use oce_app::{IdentWarmup, IndexingService, IngestItem, SymbolBackfill};
use oce_chunk::{SYMBOL_RULES_VERSION, build_chunker};
use oce_config::ChunkingSettings;
use oce_core::OceResult;
use oce_core::chunk::sha256_hex;
use oce_core::ports::{Embedder, UnitOfWorkFactory, VectorIndex, VectorItem};
use oce_core::symbols::{SymbolKind, SymbolOccurrence};
use oce_db::DbPool;
use oce_store::{SqlIdentSearchStore, SqlUnitOfWorkFactory, SymbolBackfillStore, SymbolRow};

struct FixedEmbedder;

#[async_trait]
impl Embedder for FixedEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|_| vec![0.5, 0.25, 0.125, 1.0]).collect())
    }
    async fn embed_query(&self, _text: &str) -> OceResult<Vec<f32>> {
        Ok(vec![0.5, 0.25, 0.125, 1.0])
    }
}

struct NullIndex;

#[async_trait]
impl VectorIndex for NullIndex {
    async fn upsert(&self, _items: &[VectorItem]) -> OceResult<()> {
        Ok(())
    }
    async fn delete(&self, _blob_names: &[String]) -> OceResult<()> {
        Ok(())
    }
}

/// 多语言样本：生产里缺失的 Java 注解类型与接口方法、openidea Q03 形状的 Rust 局部变量、
/// JS 测试里的局部 const、Vue 脚本、Go 包级变量、Markdown 代码块。
fn samples() -> Vec<(String, String)> {
    let mut files: Vec<(String, String)> = vec![
        (
            "common/src/main/java/com/cestc/annotation/CestcIgnore.java".into(),
            "package com.cestc.annotation;\n\nimport java.lang.annotation.*;\n\n@Target({ElementType.METHOD, ElementType.TYPE})\n@Retention(RetentionPolicy.RUNTIME)\n@Documented\npublic @interface CestcIgnore {\n    String value() default \"\";\n}\n".into(),
        ),
        (
            "api/src/main/java/com/cestc/api/UserClient.java".into(),
            "package com.cestc.api;\n\n@FeignClient(name = \"user\")\npublic interface UserClient {\n    @GetMapping(\"/user/{id}\")\n    Result<User> getUser(@PathVariable(\"id\") Long id);\n    List<Map<String, Object>> listUsers();\n}\n".into(),
        ),
        (
            "src/ssh/session.rs".into(),
            "pub const MAX_RETRY: u32 = 3;\n\npub async fn connect(host: &str) -> Result<()> {\n    let ssh = Session::new(host)?;\n    let sftp = ssh.sftp()?;\n    Ok(())\n}\n".into(),
        ),
        (
            "web/src/todo.test.ts".into(),
            "import { createTodo } from './todo'\n\nexport const fixtures = []\n\ndescribe('todo', () => {\n  const todo = createTodo()\n  it('works', () => {\n    let count = 0\n  })\n})\n".into(),
        ),
        (
            "web/src/components/Dialog.vue".into(),
            "<template>\n  <div>{{ title }}</div>\n</template>\n<script setup>\nconst visible = ref(false)\nfunction open() {\n  const inner = 1\n}\n</script>\n".into(),
        ),
        (
            "srv/errors.go".into(),
            "package srv\n\nvar ErrNotFound = errors.New(\"nf\")\n\nfunc Lookup(id int) error {\n\tvar local = id\n\treturn nil\n}\n".into(),
        ),
        (
            "docs/usage.md".into(),
            "# 用法\n\n```js\nlet ssh = connect()\n```\n\n```python\ndef helper():\n    pass\n```\n".into(),
        ),
    ];
    // 再加一批普通 Java 文件，凑出多个批次。
    files.extend((0..9).map(|i| {
        (
            format!("svc/src/main/java/Svc{i}.java"),
            format!(
                "public class Svc{i} {{\n    public String name{i}() {{\n        String local{i} = \"x\";\n        return local{i};\n    }}\n}}\n"
            ),
        )
    }));
    files
}

async fn indexed(tag: &str) -> (tempfile::TempDir, DbPool, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite+aiosqlite:///{}",
        dir.path().join(format!("{tag}.db")).display()
    );
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    let factory: Arc<dyn UnitOfWorkFactory> = Arc::new(SqlUnitOfWorkFactory::new(pool.clone()));
    let svc = IndexingService::new(
        factory,
        build_chunker(&ChunkingSettings::default()),
        Arc::new(FixedEmbedder),
        Arc::new(NullIndex),
        None,
        true,
    );
    let items: Vec<IngestItem> = samples()
        .into_iter()
        .map(|(path, content)| IngestItem {
            blob_name: sha256_hex(format!("{path}{content}").as_bytes()),
            path,
            content,
        })
        .collect();
    let names: Vec<String> = items.iter().map(|i| i.blob_name.clone()).collect();
    svc.ingest(&items).await.unwrap();
    svc.embed_pending(&names, true).await.unwrap();
    (dir, pool, names)
}

async fn rows(pool: &DbPool, names: &[String]) -> BTreeSet<SymbolRow> {
    SymbolBackfillStore::new(pool.clone())
        .symbol_rows(names)
        .await
        .unwrap()
        .into_iter()
        .collect()
}

fn identifiers(rows: &BTreeSet<SymbolRow>) -> BTreeSet<&str> {
    rows.iter().map(|r| r.identifier.as_str()).collect()
}

/// 模拟旧规则留下的符号：每个出现过符号的 chunk 多一个局部变量 `ssh`，删掉 Java 注解类型与接口方法的定义。
async fn make_stale(pool: &DbPool, names: &[String]) {
    let current = rows(pool, names).await;
    let factory = SqlUnitOfWorkFactory::new(pool.clone());
    let uow = factory.begin().await.unwrap();
    for name in names {
        let mine: Vec<&SymbolRow> = current.iter().filter(|r| &r.blob_name == name).collect();
        let mut stale: Vec<(String, SymbolOccurrence)> = Vec::new();
        for r in &mine {
            let occ = |identifier: &str| SymbolOccurrence {
                identifier: identifier.to_owned(),
                kind: SymbolKind::parse(&r.kind).unwrap_or(SymbolKind::Definition),
                start_line: r.start_line,
                end_line: r.end_line,
            };
            if !["CestcIgnore", "getUser", "listUsers"].contains(&r.identifier.as_str()) {
                stale.push((r.content_hash.clone(), occ(&r.identifier)));
            }
            stale.push((r.content_hash.clone(), occ("ssh")));
        }
        assert!(!mine.is_empty(), "样本文件都应有符号: {name}");
        uow.blobs().save_symbols(name, &stale).await.unwrap();
    }
    uow.commit().await.unwrap();
}

async fn wait_until(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !ready() {
        assert!(Instant::now() < deadline, "等待超时: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// 建索引路径与回填路径用同一套按语言的规则：全新切块写入的符号已是新规则，
/// 旧符号经回填后与全新切块逐行一致；再触发时版本已是最新、不重跑。
#[tokio::test]
async fn backfill_matches_fresh_indexing() {
    let (_dir, pool, names) = indexed("fresh").await;
    let fresh = rows(&pool, &names).await;
    let ids = identifiers(&fresh);
    for expect in [
        "CestcIgnore",
        "value",
        "UserClient",
        "getUser",
        "listUsers",
        "MAX_RETRY",
        "connect",
        "fixtures",
        "visible",
        "open",
        "ErrNotFound",
        "Lookup",
        "helper",
        "Svc3",
        "name3",
    ] {
        assert!(ids.contains(expect), "{expect} 不在 {ids:?}");
    }
    for absent in ["ssh", "sftp", "todo", "count", "inner", "local", "local3"] {
        assert!(!ids.contains(absent), "{absent} 不应出现在 {ids:?}");
    }

    make_stale(&pool, &names).await;
    assert_ne!(rows(&pool, &names).await, fresh);
    let ident = Arc::new(SqlIdentSearchStore::new(pool.clone()));
    let backfill = SymbolBackfill::new(pool.clone(), Some(ident), 3, Duration::ZERO);
    assert_eq!(backfill.status().state, "idle");
    backfill.trigger(false).await.unwrap();
    backfill.wait().await;
    let status = backfill.status();
    assert_eq!(status.state, "done", "{status:?}");
    assert_eq!(status.rules_version, SYMBOL_RULES_VERSION);
    assert_eq!(status.done_version, Some(SYMBOL_RULES_VERSION));
    let total = i64::try_from(names.len()).unwrap();
    assert_eq!(status.total_blobs, total);
    assert_eq!(status.processed_blobs, total);
    // 每个 blob 都被塞了旧的 `ssh` 行：全部重写。
    assert_eq!(status.rewritten_blobs, total);
    assert_eq!(status.batches, (total + 2) / 3);
    assert!(status.finished_at.is_some() && status.last_error.is_none());
    assert_eq!(rows(&pool, &names).await, fresh);

    // 版本已是最新：不重跑、不写。
    let again = backfill.trigger(false).await.unwrap();
    assert_eq!(again.state, "up_to_date");
    backfill.wait().await;
    assert_eq!(rows(&pool, &names).await, fresh);
    // 启动时检查同样判定为最新。
    let boot = SymbolBackfill::new(pool.clone(), None, 3, Duration::ZERO);
    boot.start_on_boot(None);
    boot.wait().await;
    assert_eq!(boot.status().state, "up_to_date");
    assert_eq!(
        boot.refresh_status().await.done_version,
        Some(SYMBOL_RULES_VERSION)
    );
}

/// 强制重跑的第一批之后停机：游标停在第一批；下次启动从游标续跑，结果与一次跑完相同，计数不重复。
#[tokio::test]
async fn interrupted_backfill_resumes_on_next_boot() {
    let (_dir, pool, names) = indexed("resume").await;
    let fresh = rows(&pool, &names).await;
    make_stale(&pool, &names).await;
    let total = i64::try_from(names.len()).unwrap();

    // 批间停顿很长：第一批写完后任务停在停顿里，等停机信号。
    let first = SymbolBackfill::new(pool.clone(), None, 2, Duration::from_secs(60));
    first.trigger(true).await.unwrap();
    wait_until("第一批完成", || first.status().batches >= 1).await;
    let stopped_at = Instant::now();
    first.shutdown().await;
    assert!(
        stopped_at.elapsed() < Duration::from_secs(5),
        "停机应打断批间停顿"
    );
    let status = first.status();
    assert_eq!(status.state, "stopped", "{status:?}");
    assert_eq!(status.processed_blobs, 2);
    let partial = rows(&pool, &names).await;
    assert_ne!(partial, fresh, "只处理了一批");

    let second = SymbolBackfill::new(pool.clone(), None, 2, Duration::ZERO);
    assert_eq!(second.refresh_status().await.done_version, None);
    second.start_on_boot(None);
    second.wait().await;
    let status = second.status();
    assert_eq!(status.state, "done", "{status:?}");
    assert_eq!(status.processed_blobs, total);
    assert_eq!(status.batches, (total - 2 + 1) / 2);
    assert_eq!(rows(&pool, &names).await, fresh);
}

/// 上一个进程异常退出、库里留着还没到期的回填租约：启动任务抢锁失败后不直接放弃，等租约到期后重试并跑完。
#[tokio::test]
async fn boot_backfill_retries_after_stale_lease_expires() {
    let (_dir, pool, names) = indexed("stale-lease").await;
    let fresh = rows(&pool, &names).await;
    make_stale(&pool, &names).await;
    // 建进度表，再写一条 2 秒后到期的锁（令牌格式：到期秒 × 10^6 + 微秒）。
    SymbolBackfillStore::new(pool.clone())
        .progress()
        .await
        .unwrap();
    let DbPool::Sqlite(sp) = &pool else {
        unreachable!()
    };
    let expires = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 2;
    sqlx::query("INSERT INTO symbol_backfill_meta (k, v, n) VALUES ('lock', NULL, ?)")
        .bind(i64::try_from(expires).unwrap() * 1_000_000 + 7)
        .execute(sp)
        .await
        .unwrap();

    let boot = SymbolBackfill::new(pool.clone(), None, 3, Duration::ZERO);
    boot.start_on_boot(None);
    wait_until("抢锁失败进入等待", || boot.status().state == "busy").await;
    boot.wait().await;
    let status = boot.status();
    assert_eq!(status.state, "done", "{status:?}");
    assert_eq!(status.done_version, Some(SYMBOL_RULES_VERSION));
    assert_eq!(rows(&pool, &names).await, fresh);
}

/// 标识符预热：`start` 只拉起后台任务（立即返回）；完成后状态里有耗时与预读量。
/// 跟随：新写入的 chunk 在查询到来之前被补进签名。
#[tokio::test]
async fn ident_warmup_runs_in_background_and_follows_new_writes() {
    let (_dir, pool, _) = indexed("warm").await;
    let store = Arc::new(SqlIdentSearchStore::new(pool.clone()));
    let warmup = IdentWarmup::new(store.clone(), true, 1);
    assert_eq!(warmup.status().state, "pending");
    let t = Instant::now();
    warmup.start();
    assert!(
        t.elapsed() < Duration::from_millis(200),
        "start 不应等待预热"
    );
    assert!(warmup.wait_finished(Duration::from_secs(30)).await);
    let status = warmup.status();
    assert_eq!(status.state, "done", "{status:?}");
    assert!(status.enabled);
    assert_eq!(status.pages_tables, 5);
    assert!(status.pages_rows > 0 && status.pages_content_bytes > 0);
    // 首次同步为全部 chunk 建签名。
    assert!(status.signatures_added > 0);
    assert!(status.elapsed_ms.is_some() && status.finished_at_unix_ms.is_some());
    assert_eq!(store.pending_fingerprint().await.unwrap(), None);

    // 新写入一个文件：跟随任务在静默一个周期后补齐。
    let factory: Arc<dyn UnitOfWorkFactory> = Arc::new(SqlUnitOfWorkFactory::new(pool.clone()));
    let svc = IndexingService::new(
        factory,
        build_chunker(&ChunkingSettings::default()),
        Arc::new(FixedEmbedder),
        Arc::new(NullIndex),
        None,
        true,
    );
    let content = "public class QzFollowNew {}\n".to_owned();
    let item = IngestItem {
        blob_name: sha256_hex(format!("new/QzFollowNew.java{content}").as_bytes()),
        path: "new/QzFollowNew.java".into(),
        content,
    };
    svc.ingest(std::slice::from_ref(&item)).await.unwrap();
    svc.embed_pending(std::slice::from_ref(&item.blob_name), true)
        .await
        .unwrap();
    assert!(store.pending_fingerprint().await.unwrap().is_some());
    wait_until("跟随补齐签名", || warmup.status().follow_syncs >= 1).await;
    assert_eq!(store.pending_fingerprint().await.unwrap(), None);
    assert!(warmup.status().follow_signatures_added >= 1);

    let t = Instant::now();
    warmup.shutdown().await;
    assert!(t.elapsed() < Duration::from_secs(3));

    // 未开启预热：状态为 disabled，等待者立即放行。
    let off = IdentWarmup::new(store, false, 0);
    off.start();
    assert!(off.wait_finished(Duration::from_secs(5)).await);
    assert_eq!(off.status().state, "disabled");
    off.shutdown().await;
}

/// 没有经 `shutdown` 就释放预热对象（嵌入使用、容器被直接丢弃）：跟随任务在等待期间不持有它，
/// 对象随最后一个句柄释放，任务随之停止并放开它持有的存储（不再每隔几秒访问数据库）。
#[tokio::test]
async fn ident_follow_task_does_not_keep_warmup_alive() {
    let (_dir, pool, _) = indexed("warm-drop").await;
    let store = Arc::new(SqlIdentSearchStore::new(pool.clone()));
    let warmup = IdentWarmup::new(store.clone(), true, 1);
    warmup.start();
    assert!(warmup.wait_finished(Duration::from_secs(30)).await);
    let weak = Arc::downgrade(&warmup);
    drop(warmup);
    wait_until("预热对象随最后一个句柄释放", || {
        weak.strong_count() == 0 && Arc::strong_count(&store) == 1
    })
    .await;
}
