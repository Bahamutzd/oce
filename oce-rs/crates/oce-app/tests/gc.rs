//! 索引清理（GC）端到端：SQLite 临时文件库 + 嵌入式向量库 + 注入的确定性嵌入器（重排关闭）。
//! 「很久没用」用直接改库里的时间模拟（chains.updated_at / last_used_at、blobs.last_seen）。

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use oce_app::{AdminApi, BlobUpload, BuildOptions, Container, RetrievalApi};
use oce_config::Settings;
use oce_core::OceResult;
use oce_core::ports::Embedder;
use oce_db::DbPool;

const DIM: usize = 8;

/// 按字节散列的确定性向量：同一文本恒得同一向量，不访问网络。
struct HashEmbedder;

fn vector(text: &str) -> Vec<f32> {
    let mut v = [0f32; DIM];
    for (i, b) in text.bytes().enumerate() {
        v[i % DIM] += f32::from(b) / 255.0 + 0.01;
    }
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-6);
    v.iter().map(|x| x / norm).collect()
}

#[async_trait]
impl Embedder for HashEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|t| vector(t)).collect())
    }

    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        Ok(vector(text))
    }
}

struct Env {
    _dir: tempfile::TempDir,
    db_url: String,
    container: Container,
}

impl Env {
    async fn new(tweak: impl FnOnce(&mut Settings)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!(
            "sqlite+aiosqlite:///{}",
            dir.path().join("oce.db").display()
        );
        let mut s = Settings::defaults();
        s.database.url = db_url.clone();
        s.milvus.endpoint = dir
            .path()
            .join("oce_vectors.db")
            .to_string_lossy()
            .into_owned();
        s.milvus.dense_dim = DIM;
        s.embedding.dimensions = DIM;
        // 不会被调用：嵌入走注入的 embedder。
        s.embedding.endpoint = "http://127.0.0.1:9/v1/embeddings".into();
        s.rerank.enabled = false;
        s.retrieval.intent_provider_enabled = false;
        s.worker.enabled = false;
        s.monitoring.enabled = false;
        tweak(&mut s);
        let container = Container::build_with(
            s,
            Some(dir.path().to_path_buf()),
            BuildOptions {
                embedder: Some(Arc::new(HashEmbedder)),
                ..BuildOptions::default()
            },
        )
        .await
        .unwrap();
        Self {
            _dir: dir,
            db_url,
            container,
        }
    }

    fn api(&self) -> &Arc<dyn RetrievalApi> {
        &self.container.retrieval
    }

    fn admin(&self) -> &Arc<dyn AdminApi> {
        &self.container.admin
    }

    /// 另开一个连接池直接改时间（同一个库文件）。
    async fn exec(&self, sql: &str, at: DateTime<Utc>, arg: Option<&str>) {
        let pool = oce_db::connect_and_migrate(&self.db_url, 1, 0)
            .await
            .unwrap();
        let DbPool::Sqlite(sp) = &pool else {
            unreachable!()
        };
        let mut q = sqlx::query(sql).bind(at);
        if let Some(arg) = arg {
            q = q.bind(arg.to_owned());
        }
        q.execute(sp).await.unwrap();
        pool.close().await;
    }

    /// 链很久没同步、也没被检索用过。
    async fn age_chain(&self, chain_id: &str, days: i64) {
        let at = Utc::now() - chrono::Duration::days(days);
        self.exec(
            "UPDATE chains SET updated_at = ?1, last_used_at = ?1 WHERE chain_id = ?2",
            at,
            Some(chain_id),
        )
        .await;
    }

    /// 全部 blob 很久没上传 / 同步。
    async fn age_blobs(&self, days: i64) {
        let at = Utc::now() - chrono::Duration::days(days);
        self.exec("UPDATE blobs SET last_seen = ?", at, None).await;
    }

    async fn upload(&self, files: Vec<BlobUpload>) -> Vec<String> {
        self.api()
            .batch_upload(files, None)
            .await
            .unwrap()
            .blob_names
    }

    async fn checkpoint(&self, names: &[String]) -> String {
        self.api()
            .checkpoint(None, names.to_vec(), vec![])
            .await
            .unwrap()
            .new_checkpoint_id
    }

    async fn blob_total(&self) -> i64 {
        self.admin().index_inventory().await.unwrap().blob_total
    }

    async fn unknown(&self, names: &[String]) -> usize {
        self.api()
            .find_missing(names.to_vec())
            .await
            .unwrap()
            .unknown
            .len()
    }
}

fn files(prefix: &str, n: usize) -> Vec<BlobUpload> {
    (0..n)
        .map(|i| BlobUpload {
            path: format!("{prefix}/mod_{i}.py"),
            content: format!(
                "def {prefix}_handler_{i}(request):\n    \"\"\"Handle {prefix} request number {i}.\"\"\"\n    return request.{prefix}_{i}\n"
            ),
        })
        .collect()
}

fn chain_id(token: &str) -> String {
    token.split(':').next().unwrap().to_owned()
}

fn concat(a: &[String], b: &[String]) -> Vec<String> {
    a.iter().chain(b).cloned().collect()
}

/// 两条链共享一部分 blob：A 只检索、不同步（updated_at 与全部 blob 的 last_seen 都是 40 天前），B 40 天没用。
/// 30 天 TTL 的 GC 只删 B 和它独有的 blob；A 的成员（含与 B 共享的）一个不删。dry_run 不改任何数据。
#[tokio::test]
async fn retrieval_only_chain_survives_gc_and_keeps_shared_blobs() {
    let env = Env::new(|_| {}).await;
    let shared = env.upload(files("shared", 2)).await;
    let only_a = env.upload(files("alpha", 2)).await;
    let only_b = env.upload(files("beta", 2)).await;
    let token_a = env.checkpoint(&concat(&shared, &only_a)).await;
    let token_b = env.checkpoint(&concat(&shared, &only_b)).await;
    let (a, b) = (chain_id(&token_a), chain_id(&token_b));
    env.age_chain(&a, 40).await;
    env.age_chain(&b, 40).await;
    env.age_blobs(40).await;

    // 只检索 A：后台记录最后使用时间（不阻塞检索）。
    env.api()
        .retrieve(
            "alpha handler request",
            Some(token_a.clone()),
            vec![],
            vec![],
        )
        .await
        .unwrap();
    let mut used = None;
    for _ in 0..250 {
        let chains = env.admin().list_chains().await.unwrap();
        let item = chains
            .chains
            .iter()
            .find(|c| c.summary.chain_id == a)
            .unwrap();
        if item.summary.last_used_at > Utc::now() - chrono::Duration::minutes(5) {
            used = Some(item.clone());
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let used = used.expect("检索后应记录链 A 的最后使用时间");
    assert!(used.summary.updated_at < Utc::now() - chrono::Duration::days(39));
    assert_eq!(used.last_active_at, used.summary.last_used_at);
    assert!(used.expires_at.unwrap() > Utc::now() + chrono::Duration::days(29));

    let dry = env.admin().run_gc(30, true, 1000).await.unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.expired_chains, 1, "只有 B 过期");
    assert_eq!(
        (dry.expired_blobs, dry.deletable_blobs),
        (2, 2),
        "只有 B 独有的 blob"
    );
    assert!(dry.deletable_vectors >= 2);
    assert_eq!(
        (dry.deleted_chains, dry.deleted_blobs, dry.deleted_vectors),
        (0, 0, 0)
    );
    assert_eq!(env.blob_total().await, 6, "dry_run 不删 blob");
    assert_eq!(
        env.admin().list_chains().await.unwrap().total,
        2,
        "dry_run 不删链"
    );

    let real = env.admin().run_gc(30, false, 1000).await.unwrap();
    assert_eq!((real.expired_chains, real.deleted_chains), (1, 1));
    assert_eq!((real.expired_blobs, real.deleted_blobs), (2, 2));
    assert_eq!(real.deleted_vectors, dry.deletable_vectors);
    assert!(real.batches >= 1);
    assert_eq!(
        env.unknown(&concat(&shared, &only_a)).await,
        0,
        "A 的成员全部保留"
    );
    assert_eq!(env.unknown(&only_b).await, 2);
    let status = env.api().blob_status(vec![], Some(token_b)).await.unwrap();
    assert!(status.checkpoint_not_found);
    let status = env
        .api()
        .blob_status(vec![], Some(token_a.clone()))
        .await
        .unwrap();
    assert!(!status.checkpoint_not_found);
    env.api()
        .retrieve("shared handler", Some(token_a), vec![], vec![])
        .await
        .unwrap();
    // 删掉的 blob 的向量也已删除：用 added 指名它们检索不到任何片段。
    let gone = env
        .api()
        .retrieve("beta handler request", None, only_b, vec![])
        .await
        .unwrap();
    assert!(!gone.formatted_retrieval.contains("Path:"));

    let again = env.admin().run_gc(30, false, 1000).await.unwrap();
    assert_eq!(
        (
            again.expired_chains,
            again.expired_blobs,
            again.deleted_blobs
        ),
        (0, 0, 0)
    );
    // limit 只限制本次检查的 blob 数；TTL 0 时全部链与 blob 都过期。上面的查缺命中刷新了 A 的成员的
    // last_seen（宽限内不删），这里重新把它们改旧。
    env.age_blobs(40).await;
    let limited = env.admin().run_gc(0, true, 1).await.unwrap();
    assert_eq!((limited.expired_chains, limited.expired_blobs), (1, 1));
}

/// 按链删除：只删只属于这些链的 blob；共享 blob 与另一条链完好；dry_run 与实删一致且不改数据。
#[tokio::test]
async fn delete_chains_keeps_blobs_of_other_chains() {
    let env = Env::new(|_| {}).await;
    let shared = env.upload(files("shared", 2)).await;
    let only_a = env.upload(files("alpha", 2)).await;
    let only_b = env.upload(files("beta", 3)).await;
    let token_a = env.checkpoint(&concat(&shared, &only_a)).await;
    let token_b = env.checkpoint(&concat(&shared, &only_b)).await;
    let (a, b) = (chain_id(&token_a), chain_id(&token_b));
    // 刚上传、刚同步的 blob 在宽限内不删（见下一个测试）；这里模拟一天前同步的工作区。
    env.age_blobs(1).await;

    let dry = env
        .admin()
        .delete_chains(vec![token_a.clone(), "missing-chain".into()], true)
        .await
        .unwrap();
    assert!(dry.dry_run);
    assert_eq!((dry.requested_chains, dry.found_chains), (2, 1));
    assert_eq!(dry.missing_chain_ids, vec!["missing-chain".to_owned()]);
    assert_eq!((dry.member_blobs, dry.deletable_blobs), (4, 2));
    assert!(dry.deletable_vectors >= 2);
    assert_eq!((dry.deleted_chains, dry.deleted_blobs), (0, 0));
    // 两条都删时共享 blob 只计一次。
    let both = env
        .admin()
        .delete_chains(vec![a.clone(), b.clone()], true)
        .await
        .unwrap();
    assert_eq!((both.member_blobs, both.deletable_blobs), (9, 7));
    assert_eq!(env.blob_total().await, 7, "dry_run 不删 blob");
    assert_eq!(env.admin().list_chains().await.unwrap().total, 2);

    let real = env
        .admin()
        .delete_chains(vec![a.clone()], false)
        .await
        .unwrap();
    assert_eq!((real.found_chains, real.deleted_chains), (1, 1));
    assert_eq!((real.deletable_blobs, real.deleted_blobs), (2, 2));
    assert_eq!(real.deleted_vectors, dry.deletable_vectors);
    assert_eq!(env.unknown(&only_a).await, 2);
    assert_eq!(
        env.unknown(&concat(&shared, &only_b)).await,
        0,
        "B 的成员全部保留"
    );
    let chains = env.admin().list_chains().await.unwrap();
    assert_eq!(chains.total, 1);
    assert_eq!(chains.chains[0].summary.chain_id, b);
    assert_eq!(chains.chains[0].summary.total_blobs, 5);
    env.api()
        .retrieve("shared handler", Some(token_b), vec![], vec![])
        .await
        .unwrap();
    let status = env.api().blob_status(vec![], Some(token_a)).await.unwrap();
    assert!(status.checkpoint_not_found);

    // 再删一次：链已不存在，什么都不删。
    let again = env.admin().delete_chains(vec![a], false).await.unwrap();
    assert_eq!((again.found_chains, again.deleted_blobs), (0, 0));
    assert!(env.admin().delete_chains(vec![], true).await.is_err());
}

/// 自动清理：启动后按初始延迟跑第一轮，结果记在清理状态里（库存报表的 `gc` 字段）；关闭时任务停止。
#[tokio::test]
async fn auto_gc_runs_after_start_and_reports_last_result() {
    let env = Env::new(|s| {
        s.gc.auto_initial_delay_seconds = 0;
        s.gc.auto_interval_hours = 1;
        s.gc.ttl_days = 30;
    })
    .await;
    let old = env.upload(files("legacy", 3)).await;
    let token = env.checkpoint(&old).await;
    let fresh = env.upload(files("fresh", 2)).await;
    env.checkpoint(&fresh).await;
    env.age_chain(&chain_id(&token), 45).await;
    env.age_blobs(45).await;

    let before = env.admin().gc_status().await.unwrap();
    assert!(before.auto_enabled);
    assert_eq!((before.auto_interval_hours, before.ttl_days), (1, 30));
    assert!(before.last_auto.is_none());

    env.container.start().await.unwrap();
    let mut status = None;
    for _ in 0..250 {
        let s = env.admin().gc_status().await.unwrap();
        // 一轮跑完后任务才排下一轮：两者都就绪再断言。
        let next_scheduled = s
            .next_auto_at
            .is_some_and(|at| at > Utc::now() + chrono::Duration::minutes(50));
        if s.last_auto.is_some() && next_scheduled {
            status = Some(s);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let status = status.expect("自动清理应在启动后运行一轮");
    let record = status.last_auto.unwrap();
    assert!(!record.skipped);
    assert!(record.error.is_none(), "{:?}", record.error);
    let result = record.result.unwrap();
    assert!(!result.dry_run);
    assert_eq!((result.deleted_chains, result.deleted_blobs), (1, 3));
    assert!(record.finished_at >= record.started_at);
    assert!(status.next_auto_at.unwrap() < Utc::now() + chrono::Duration::minutes(61));
    assert_eq!(env.unknown(&old).await, 3);
    assert_eq!(env.unknown(&fresh).await, 0, "新近同步的链与 blob 保留");
    env.container.shutdown().await;
}

/// 自动清理对不被任何存活链引用的 blob 用 `GC_ORPHAN_TTL_DAYS`（这里 3 天）：5 天没同步的孤儿删掉，2 天的留着；
/// 存活链的成员再旧也不删。手动 GC 仍按请求里的 `ttl_days`（30 天时 5 天的孤儿不算过期）。
#[tokio::test]
async fn auto_gc_drops_orphan_blobs_after_orphan_ttl() {
    let env = Env::new(|s| {
        s.gc.auto_initial_delay_seconds = 0;
        s.gc.auto_interval_hours = 1;
        s.gc.ttl_days = 30;
        s.gc.orphan_ttl_days = 3;
    })
    .await;
    let kept = env.upload(files("member", 2)).await;
    env.checkpoint(&kept).await;
    let stale = env.upload(files("superseded", 2)).await;
    let recent = env.upload(files("pending", 2)).await;
    env.age_blobs(5).await;
    env.exec(
        "UPDATE blobs SET last_seen = ?1 WHERE path LIKE ?2",
        Utc::now() - chrono::Duration::days(2),
        Some("pending/%"),
    )
    .await;

    let manual = env.admin().run_gc(30, true, 1000).await.unwrap();
    assert_eq!(
        (manual.orphan_ttl_days, manual.expired_blobs),
        (30, 0),
        "手动 GC 按 ttl_days"
    );
    let status = env.admin().gc_status().await.unwrap();
    assert_eq!((status.ttl_days, status.orphan_ttl_days), (30, 3));

    env.container.start().await.unwrap();
    let mut record = None;
    for _ in 0..250 {
        if let Some(r) = env.admin().gc_status().await.unwrap().last_auto {
            record = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let record = record.expect("自动清理应在启动后运行一轮");
    assert!(record.error.is_none(), "{:?}", record.error);
    let result = record.result.unwrap();
    assert_eq!(result.orphan_ttl_days, 3);
    assert_eq!((result.deleted_chains, result.deleted_blobs), (0, 2));
    assert_eq!(env.unknown(&stale).await, 2, "超过 3 天的孤儿被清理");
    assert_eq!(env.unknown(&recent).await, 0, "不到 3 天的孤儿保留");
    assert_eq!(env.unknown(&kept).await, 0, "存活链的成员保留");
    env.container.shutdown().await;
}

/// 只靠 `added_blobs` 检索、从不建 checkpoint 的文件：检索在后台刷新它们的 `last_seen`，
/// 孤儿清理（这里用 3 天 TTL 的手动 GC 模拟）不删；同一请求里被 `deleted_blobs` 排除的、
/// 没被检索用到的同龄孤儿照删。
#[tokio::test]
async fn retrieval_by_added_blobs_keeps_orphans_alive() {
    let env = Env::new(|_| {}).await;
    let used = env.upload(files("adhoc", 2)).await;
    let idle = env.upload(files("idle", 2)).await;
    env.age_blobs(5).await;
    let hit = env
        .api()
        .retrieve(
            "adhoc handler request",
            None,
            concat(&idle, &used),
            idle.clone(),
        )
        .await
        .unwrap();
    assert!(hit.formatted_retrieval.contains("adhoc/mod_"));
    // 刷新在后台：等到 3 天 TTL 的预演只剩没被用到的两个。
    let mut expired = 0;
    for _ in 0..250 {
        expired = env
            .admin()
            .run_gc(3, true, 1000)
            .await
            .unwrap()
            .expired_blobs;
        if expired == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(expired, 2);
    let real = env.admin().run_gc(3, false, 1000).await.unwrap();
    assert_eq!(real.deleted_blobs, 2);
    assert_eq!(env.unknown(&used).await, 0, "检索用到的保留");
    assert_eq!(env.unknown(&idle).await, 2, "没用到的清理");
}

/// 自动清理关闭（任一开关为 0）：不装配任务，状态与链列表如实反映。
#[tokio::test]
async fn auto_gc_can_be_disabled() {
    let env = Env::new(|s| s.gc.auto_interval_hours = 0).await;
    let status = env.admin().gc_status().await.unwrap();
    assert!(!status.auto_enabled);
    assert!(status.next_auto_at.is_none());
    let names = env.upload(files("solo", 1)).await;
    env.checkpoint(&names).await;
    let chains = env.admin().list_chains().await.unwrap();
    assert_eq!(chains.auto_gc_ttl_days, None);
    assert_eq!(chains.chains[0].expires_at, None);
}

/// 按链删除也有宽限：刚同步过的链被删掉时，它独有的 blob 最近刷新过 last_seen（可能正被别的工作区查缺命中、
/// 等着提交 checkpoint），不删、计入 `skipped_recent`，留给之后的自动清理；dry_run 同样报告。
#[tokio::test]
async fn delete_chains_skips_recently_seen_blobs() {
    let env = Env::new(|_| {}).await;
    let only_a = env.upload(files("alpha", 2)).await;
    let token_a = env.checkpoint(&only_a).await;
    let a = chain_id(&token_a);

    let dry = env
        .admin()
        .delete_chains(vec![a.clone()], true)
        .await
        .unwrap();
    assert_eq!((dry.deletable_blobs, dry.skipped_recent), (0, 2));
    let real = env
        .admin()
        .delete_chains(vec![a.clone()], false)
        .await
        .unwrap();
    assert_eq!(real.deleted_chains, 1);
    assert_eq!((real.deleted_blobs, real.skipped_recent), (0, 2));
    assert_eq!(env.blob_total().await, 2, "宽限内的 blob 保留");

    // 宽限关闭时照删（与改动前的行为相同）。
    let env = Env::new(|s| s.gc.recent_grace_hours = 0).await;
    let only_a = env.upload(files("alpha", 2)).await;
    let a = chain_id(&env.checkpoint(&only_a).await);
    let real = env.admin().delete_chains(vec![a], false).await.unwrap();
    assert_eq!((real.deleted_blobs, real.skipped_recent), (2, 0));
    assert_eq!(env.blob_total().await, 0);
}

/// 查缺与 checkpoint 之间的误删窗口（审阅 P1-2）：工作区 B 查缺发现 X 已就绪就不上传，等别的文件嵌入完才提交
/// checkpoint。查缺命中刷新了 X 的 last_seen，期间的清理（哪怕 TTL 为 0）因宽限不删它；
/// 万一仍被删掉（这里用改旧 last_seen 模拟窗口超过宽限），checkpoint 响应列出缺失的 X，补传后照常检索。
#[tokio::test]
async fn find_missing_hit_protects_blob_until_checkpoint() {
    let env = Env::new(|_| {}).await;
    let x = env.upload(files("shared", 1)).await;
    env.age_blobs(40).await;

    // B 查缺：X 已存在。
    assert_eq!(env.unknown(&x).await, 0);
    // A 链从没建过，X 不被任何链引用；TTL 0 的清理也因宽限不删它。
    for ttl in [30, 0] {
        let gc = env.admin().run_gc(ttl, false, 1000).await.unwrap();
        assert_eq!(gc.deleted_blobs, 0, "ttl={ttl}");
    }
    let done = env.api().checkpoint(None, x.clone(), vec![]).await.unwrap();
    assert!(done.missing_blob_names.is_empty());

    // 窗口超过宽限：X 被清掉之后 B 才提交 checkpoint。
    let y = env.upload(files("lonely", 1)).await;
    env.age_blobs(40).await;
    assert_eq!(env.unknown(&y).await, 0);
    env.age_blobs(40).await;
    let gc = env.admin().run_gc(30, false, 1000).await.unwrap();
    assert_eq!(gc.deleted_blobs, 1, "只删不被任何链引用的 y");
    let late = env.api().checkpoint(None, y.clone(), vec![]).await.unwrap();
    assert_eq!(late.missing_blob_names, y, "checkpoint 告诉客户端补传");
    // 客户端补传后，同一条链照常检索，下一次推进不再报缺失。
    env.upload(files("lonely", 1)).await;
    let token = late.new_checkpoint_id;
    let hit = env
        .api()
        .retrieve(
            "lonely handler request",
            Some(token.clone()),
            vec![],
            vec![],
        )
        .await
        .unwrap();
    assert!(hit.formatted_retrieval.contains("lonely/mod_0.py"));
    let next = env
        .api()
        .checkpoint(Some(token), vec![], vec![])
        .await
        .unwrap();
    assert!(next.missing_blob_names.is_empty());
}

/// 缺失成员超过一次响应的上限（5000）时带 `missing_has_more`，只列前 5000 个（按名字升序）。
#[tokio::test]
async fn checkpoint_reports_has_more_beyond_limit() {
    let env = Env::new(|_| {}).await;
    let names: Vec<String> = (0..5001).map(|i| format!("{i:064x}")).collect();
    let done = env
        .api()
        .checkpoint(None, names.clone(), vec![])
        .await
        .unwrap();
    assert_eq!(done.missing_blob_names.len(), 5000);
    assert!(done.missing_has_more);
    assert_eq!(done.missing_blob_names[0], names[0]);
    // 恰好 5000 个时没有更多。
    let done = env
        .api()
        .checkpoint(None, names[..5000].to_vec(), vec![])
        .await
        .unwrap();
    assert_eq!(done.missing_blob_names.len(), 5000);
    assert!(!done.missing_has_more);
}
