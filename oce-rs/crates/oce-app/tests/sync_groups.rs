//! 同步嵌入的组调度（`batch_upload` → `embed_sync`）：滚动补位、在途组数上界、首错收尾。
//!
//! 每个文件的正文带组标记 `group_<k>_marker`，32 个文件一组；路径索引关闭，
//! 每组恰好一次 `embed_documents`，可控 embedder 据此记录各组的开始、完成与并发。

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use oce_app::{BlobUpload, BuildOptions, Container, RetrievalApi};
use oce_config::Settings;
use oce_core::ports::Embedder;
use oce_core::{OceError, OceResult};
use tokio::sync::Semaphore;

const DIM: usize = 4;
const GROUP: usize = 32;

/// 按组标记控制行为的 embedder：`slow` 组等 `gate` 放行，`fail` 组直接失败，`hold_all` 时每组都等放行。
struct GroupEmbedder {
    slow: Option<usize>,
    fail: Option<usize>,
    hold_all: bool,
    gate: Semaphore,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    started: Mutex<Vec<usize>>,
    finished: Mutex<Vec<usize>>,
}

impl GroupEmbedder {
    fn new(slow: Option<usize>, fail: Option<usize>, hold_all: bool) -> Arc<Self> {
        Arc::new(Self {
            slow,
            fail,
            hold_all,
            gate: Semaphore::new(0),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            started: Mutex::new(Vec::new()),
            finished: Mutex::new(Vec::new()),
        })
    }

    fn started(&self) -> BTreeSet<usize> {
        self.started.lock().unwrap().iter().copied().collect()
    }

    fn finished(&self) -> BTreeSet<usize> {
        self.finished.lock().unwrap().iter().copied().collect()
    }
}

fn group_of(texts: &[String]) -> usize {
    (0..64)
        .find(|g| {
            let marker = format!("group_{g}_marker");
            texts.iter().any(|t| t.contains(&marker))
        })
        .expect("每次调用都应带组标记")
}

#[async_trait]
impl Embedder for GroupEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        let group = group_of(texts);
        self.started.lock().unwrap().push(group);
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
        if self.hold_all || self.slow == Some(group) {
            let _ = self.gate.acquire().await.map(|p| p.forget());
        } else {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        if self.fail == Some(group) {
            return Err(OceError::infra("boom"));
        }
        self.finished.lock().unwrap().push(group);
        Ok(texts.iter().map(|_| vec![0.1, 0.2, 0.3, 0.4]).collect())
    }

    async fn embed_query(&self, _text: &str) -> OceResult<Vec<f32>> {
        Ok(vec![0.1, 0.2, 0.3, 0.4])
    }
}

struct Env {
    _dir: tempfile::TempDir,
    container: Container,
}

impl Env {
    async fn new(embedder: Arc<GroupEmbedder>, sync_groups: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut s = Settings::defaults();
        s.database.url = format!(
            "sqlite+aiosqlite:///{}",
            dir.path().join("oce.db").display()
        );
        s.milvus.endpoint = dir
            .path()
            .join("oce_vectors.db")
            .to_string_lossy()
            .into_owned();
        s.milvus.dense_dim = DIM;
        s.embedding.dimensions = DIM;
        // 不会被调用：嵌入走注入的 embedder。
        s.embedding.endpoint = "http://127.0.0.1:9/v1/embeddings".into();
        s.embedding.sync_group_concurrency = sync_groups;
        s.retrieval.path_index_enabled = false;
        s.retrieval.intent_provider_enabled = false;
        s.worker.enabled = false;
        s.monitoring.enabled = false;
        let container = Container::build_with(
            s,
            Some(dir.path().to_path_buf()),
            BuildOptions {
                embedder: Some(embedder),
                ..BuildOptions::default()
            },
        )
        .await
        .unwrap();
        Self {
            _dir: dir,
            container,
        }
    }

    fn api(&self) -> Arc<dyn RetrievalApi> {
        self.container.retrieval.clone()
    }
}

/// `groups` 组、每组 32 个文件；第 k 组的每个文件都带 `group_k_marker`。
fn files(groups: usize) -> Vec<BlobUpload> {
    (0..groups * GROUP)
        .map(|i| {
            let g = i / GROUP;
            BlobUpload {
                path: format!("src/m{i:04}.py"),
                // 标记写进函数名与函数体：不依赖切块器是否保留顶层注释。
                content: format!(
                    "def group_{g}_marker_func_{i}(value):\n    \"\"\"group_{g}_marker\"\"\"\n    return value + {i}\n"
                ),
            }
        })
        .collect()
}

async fn wait_for(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..500 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("等待超时: {what}");
}

/// 第 0 组卡住时，另一个槽位要连续补上第 1、2、3 组并做完；原来的成对等待会卡在第 2 组之前。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_group_does_not_block_refill() {
    let embedder = GroupEmbedder::new(Some(0), None, false);
    let env = Env::new(embedder.clone(), 2).await;
    let api = env.api();
    let upload = tokio::spawn(async move { api.batch_upload(files(4), None).await });

    wait_for("第 1–3 组在第 0 组卡住期间做完", || {
        embedder.finished() == BTreeSet::from([1, 2, 3])
    })
    .await;
    assert!(!upload.is_finished(), "第 0 组仍卡着，上传不能提前返回");
    assert!(
        embedder.max_in_flight.load(Ordering::SeqCst) <= 2,
        "在途组数超过 2: {}",
        embedder.max_in_flight.load(Ordering::SeqCst)
    );

    embedder.gate.add_permits(1);
    let names = upload.await.unwrap().unwrap().blob_names;
    assert_eq!(names.len(), 4 * GROUP);
    let missing = env.api().find_missing(names).await.unwrap();
    assert!(missing.unknown.is_empty() && missing.nonindexed.is_empty());
    assert_eq!(embedder.finished(), BTreeSet::from([0, 1, 2, 3]));
}

/// 每组都卡住时，在途组数恰好停在上限 N，不多取；放行后全部做完。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_flight_groups_never_exceed_limit() {
    let embedder = GroupEmbedder::new(None, None, true);
    let env = Env::new(embedder.clone(), 3).await;
    let api = env.api();
    let upload = tokio::spawn(async move { api.batch_upload(files(6), None).await });

    wait_for("3 组进入嵌入", || {
        embedder.in_flight.load(Ordering::SeqCst) == 3
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(embedder.started(), BTreeSet::from([0, 1, 2]), "不能多取组");

    embedder.gate.add_permits(100);
    let names = upload.await.unwrap().unwrap().blob_names;
    let missing = env.api().find_missing(names).await.unwrap();
    assert!(missing.nonindexed.is_empty());
    assert_eq!(embedder.max_in_flight.load(Ordering::SeqCst), 3);
    assert_eq!(embedder.finished(), (0..6).collect::<BTreeSet<_>>());
}

/// 第 0 组失败：立即返回错误，丢弃卡住的第 1 组，之后不再取第 2、3 组；没有任何 blob 被误标 ready。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_failure_stops_taking_groups_and_marks_nothing_ready() {
    let embedder = GroupEmbedder::new(Some(1), Some(0), false);
    let env = Env::new(embedder.clone(), 2).await;
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        env.api().batch_upload(files(4), None),
    )
    .await
    .expect("首个错误应立即返回，不等卡住的组");
    assert!(result.is_err());

    // 留出时间：若还有组在后台被取走，这里会看到。
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        embedder.started().is_subset(&BTreeSet::from([0, 1])),
        "失败后不应再取新组: {:?}",
        embedder.started()
    );
    assert!(embedder.finished().is_empty());

    let names: Vec<String> = files(4)
        .into_iter()
        .map(|b| oce_app::compute_blob_name(&b.path, &b.content))
        .collect();
    let missing = env.api().find_missing(names.clone()).await.unwrap();
    assert!(missing.unknown.is_empty());
    assert_eq!(
        missing.nonindexed.len(),
        names.len(),
        "不能有 blob 被置 ready"
    );
}
