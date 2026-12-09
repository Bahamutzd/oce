//! 监听事件风暴下 `pending_paths` 有界、溢出后全量重扫与就绪状态无竞态。

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use oce_client::error::ClientResult;
use oce_client::indexer::{
    IgnoreMatcher, IndexerBackend, IndexerRuntime, MAX_PENDING_PATHS, MatcherFactory, WaitStatus,
    WatchControl, WatchFactory, WorkspaceIndexer,
};
use oce_client::models::RetrievalResult;
use oce_client::runtime::ClientSettings;
use oce_client::watcher::{ChangeBatch, ChangeCallback};

struct NoWatch;
impl WatchControl for NoWatch {
    fn stop(&self) {}
    fn join(&mut self, _timeout: Option<Duration>) {}
}

struct AllowAll;
impl IgnoreMatcher for AllowAll {
    fn ignores(&self, _path: &str, _is_dir: bool) -> bool {
        false
    }
}

#[derive(Default)]
struct Counters {
    full: AtomicUsize,
    incremental: AtomicUsize,
    invalidated: AtomicUsize,
    /// 同步被卡住时为 true（模拟慢上传）。
    held: Mutex<bool>,
    released: Condvar,
}

struct Runtime(Arc<Counters>);

impl Runtime {
    fn block_if_held(&self) {
        let mut held = self.0.held.lock().unwrap();
        while *held {
            held = self.0.released.wait(held).unwrap();
        }
    }
}

impl IndexerRuntime for Runtime {
    fn sync(&mut self) -> ClientResult<()> {
        self.block_if_held();
        self.0.full.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn sync_paths(&mut self, _paths: &HashSet<PathBuf>) -> ClientResult<()> {
        self.block_if_held();
        self.0.incremental.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn retrieve(&mut self, _query: &str) -> ClientResult<RetrievalResult> {
        unreachable!("本测试不检索")
    }
    fn invalidate_matcher(&mut self) {
        self.0.invalidated.fetch_add(1, Ordering::SeqCst);
    }
    fn close(&mut self) {}
}

fn release(counters: &Counters) {
    *counters.held.lock().unwrap() = false;
    counters.released.notify_all();
}

fn indexer(root: &Path, counters: &Arc<Counters>) -> WorkspaceIndexer {
    let settings = ClientSettings {
        root: root.to_path_buf(),
        api_url: "http://127.0.0.1:1".to_string(),
        api_key: "k".to_string(),
        state_path: None,
        runtime_patterns: Vec::new(),
        upload_concurrency: 1,
        http_timeout: Duration::from_secs(1),
    };
    let backend = IndexerBackend {
        runtime: Box::new(Runtime(Arc::clone(counters))),
        watch_factory: Arc::new(|_: &Path, _: ChangeCallback, _: u64| {
            Ok(Box::new(NoWatch) as Box<dyn WatchControl>)
        }) as WatchFactory,
        matcher_factory: Arc::new(|_: &Path, _: &[String]| {
            Arc::new(AllowAll) as Arc<dyn IgnoreMatcher>
        }) as MatcherFactory,
    };
    WorkspaceIndexer::new(settings, backend, 10)
}

fn storm(root: &Path, range: std::ops::Range<usize>) -> HashSet<PathBuf> {
    range.map(|i| root.join(format!("gen/f{i}.rs"))).collect()
}

fn ready(indexer: &WorkspaceIndexer) {
    let status = indexer
        .wait_until_ready(Some(Duration::from_secs(10)))
        .unwrap();
    assert_eq!(status, WaitStatus::Ready, "{:?}", indexer.status());
}

#[test]
fn pending_paths_are_bounded_and_overflow_forces_full_resync() {
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    let counters = Arc::new(Counters::default());
    let indexer = indexer(&root, &counters);
    indexer.start(true).unwrap();
    ready(&indexer);
    assert_eq!(counters.full.load(Ordering::SeqCst), 1);

    // 同步被卡住（慢上传）期间，持续涌入大量不同路径与重复事件。
    *counters.held.lock().unwrap() = true;
    indexer.notify_changes(storm(&root, 0..10));
    std::thread::sleep(Duration::from_millis(200)); // 让工作线程取走这一批并卡在同步里
    let mut max_seen = 0;
    for round in 0..4 {
        indexer.notify_changes(storm(&root, round * 7_000..round * 7_000 + 7_000));
        indexer.notify_changes(storm(&root, 0..7_000)); // 重复事件
        max_seen = max_seen.max(indexer.pending_path_count());
        assert!(indexer.pending_path_count() <= MAX_PENDING_PATHS);
    }
    assert!(max_seen > 0);
    // 溢出后已经改为全量重扫，不再保留逐路径记录。
    assert_eq!(indexer.pending_path_count(), 0);
    assert_ne!(indexer.status().status, "ready");

    release(&counters);
    ready(&indexer);
    let status = indexer.status();
    assert_eq!(status.synced_generation, status.requested_generation);
    // 溢出重扫走全量同步并作废了规则视图。
    assert!(counters.full.load(Ordering::SeqCst) >= 2);
    assert!(counters.invalidated.load(Ordering::SeqCst) >= 1);
    assert_eq!(indexer.pending_path_count(), 0);
    indexer.stop();
}

#[test]
fn watcher_rescan_marker_triggers_full_sync_and_rules_invalidation() {
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    let counters = Arc::new(Counters::default());
    let indexer = indexer(&root, &counters);
    indexer.start(true).unwrap();
    ready(&indexer);
    let full_before = counters.full.load(Ordering::SeqCst);
    indexer.notify_batch(ChangeBatch {
        paths: HashSet::new(),
        rescan: true,
    });
    ready(&indexer);
    assert_eq!(counters.full.load(Ordering::SeqCst), full_before + 1);
    assert_eq!(counters.invalidated.load(Ordering::SeqCst), 1);
    assert_eq!(counters.incremental.load(Ordering::SeqCst), 0);
    indexer.stop();
}

#[test]
fn full_pending_keeps_no_redundant_paths_but_advances_generation() {
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    let counters = Arc::new(Counters::default());
    // 首次同步被卡住：尚未初始化，所有事件都并入下一次全量重扫。
    *counters.held.lock().unwrap() = true;
    let indexer = indexer(&root, &counters);
    indexer.start(true).unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let generation = indexer.status().requested_generation;
    for i in 0..50 {
        indexer.notify_changes(storm(&root, i * 10..i * 10 + 10));
    }
    assert_eq!(
        indexer.pending_path_count(),
        0,
        "未初始化时走全量，不保留路径"
    );
    assert_eq!(indexer.status().requested_generation, generation + 50);
    release(&counters);
    ready(&indexer);
    assert_eq!(indexer.status().synced_generation, generation + 50);
    indexer.stop();
}

#[cfg(unix)]
#[test]
fn rescan_marker_survives_gitignore_symlink_outside_root() {
    let outer = tempfile::tempdir().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    std::fs::write(outer.path().join("shared.ignore"), "*.log\n").unwrap();
    std::os::unix::fs::symlink(outer.path().join("shared.ignore"), root.join(".gitignore"))
        .unwrap();
    let counters = Arc::new(Counters::default());
    let indexer = indexer(&root, &counters);
    indexer.start(true).unwrap();
    ready(&indexer);
    let full_before = counters.full.load(Ordering::SeqCst);
    indexer.notify_batch(ChangeBatch {
        paths: HashSet::new(),
        rescan: true,
    });
    ready(&indexer);
    assert_eq!(counters.full.load(Ordering::SeqCst), full_before + 1);
    assert_eq!(counters.invalidated.load(Ordering::SeqCst), 1);
    indexer.stop();
}
