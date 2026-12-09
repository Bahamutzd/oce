//! 对应 Python `watcher.py`：后台线程监听工作区，按防抖窗口批量回调变更路径
//! （忽略 `.git`、`.oce-client` 内部目录）。
//!
//! 防抖：收到第一个事件后持续收集，直到 `debounce_ms` 内没有新事件才一次性回调（连续写入时最长等 10 个窗口）。

use std::collections::HashSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};

use crate::util::strip_verbatim;
use crate::error::{ClientError, ClientResult};

/// 一个防抖窗口内合并后的变更批次。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChangeBatch {
    /// 变更的绝对路径集合；`rescan` 为真时为空（逐路径信息已放弃）。
    pub paths: HashSet<PathBuf>,
    /// 需要全量重扫（并作废忽略规则视图）：事件数超预算或内核/notify 报告事件丢失。
    /// 这是独立信号，不依赖任何路径，因此规则文件是符号链接等情形也不会被消费者误判。
    pub rescan: bool,
}

/// 变更回调：参数为一个防抖窗口内合并后的批次。
pub type ChangeCallback = Box<dyn Fn(ChangeBatch) + Send + Sync + 'static>;

const INTERNAL_DIRECTORIES: [&str; 2] = [".git", ".oce-client"];

/// 轮询停止标志的间隔。
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Python `_is_relevant`：路径任一层级是内部目录就忽略。
fn is_relevant(path: &Path) -> bool {
    !path.components().any(|component| {
        component
            .as_os_str()
            .to_str()
            .is_some_and(|part| INTERNAL_DIRECTORIES.contains(&part))
    })
}

/// 一个防抖窗口内最多合并的不同路径数；超出后放弃逐路径记录，改为「需全量重扫」。
/// 按每条约 150 字节估算，上界约 3 MB。
pub const DEFAULT_MAX_PENDING_PATHS: usize = 20_000;

/// 防抖窗口内合并后的待处理事件（有界）。
enum Batch {
    Paths(HashSet<PathBuf>),
    Rescan,
}

#[derive(Default)]
struct PendingInner {
    paths: HashSet<PathBuf>,
    /// 路径数超预算或收到 rescan 标志：此后不再记录路径，flush 时整体交付「全量重扫」。
    overflow: bool,
    first_at: Option<Instant>,
    last_at: Option<Instant>,
}

/// notify 回调与消费线程之间共享的有界待处理集合（取代无界 channel）。
struct PendingEvents {
    inner: Mutex<PendingInner>,
    cond: Condvar,
    max_paths: usize,
}

impl PendingEvents {
    fn new(max_paths: usize) -> Self {
        Self {
            inner: Mutex::new(PendingInner::default()),
            cond: Condvar::new(),
            max_paths: max_paths.max(1),
        }
    }

    fn lock(&self) -> MutexGuard<'_, PendingInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// 在 notify 回调里调用：按路径合并；超过预算时清空并标记溢出（不丢事件，消费者会全量重扫）。
    fn push(&self, paths: impl IntoIterator<Item = PathBuf>, rescan: bool) {
        let mut inner = self.lock();
        let mut touched = rescan;
        if rescan {
            inner.overflow = true;
        }
        for path in paths {
            touched = true;
            if inner.overflow {
                // 已经要全量重扫：逐路径信息没有价值，不再保留。
                break;
            }
            inner.paths.insert(path);
            if inner.paths.len() > self.max_paths {
                inner.overflow = true;
            }
        }
        if inner.overflow {
            inner.paths = HashSet::new();
        }
        if touched {
            let now = Instant::now();
            if inner.first_at.is_none() {
                inner.first_at = Some(now);
            }
            inner.last_at = Some(now);
            drop(inner);
            self.cond.notify_one();
        }
    }

    /// 等待至多 `poll`；窗口已静默 `debounce`（或连续写入超过 `max_wait`）时取走一批。
    fn wait_batch(&self, poll: Duration, debounce: Duration, max_wait: Duration) -> Option<Batch> {
        let mut inner = self.lock();
        if inner.first_at.is_none() {
            inner = self
                .cond
                .wait_timeout(inner, poll)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        let (first_at, last_at) = (inner.first_at?, inner.last_at?);
        if last_at.elapsed() < debounce && first_at.elapsed() < max_wait {
            // 窗口还没静默：短暂睡眠让出锁（回调随时可以插入），下一轮再判断。
            let wait = debounce.saturating_sub(last_at.elapsed()).min(poll);
            drop(
                self.cond
                    .wait_timeout(inner, wait)
                    .unwrap_or_else(|e| e.into_inner()),
            );
            return None;
        }
        inner.first_at = None;
        inner.last_at = None;
        if std::mem::take(&mut inner.overflow) {
            return Some(Batch::Rescan);
        }
        Some(Batch::Paths(std::mem::take(&mut inner.paths)))
    }
}

/// Python `WatchHandle`。
pub struct WatchHandle {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl WatchHandle {
    pub fn new(root: &Path, callback: ChangeCallback, debounce_ms: u64) -> ClientResult<Self> {
        Self::with_excluded(root, callback, debounce_ms, Vec::new())
    }

    /// 与 [`WatchHandle::new`] 相同，另外忽略 `excluded` 里的路径（解析后的绝对路径，精确匹配）；
    /// 用于状态库放在工作区内时排除状态库及其 `-wal`/`-shm`/`-journal`，避免「同步写库 → 触发监听 → 再同步」的循环。
    pub fn with_excluded(
        root: &Path,
        callback: ChangeCallback,
        debounce_ms: u64,
        excluded: Vec<PathBuf>,
    ) -> ClientResult<Self> {
        Self::with_limit(
            root,
            callback,
            debounce_ms,
            excluded,
            DEFAULT_MAX_PENDING_PATHS,
        )
    }

    /// 与 [`WatchHandle::with_excluded`] 相同，另外指定一个防抖窗口内最多合并多少个不同路径（超出即「需全量重扫」）。
    pub fn with_limit(
        root: &Path,
        callback: ChangeCallback,
        debounce_ms: u64,
        excluded: Vec<PathBuf>,
        max_pending: usize,
    ) -> ClientResult<Self> {
        let pending = Arc::new(PendingEvents::new(max_pending));
        let sink = Arc::clone(&pending);
        // Windows 上调用方传入的根若经 canonicalize 会带 `\\?\` 前缀，事件路径随之带前缀；排除名单则来自
        // `resolve_path`（已去前缀）。两边统一去前缀后再精确比较，否则状态库排除失效、同步自触发循环。
        let filter_excluded: Vec<PathBuf> = excluded.into_iter().map(strip_verbatim).collect();
        let mut watcher = RecommendedWatcher::new(
            move |result: notify::Result<notify::Event>| {
                // 回调只做廉价过滤并按路径合并进有界集合：不阻塞（锁只在极短的临界区内持有）、不排无界队列。
                // 监听过程中的瞬时错误（例如目录被删除）不终止监听。
                let Ok(event) = result else {
                    return;
                };
                if matches!(event.kind, EventKind::Access(_)) {
                    return;
                }
                // 内核/notify 报告事件丢失（如 inotify 队列溢出）：只能全量重扫。
                let rescan = event.need_rescan();
                let relevant = event
                    .paths
                    .into_iter()
                    .filter(|path| {
                        is_relevant(path) && !filter_excluded.contains(&strip_verbatim(path.clone()))
                    });
                sink.push(relevant, rescan);
            },
            notify::Config::default(),
        )
        .map_err(|error| ClientError::State(format!("cannot create file watcher: {error}")))?;
        watcher
            .watch(root, RecursiveMode::Recursive)
            .map_err(|error| {
                ClientError::State(format!("cannot watch {}: {error}", root.display()))
            })?;

        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);
        let debounce = Duration::from_millis(debounce_ms);
        let max_wait = debounce * 10;
        let thread = std::thread::Builder::new()
            .name("oce-client-watcher".to_string())
            .spawn(move || {
                // watcher 必须与线程同生命周期，否则一离开作用域就停止监听。
                let _watcher = watcher;
                loop {
                    if stop_flag.load(Ordering::SeqCst) {
                        return;
                    }
                    let Some(batch) = pending.wait_batch(POLL_INTERVAL, debounce, max_wait) else {
                        continue;
                    };
                    if stop_flag.load(Ordering::SeqCst) {
                        return;
                    }
                    let batch = match batch {
                        Batch::Paths(paths) => ChangeBatch {
                            paths,
                            rescan: false,
                        },
                        Batch::Rescan => ChangeBatch {
                            paths: HashSet::new(),
                            rescan: true,
                        },
                    };
                    // 回调里的 panic 不应该让监听线程悄悄死掉。
                    let _ = catch_unwind(AssertUnwindSafe(|| callback(batch)));
                }
            })
            .map_err(ClientError::Io)?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }

    /// 监听线程是否已经结束（被停止，或事件通道断开）。
    pub fn is_finished(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    /// Python `join(timeout)`：`None` 表示一直等到监听线程结束；超时后返回（线程仍在运行）。
    pub fn join(&mut self, timeout: Option<Duration>) {
        let Some(handle) = self.thread.take() else {
            return;
        };
        match timeout {
            None => {
                let _ = handle.join();
            }
            Some(limit) => {
                let deadline = Instant::now() + limit;
                while !handle.is_finished() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
                if handle.is_finished() {
                    let _ = handle.join();
                } else {
                    self.thread = Some(handle);
                }
            }
        }
    }
}

impl Drop for WatchHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn paths(range: std::ops::Range<usize>) -> Vec<PathBuf> {
        range
            .map(|i| PathBuf::from(format!("/w/dir/file-{i}.rs")))
            .collect()
    }

    fn take(pending: &PendingEvents) -> Batch {
        pending
            .wait_batch(
                Duration::from_millis(1),
                Duration::ZERO,
                Duration::from_millis(1),
            )
            .expect("应当有可取走的批次")
    }

    #[test]
    fn duplicate_event_storm_stays_merged() {
        let pending = PendingEvents::new(1000);
        for _ in 0..200 {
            pending.push(paths(0..500), false);
        }
        assert_eq!(pending.lock().paths.len(), 500);
        match take(&pending) {
            Batch::Paths(set) => assert_eq!(set.len(), 500),
            Batch::Rescan => panic!("不应溢出"),
        }
    }

    #[test]
    fn distinct_path_storm_overflows_without_growing() {
        let pending = PendingEvents::new(1000);
        for chunk in 0..100 {
            pending.push(paths(chunk * 1000..(chunk + 1) * 1000), false);
            assert!(pending.lock().paths.len() <= 1000);
        }
        // 溢出后不再保留任何路径，仍保证被唤醒并交付全量重扫。
        assert!(pending.lock().paths.is_empty());
        assert!(pending.lock().overflow);
        assert!(matches!(take(&pending), Batch::Rescan));
        // 交付后恢复正常记录。
        pending.push(paths(0..3), false);
        assert!(matches!(take(&pending), Batch::Paths(set) if set.len() == 3));
    }

    #[test]
    fn rescan_flag_forces_overflow() {
        let pending = PendingEvents::new(1000);
        pending.push(paths(0..3), false);
        pending.push(Vec::new(), true);
        assert!(matches!(take(&pending), Batch::Rescan));
    }

    #[test]
    fn real_watcher_overflow_delivers_rescan_marker() {
        let dir = tempfile::tempdir().unwrap();
        let root = crate::util::resolve_path(dir.path());
        let seen: Arc<Mutex<Vec<ChangeBatch>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        let mut handle = WatchHandle::with_limit(
            &root,
            Box::new(move |batch| sink.lock().unwrap().push(batch)),
            50,
            Vec::new(),
            10,
        )
        .unwrap();
        for i in 0..200 {
            std::fs::write(root.join(format!("f{i}.txt")), "x").unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if seen.lock().unwrap().iter().any(|batch| batch.rescan) {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        handle.stop();
        handle.join(Some(Duration::from_secs(2)));
        let seen = seen.lock().unwrap();
        assert!(
            seen.iter()
                .any(|batch| batch.rescan && batch.paths.is_empty()),
            "{seen:?}"
        );
        assert!(seen.iter().all(|batch| batch.paths.len() <= 10), "{seen:?}");
    }

    #[test]
    fn internal_directories_are_not_relevant() {
        assert!(!is_relevant(Path::new("/w/.git/index")));
        assert!(!is_relevant(Path::new("/w/.oce-client/state.sqlite3")));
        assert!(is_relevant(Path::new("/w/src/main.rs")));
    }

    #[test]
    fn excluded_paths_do_not_trigger_callback() {
        let dir = tempfile::tempdir().unwrap();
        let root = crate::util::resolve_path(dir.path());
        let seen: Arc<Mutex<HashSet<PathBuf>>> = Arc::new(Mutex::new(HashSet::new()));
        let sink = Arc::clone(&seen);
        let mut handle = WatchHandle::with_excluded(
            &root,
            Box::new(move |batch| sink.lock().unwrap().extend(batch.paths)),
            50,
            crate::util::state_file_paths(&root.join("state.sqlite3")),
        )
        .unwrap();
        std::fs::write(root.join("state.sqlite3"), "x").unwrap();
        std::fs::write(root.join("state.sqlite3-wal"), "x").unwrap();
        std::fs::write(root.join("state.sqlite3-journal"), "x").unwrap();
        std::fs::write(root.join("a.txt"), "x").unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if seen.lock().unwrap().iter().any(|p| p.ends_with("a.txt")) {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        // 再多等一个防抖窗口，确认被排除的路径不会晚到。
        std::thread::sleep(Duration::from_millis(200));
        handle.stop();
        handle.join(Some(Duration::from_secs(2)));
        let seen = seen.lock().unwrap();
        assert!(seen.iter().any(|p| p.ends_with("a.txt")), "{seen:?}");
        assert!(
            !seen
                .iter()
                .any(|p| p.to_string_lossy().contains("state.sqlite3")),
            "{seen:?}"
        );
    }

    #[test]
    fn reports_batched_changes_and_stops() {
        let dir = tempfile::tempdir().unwrap();
        let root = crate::util::resolve_path(dir.path());
        let seen: Arc<Mutex<HashSet<PathBuf>>> = Arc::new(Mutex::new(HashSet::new()));
        let sink = Arc::clone(&seen);
        let mut handle = WatchHandle::new(
            &root,
            Box::new(move |batch| sink.lock().unwrap().extend(batch.paths)),
            50,
        )
        .unwrap();
        std::fs::create_dir_all(root.join(".git")).unwrap();
        std::fs::write(root.join(".git/ignored"), "x").unwrap();
        std::fs::write(root.join("a.txt"), "x").unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if seen.lock().unwrap().iter().any(|p| p.ends_with("a.txt")) {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        handle.stop();
        handle.join(Some(Duration::from_secs(2)));
        let seen = seen.lock().unwrap();
        assert!(seen.iter().any(|p| p.ends_with("a.txt")), "{seen:?}");
        assert!(
            !seen
                .iter()
                .any(|p| p.components().any(|c| c.as_os_str() == ".git"))
        );
    }
}
