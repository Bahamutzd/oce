//! 对应 Python `watcher.py`：后台线程监听工作区，按防抖窗口批量回调变更路径
//! （忽略 `.git`、`.oce-client` 内部目录）。
//!
//! 防抖：收到第一个事件后持续收集，直到 `debounce_ms` 内没有新事件才一次性回调（连续写入时最长等 10 个窗口）。

use std::collections::HashSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};

use crate::error::{ClientError, ClientResult};

/// 变更回调：参数为一个防抖窗口内的绝对路径集合。
pub type ChangeCallback = Box<dyn Fn(HashSet<PathBuf>) + Send + Sync + 'static>;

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
        let (tx, rx) = channel();
        let mut watcher = RecommendedWatcher::new(
            move |result| {
                // 接收端关闭后（监听已停止）发送失败是正常的。
                let _ = tx.send(result);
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
                let mut pending: HashSet<PathBuf> = HashSet::new();
                let mut first_at = Instant::now();
                let mut last_at = Instant::now();
                loop {
                    if stop_flag.load(Ordering::SeqCst) {
                        return;
                    }
                    match rx.recv_timeout(POLL_INTERVAL) {
                        Ok(Ok(event)) => {
                            if matches!(event.kind, EventKind::Access(_)) {
                                continue;
                            }
                            let relevant: Vec<PathBuf> = event
                                .paths
                                .into_iter()
                                .filter(|path| is_relevant(path) && !excluded.contains(path))
                                .collect();
                            if !relevant.is_empty() {
                                if pending.is_empty() {
                                    first_at = Instant::now();
                                }
                                last_at = Instant::now();
                                pending.extend(relevant);
                            }
                        }
                        // 监听过程中的瞬时错误（例如目录被删除）不终止监听。
                        Ok(Err(_)) | Err(RecvTimeoutError::Timeout) => {}
                        Err(RecvTimeoutError::Disconnected) => return,
                    }
                    if pending.is_empty() {
                        continue;
                    }
                    if last_at.elapsed() >= debounce || first_at.elapsed() >= max_wait {
                        let batch = std::mem::take(&mut pending);
                        if stop_flag.load(Ordering::SeqCst) {
                            return;
                        }
                        // 回调里的 panic 不应该让监听线程悄悄死掉。
                        let _ = catch_unwind(AssertUnwindSafe(|| callback(batch)));
                    }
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

    #[test]
    fn internal_directories_are_not_relevant() {
        assert!(!is_relevant(Path::new("/w/.git/index")));
        assert!(!is_relevant(Path::new("/w/.oce-client/state.sqlite3")));
        assert!(is_relevant(Path::new("/w/src/main.rs")));
    }

    #[test]
    fn excluded_paths_do_not_trigger_callback() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let seen: Arc<Mutex<HashSet<PathBuf>>> = Arc::new(Mutex::new(HashSet::new()));
        let sink = Arc::clone(&seen);
        let mut handle = WatchHandle::with_excluded(
            &root,
            Box::new(move |paths| sink.lock().unwrap().extend(paths)),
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
        let root = dir.path().canonicalize().unwrap();
        let seen: Arc<Mutex<HashSet<PathBuf>>> = Arc::new(Mutex::new(HashSet::new()));
        let sink = Arc::clone(&seen);
        let mut handle = WatchHandle::new(
            &root,
            Box::new(move |paths| sink.lock().unwrap().extend(paths)),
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
