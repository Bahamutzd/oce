//! 资源采样器（对应 Python `resource_sampler.py`，psutil 换成 sysinfo）。

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use oce_core::metrics::{MetricsSink, ResourceSampleRecord};
use sysinfo::{Disks, Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// 递归累加目录内文件字节数；读不到的条目跳过。
fn dir_size(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0;
    for entry in entries.flatten() {
        // 用 symlink_metadata 避免跟随符号链接造成重复统计或环。
        let Ok(meta) = std::fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if meta.is_dir() {
            total += dir_size(&entry.path());
        } else if meta.is_file() {
            total += meta.len();
        }
    }
    total
}

pub struct ResourceSampler {
    sink: Arc<dyn MetricsSink>,
    interval: Duration,
    /// 个人模式才传 Some：只有那时数据目录才归本进程管，才统计其体积。
    data_dir: Option<PathBuf>,
    system: Arc<Mutex<System>>,
    shutdown_signal: Notify,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ResourceSampler {
    pub fn new(
        sink: Arc<dyn MetricsSink>,
        interval_seconds: f64,
        data_dir: Option<PathBuf>,
    ) -> Arc<Self> {
        let mut system = System::new();
        // 预热 CPU 基线：sysinfo 需要两次刷新才能算出占用率。
        system.refresh_memory();
        let _ = refresh_self(&mut system);
        Arc::new(Self {
            sink,
            interval: Duration::from_secs_f64(interval_seconds.max(0.01)),
            data_dir,
            system: Arc::new(Mutex::new(system)),
            shutdown_signal: Notify::new(),
            task: Mutex::new(None),
        })
    }

    pub fn start(self: &Arc<Self>) {
        let Ok(mut task) = self.task.lock() else {
            return;
        };
        if task.is_some() {
            return;
        }
        let this = Arc::clone(self);
        *task = Some(tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = tokio::time::sleep(this.interval) => {}
                    () = this.shutdown_signal.notified() => return,
                }
                match this.sample().await {
                    Some(record) => this.sink.record_resource_sample(record),
                    None => tracing::warn!("资源采样失败"),
                }
            }
        }));
    }

    pub async fn shutdown(&self) {
        let handle = self.task.lock().ok().and_then(|mut t| t.take());
        if let Some(handle) = handle {
            self.shutdown_signal.notify_one();
            let _ = handle.await;
        }
    }

    /// 采一次样；目录遍历与系统调用都在 blocking 线程里做。
    pub async fn sample(&self) -> Option<ResourceSampleRecord> {
        let system = Arc::clone(&self.system);
        let data_dir = self.data_dir.clone();
        tokio::task::spawn_blocking(move || collect(&system, data_dir.as_deref()))
            .await
            .ok()
            .flatten()
    }
}

fn refresh_self(system: &mut System) -> Option<Pid> {
    let pid = sysinfo::get_current_pid().ok()?;
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_cpu().with_memory(),
    );
    Some(pid)
}

fn collect(system: &Mutex<System>, data_dir: Option<&Path>) -> Option<ResourceSampleRecord> {
    let (rss, cpu, total_mem) = {
        let mut system = system.lock().ok()?;
        system.refresh_memory();
        let pid = refresh_self(&mut system)?;
        let process = system.process(pid)?;
        (
            process.memory(),
            f64::from(process.cpu_usage()),
            system.total_memory(),
        )
    };
    let mem_percent = if total_mem > 0 {
        rss as f64 / total_mem as f64 * 100.0
    } else {
        0.0
    };

    let target = data_dir
        .map(Path::to_path_buf)
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("/"));
    let target = std::fs::canonicalize(&target).unwrap_or(target);
    let disks = Disks::new_with_refreshed_list();
    // 数据目录所在磁盘 = 挂载点是其前缀且最长的那个。
    let disk = disks
        .list()
        .iter()
        .filter(|d| target.starts_with(d.mount_point()))
        .max_by_key(|d| d.mount_point().as_os_str().len());
    let (free, total) = disk
        .map(|d| (d.available_space(), d.total_space()))
        .unwrap_or((0, 0));

    let data_bytes = data_dir.map(dir_size).unwrap_or(0);
    Some(ResourceSampleRecord {
        disk_data_bytes: i64::try_from(data_bytes).unwrap_or(i64::MAX),
        disk_free_bytes: i64::try_from(free).unwrap_or(i64::MAX),
        disk_total_bytes: i64::try_from(total).unwrap_or(i64::MAX),
        mem_rss_bytes: i64::try_from(rss).unwrap_or(i64::MAX),
        mem_percent,
        cpu_percent: cpu,
        ts: Utc::now(),
    })
}
