//! 分配器维护。
//!
//! glibc malloc 不会主动把已释放的内存还给操作系统：建完大仓库索引后，各线程 arena 里会留下几百 MB
//! 已释放但仍计入 RSS 的空闲块（openidea 7432 文件：建完 822 MB，`malloc_trim(0)` 后约 595 MB，重启加载后 453 MB）。
//! 这里提供一个后台任务：建索引等大批量分配之后（[`note_heap_churn`]），按固定间隔调用一次 `malloc_trim(0)`。
//!
//! 只在 Linux + glibc 下生效；其它平台（macOS、Windows、musl）全部是空操作。
//! 间隔由环境变量 `OCE_MALLOC_TRIM_INTERVAL_SECS` 控制（默认 10 秒，0 关闭）。
//!
//! 另提供 [`limit_arenas`]（相当于 `MALLOC_ARENA_MAX`）：给客户端这类长驻、以 I/O 为主的进程限制 arena 数量。
//! 服务端实测限制 arena 没有收益（并发分配多），不使用。

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// 当前平台是否支持把空闲堆内存还给操作系统（Linux + glibc）。
pub const SUPPORTED: bool = cfg!(all(target_os = "linux", target_env = "gnu"));

/// 默认检查间隔。
pub const DEFAULT_TRIM_INTERVAL: Duration = Duration::from_secs(10);

/// 自上次整理以来是否发生过大批量分配/释放。
static CHURN: AtomicBool = AtomicBool::new(false);
/// 已执行的整理次数（观测与测试用）。
static TRIMS: AtomicU64 = AtomicU64::new(0);

/// 标记刚发生过大批量分配/释放（例如建索引的一批完成后）；成本只是一次原子写。
pub fn note_heap_churn() {
    CHURN.store(true, Ordering::Relaxed);
}

/// 已执行的整理次数。
pub fn trim_count() -> u64 {
    TRIMS.load(Ordering::Relaxed)
}

/// 立即把空闲堆内存还给操作系统，返回是否真的释放了内存；不支持的平台恒为 `false`。
/// 会遍历所有 arena，大堆上可能耗时数毫秒到数十毫秒，异步上下文里请放进阻塞线程池调用。
pub fn trim_now() -> bool {
    TRIMS.fetch_add(1, Ordering::Relaxed);
    imp::trim()
}

/// 限制 glibc malloc 的 arena 数量（效果同环境变量 `MALLOC_ARENA_MAX`），返回是否实际设置。
///
/// glibc 默认给每个并发分配的线程配 arena（上限 8×核数），各 arena 的空闲块互不复用，线程多而短命时
/// 匿名内存只增不减。客户端 MCP 进程实测 `MALLOC_ARENA_MAX=2`：静置匿名内存 25→17 MB、连续检索后 RSS 50→30 MB、
/// 并发工具调用风暴峰值 74→33 MB，检索延迟无变化。
///
/// 必须在进程启动最早、创建任何线程之前调用（之后新建的 arena 才受限）。用户已设置环境变量
/// `MALLOC_ARENA_MAX` 时尊重用户设置、不覆盖；`max` 为 0 或不支持的平台不做任何事。
pub fn limit_arenas(max: usize) -> bool {
    if !SUPPORTED || max == 0 || std::env::var_os("MALLOC_ARENA_MAX").is_some() {
        return false;
    }
    imp::set_arena_max(max)
}

/// 从 `OCE_MALLOC_TRIM_INTERVAL_SECS` 读取检查间隔：缺省或无法解析时用 [`DEFAULT_TRIM_INTERVAL`]，0 表示关闭。
pub fn trim_interval_from_env() -> Duration {
    std::env::var("OCE_MALLOC_TRIM_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map_or(DEFAULT_TRIM_INTERVAL, Duration::from_secs)
}

/// 启动后台整理任务：每隔 `interval` 检查一次，期间调用过 [`note_heap_churn`] 才整理（在阻塞线程池里执行）。
/// 不支持的平台或 `interval` 为 0 时不启动，返回 `None`。必须在 tokio 运行时内调用。
pub fn spawn_trimmer(interval: Duration) -> Option<tokio::task::JoinHandle<()>> {
    if !SUPPORTED || interval.is_zero() {
        return None;
    }
    Some(tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await; // 第一次立即返回，跳过。
        loop {
            ticker.tick().await;
            if !CHURN.swap(false, Ordering::Relaxed) {
                continue;
            }
            match tokio::task::spawn_blocking(trim_now).await {
                Ok(released) => tracing::debug!(released, "malloc_trim 完成"),
                Err(error) => tracing::warn!(%error, "malloc_trim 任务失败"),
            }
        }
    }))
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod imp {
    pub(crate) fn trim() -> bool {
        // SAFETY: `malloc_trim` 是 glibc 的线程安全函数，只整理分配器内部的空闲块（释放顶部空闲区并对
        // 空闲整页做 MADV_DONTNEED），不会移动或释放任何仍在使用的内存；参数 0 表示不在堆顶保留额外空间。
        #[allow(unsafe_code)]
        let released = unsafe { libc::malloc_trim(0) };
        released != 0
    }

    pub(crate) fn set_arena_max(max: usize) -> bool {
        let Ok(value) = libc::c_int::try_from(max) else {
            return false;
        };
        // SAFETY: `mallopt` 是 glibc 的线程安全参数设置函数；`M_ARENA_MAX` 只限制之后新建 arena 的数量上限，
        // 不移动、不释放任何已分配的内存。调用方保证在创建其它线程之前调用。
        #[allow(unsafe_code)]
        let ok = unsafe { libc::mallopt(libc::M_ARENA_MAX, value) };
        ok == 1
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
mod imp {
    pub(crate) fn trim() -> bool {
        false
    }

    pub(crate) fn set_arena_max(_max: usize) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_now_is_safe_to_call_repeatedly() {
        // 先制造一些已释放的大块，确保 glibc 下有东西可还。
        let blocks: Vec<Vec<u8>> = (0..64).map(|i| vec![i as u8; 256 * 1024]).collect();
        drop(blocks);
        let before = trim_count();
        trim_now();
        trim_now();
        // 计数是进程级全局的：并行运行的后台整理测试也可能计入，所以只要求至少增加 2。
        assert!(trim_count() >= before + 2);
    }

    #[test]
    fn limit_arenas_is_noop_for_zero_and_safe_to_call() {
        assert!(!limit_arenas(0));
        // 测试进程里线程早已存在，这里只验证调用安全、在支持的平台上返回设置结果（用户设置了环境变量时为 false）。
        let applied = limit_arenas(2);
        if !SUPPORTED {
            assert!(!applied);
        }
    }

    #[test]
    fn zero_interval_disables_trimmer() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async { assert!(spawn_trimmer(Duration::ZERO).is_none()) });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn trims_only_after_churn() {
        let handle = spawn_trimmer(Duration::from_millis(20));
        if !SUPPORTED {
            assert!(handle.is_none(), "不支持的平台不应启动后台任务");
            return;
        }
        let handle = handle.expect("支持的平台应启动后台任务");
        // 计数是进程级全局的，并行测试里的 trim_now 也会让它增加；只有后台任务会取走标记，
        // 所以以「标记被取走」作为后台任务已动作的依据。
        let before = trim_count();
        note_heap_churn();
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            if !CHURN.load(Ordering::Relaxed) && trim_count() > before {
                break;
            }
        }
        assert!(
            !CHURN.load(Ordering::Relaxed),
            "标记后应在若干个间隔内被后台任务取走"
        );
        assert!(trim_count() > before, "取走标记后应整理一次");
        handle.abort();
    }
}
