//! 分配器维护。
//!
//! glibc malloc 不会主动把已释放的内存还给操作系统：建完大仓库索引后，各线程 arena 里会留下几百 MB
//! 已释放但仍计入 RSS 的空闲块（openidea 7432 文件：建完 822 MB，`malloc_trim(0)` 后约 595 MB，重启加载后 453 MB）。
//! 这里提供一个后台任务（[`spawn_trimmer`]），有两种触发：
//! - [`note_heap_churn`]：只打标记，后台任务每个检查间隔看一次，有标记才 `malloc_trim(0)`（建索引的每一批之后）；
//! - [`request_trim`]：「请尽快整理一次」，唤醒后台任务，合并约 1 秒内的请求后整理（大批量上传处理完、
//!   启动加载完等阶段性大分配结束时）。两次整理之间至少隔一个检查间隔，所以整理频率上限与只用标记时相同。
//!
//! 只在 Linux + glibc 下生效；其它平台（macOS、Windows、musl）全部是空操作。
//! 间隔由环境变量 `OCE_MALLOC_TRIM_INTERVAL_SECS` 控制（默认 10 秒，0 关闭）。
//!
//! 另提供 [`limit_arenas`]（相当于 `MALLOC_ARENA_MAX`）：给客户端这类长驻、以 I/O 为主的进程限制 arena 数量。
//! 服务端实测限制 arena 没有收益（并发分配多），不使用。
//!
//! SQLite 连接缓存的空闲释放节奏也在这里统一配置（[`sqlite_idle_release`]，元数据库与向量库共用；
//! 装配层按配置 `OCE_SQLITE_IDLE_RELEASE_SECS` 调用 [`set_sqlite_idle_release`] 设定）。
//!
//! 内存账本（存储报表用，见 [`heap_stats`]、[`sqlite_memory`]、[`process_memory`]）：把进程匿名内存拆成
//! 「分配器仍持有的活对象 / 已释放未归还的空闲块 / 单独 mmap 的大块」与「SQLite 自身持有的内存」，
//! 与向量索引的分项估算一起对账，找出 RSS 里说不清来源的部分。

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

/// 当前平台是否支持把空闲堆内存还给操作系统（Linux + glibc）。
pub const SUPPORTED: bool = cfg!(all(target_os = "linux", target_env = "gnu"));

/// 默认检查间隔。
pub const DEFAULT_TRIM_INTERVAL: Duration = Duration::from_secs(10);

/// [`request_trim`] 到达后先等这么久再整理：一个阶段的释放常分几步完成（处理函数返回后响应体、请求体才释放，
/// 并发的另一批也可能马上收尾），等一小会儿把它们并成一次整理。
const REQUEST_SETTLE: Duration = Duration::from_secs(1);

/// 后台整理任务的触发信号。全局只有一份（[`SIGNAL`]），测试可以另建实例驱动独立的整理循环。
struct TrimSignal {
    /// 自上次整理以来是否发生过大批量分配/释放（[`note_heap_churn`]）。
    churn: AtomicBool,
    /// 是否有未处理的「尽快整理」请求（[`request_trim`]）。
    requested: AtomicBool,
    /// 收到过的「尽快整理」请求数（观测用）。
    requests: AtomicU64,
    /// 唤醒后台任务；`notify_one` 在没有等待者时保留一个许可，请求不会丢。
    wake: Notify,
}

impl TrimSignal {
    const fn new() -> Self {
        Self {
            churn: AtomicBool::new(false),
            requested: AtomicBool::new(false),
            requests: AtomicU64::new(0),
            wake: Notify::const_new(),
        }
    }

    fn request(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.requested.store(true, Ordering::Release);
        self.wake.notify_one();
    }
}

static SIGNAL: TrimSignal = TrimSignal::new();
/// 已执行的整理次数（观测与测试用）。
static TRIMS: AtomicU64 = AtomicU64::new(0);

/// 标记刚发生过大批量分配/释放（例如建索引的一批完成后）；成本只是一次原子写。
pub fn note_heap_churn() {
    SIGNAL.churn.store(true, Ordering::Relaxed);
}

/// 请求后台任务尽快整理一次（阶段性的大分配刚结束时调用，例如大批量上传处理完、启动加载完）。
///
/// 只是置位并唤醒，成本是一次原子写加一次唤醒，可以在请求处理路径上随手调用。防抖由后台任务负责：
/// 先等约 1 秒合并同一阶段的多次请求，且与上一次整理至少隔一个检查间隔（期间的请求并入下一次，不会丢）。
/// 后台任务没有启动（不支持的平台、间隔为 0）时什么也不做。
pub fn request_trim() {
    SIGNAL.request();
}

/// 已收到的「尽快整理」请求数（含被合并的）。
pub fn trim_request_count() -> u64 {
    SIGNAL.requests.load(Ordering::Relaxed)
}

/// 作用域结束时（正常返回、`?` 提前返回或请求被取消而丢弃 future）调用一次 [`request_trim`]。
#[must_use = "守卫被丢弃时才发出整理请求，请绑定到变量上"]
#[derive(Debug, Default)]
pub struct TrimOnDrop(());

impl TrimOnDrop {
    pub fn new() -> Self {
        Self(())
    }
}

impl Drop for TrimOnDrop {
    fn drop(&mut self) {
        request_trim();
    }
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

/// 后台整理的节奏。
#[derive(Debug, Clone, Copy)]
struct TrimPolicy {
    /// 检查 [`note_heap_churn`] 标记的间隔。
    interval: Duration,
    /// 「尽快整理」请求的合并等待。
    settle: Duration,
    /// 因请求而整理时，与上一次整理的最小间隔。
    min_gap: Duration,
}

/// 启动后台整理任务（整理在阻塞线程池里执行）：
/// - 每隔 `interval` 检查一次，期间调用过 [`note_heap_churn`] 才整理；
/// - 收到 [`request_trim`] 时立即醒来，合并约 1 秒内的请求后整理，但与上一次整理至少隔 `interval`
///   （不足时推迟到满 `interval`，期间的请求并入这一次）；每次整理后检查节拍重新计时。
///
/// 两种触发合起来，整理频率上限仍是每 `interval` 一次。不支持的平台或 `interval` 为 0 时不启动，返回 `None`。
/// 必须在 tokio 运行时内调用。
pub fn spawn_trimmer(interval: Duration) -> Option<tokio::task::JoinHandle<()>> {
    if !SUPPORTED || interval.is_zero() {
        return None;
    }
    let policy = TrimPolicy {
        interval,
        settle: REQUEST_SETTLE.min(interval),
        min_gap: interval,
    };
    Some(tokio::spawn(trim_loop(&SIGNAL, policy, trim_now)))
}

async fn trim_loop<F>(signal: &'static TrimSignal, policy: TrimPolicy, trim: F)
where
    F: Fn() -> bool + Clone + Send + 'static,
{
    let mut ticker = tokio::time::interval(policy.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await; // 第一次立即返回，跳过。
    let mut last: Option<Instant> = None;
    loop {
        let notified = tokio::select! {
            _ = ticker.tick() => false,
            () = signal.wake.notified() => true,
        };
        if signal.requested.swap(false, Ordering::AcqRel) {
            // 防抖：先等合并窗口；等待期间新到的请求都并入这一次。
            tokio::time::sleep(policy.settle).await;
        } else if notified || !signal.churn.load(Ordering::Acquire) {
            // 被通知唤醒却没有未处理的请求：那是已并入上一次整理的请求留下的许可（`notify_one` 在没有等待者时
            // 保留一个），不是新请求。标记（若有）照常留给检查节拍，不在这里立即整理。
            continue;
        }
        // 所有真正执行整理的路径统一补足与上次整理的最小间隔（节拍在每次整理后重置，本来就满足；
        // 请求路径在这里推迟），等待期间新到的请求同样并入这一次。
        if let Some(gap) = last.map(|t| t.elapsed())
            && gap < policy.min_gap
        {
            tokio::time::sleep(policy.min_gap - gap).await;
        }
        signal.requested.store(false, Ordering::Release);
        // 这次整理同时覆盖了标记（若有）。
        signal.churn.store(false, Ordering::Release);
        match tokio::task::spawn_blocking(trim.clone()).await {
            Ok(released) => tracing::debug!(released, "malloc_trim 完成"),
            Err(error) => tracing::warn!(%error, "malloc_trim 任务失败"),
        }
        last = Some(Instant::now());
        // 节拍从这次整理之后重新计时：标记触发的下一次整理至少再隔一个间隔。
        ticker.reset();
    }
}

// ------------------------------------------------------------------ SQLite 空闲释放节奏

/// SQLite 连接缓存空闲释放的默认静默时长。
pub const DEFAULT_SQLITE_IDLE_RELEASE: Duration = Duration::from_secs(30);

/// [`set_sqlite_idle_release`] 设定的值（毫秒）：`u64::MAX` 表示未设定（用默认值），0 表示关闭。
static SQLITE_IDLE_RELEASE_MS: AtomicU64 = AtomicU64::new(u64::MAX);

/// 元数据库与向量库在写入/回读静默多久之后释放 SQLite 连接缓存（页缓存归还、空闲回读连接收缩）；`None` 表示关闭。
/// 只在静默之后做一次，热查询期间不动；释放后第一次查询要从 OS 页缓存重新读入用到的页（每页微秒级）。
///
/// 进程级配置：服务装配层在打开存储之前按配置 `OCE_SQLITE_IDLE_RELEASE_SECS`（默认 30，0 关闭）调用
/// [`set_sqlite_idle_release`]；没有设定时用 [`DEFAULT_SQLITE_IDLE_RELEASE`]。这里不读进程环境变量：
/// 这个值可能写在个人模式 `.env` 或 `--env-file` 里，只有配置加载器看得到。
pub fn sqlite_idle_release() -> Option<Duration> {
    let ms = SQLITE_IDLE_RELEASE_MS.load(Ordering::Relaxed);
    let period = if ms == u64::MAX {
        DEFAULT_SQLITE_IDLE_RELEASE
    } else {
        Duration::from_millis(ms)
    };
    (!period.is_zero()).then_some(period)
}

/// 设定 [`sqlite_idle_release`]（`None` 关闭）：服务装配层在打开存储之前调用，测试与基准也用它调短周期。
/// 进程级，只影响之后启动的释放任务。
pub fn set_sqlite_idle_release(period: Option<Duration>) {
    let ms = period.map_or(0, |p| {
        u64::try_from(p.as_millis())
            .unwrap_or(u64::MAX - 1)
            .min(u64::MAX - 1)
    });
    SQLITE_IDLE_RELEASE_MS.store(ms, Ordering::Relaxed);
}

// ------------------------------------------------------------------ 内存账本

/// glibc 分配器统计（`mallinfo2`，汇总全部 arena），单位字节。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HeapStats {
    /// 各 arena 经 brk/mmap 堆段向系统申请、仍未归还的总量（`arena`，不含单独 mmap 的大块）。
    pub arena_bytes: u64,
    /// 其中仍被活对象持有的部分（`uordblks`）。
    pub in_use_bytes: u64,
    /// 其中已释放、留在分配器里的空闲块（`fordblks`）；`malloc_trim` 只能把其中的整页还给系统，
    /// 被活对象夹住的碎片还不回去，所以它不等于 trim 能省下的量。
    pub free_bytes: u64,
    /// 单独 mmap 的大块（`hblkhd`）及其个数（`hblks`）：这类块释放时立即还给系统，不会滞留。
    pub mmap_bytes: u64,
    pub mmap_count: u64,
    /// 主堆顶可以直接截掉的空闲量（`keepcost`）。
    pub top_releasable_bytes: u64,
    /// 空闲块个数（`ordblks`）：碎片程度的粗略指标。
    pub free_chunks: u64,
}

/// 读取 glibc 分配器统计；非 Linux glibc 平台为 `None`。
///
/// `mallinfo2` 会依次锁住每个 arena 并遍历空闲链表，大堆上约毫秒级，只适合报表这类按需调用。
pub fn heap_stats() -> Option<HeapStats> {
    imp::heap_stats()
}

/// SQLite 自身分配器的进程级统计（字节）。
///
/// 计数是 SQLite 库级的全局量：sqlx（元数据库、向量库写连接）与 rusqlite（向量库加载/回读连接）链接的是
/// 同一份 libsqlite3-sys 静态库（Cargo 只允许一个 `links = "sqlite3"` 的包），所以覆盖进程里全部 SQLite 连接。
/// 页缓存、预编译语句、schema、lookaside 都经 `sqlite3_malloc` 计入；内存映射读的页不计入（那是文件映射）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SqliteMemory {
    /// 当前持有的字节（`sqlite3_memory_used`）。
    pub used_bytes: i64,
    /// 进程启动以来的高水位（`sqlite3_memory_highwater`，不重置）。
    pub highwater_bytes: i64,
    /// 其中页缓存走堆分配的部分（`SQLITE_STATUS_PAGECACHE_OVERFLOW`；未配置静态页缓存时就是页缓存本身，
    /// 但不含每条连接首次批量预分配的那一小批页）。
    pub page_cache_bytes: i64,
    /// 未释放的分配个数（`SQLITE_STATUS_MALLOC_COUNT`）。
    pub allocations: i64,
}

/// 读取 SQLite 进程级内存统计（任何平台可用；从未打开过连接时全为 0）。
pub fn sqlite_memory() -> SqliteMemory {
    sqlite::memory()
}

/// 进程内存分项（Linux `/proc/self/status`，字节）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProcessMemory {
    /// 常驻集（`VmRSS`）= 匿名 + 文件映射 + 共享内存。
    pub rss_bytes: u64,
    /// 匿名常驻（`RssAnon`）：堆、线程栈、SQLite 页缓存等都在这里。
    pub rss_anon_bytes: u64,
    /// 文件映射常驻（`RssFile`）：程序本身、共享库、向量库 mmap 读触碰过的页。
    pub rss_file_bytes: u64,
    pub rss_shmem_bytes: u64,
    /// 被换出到交换区的部分（`VmSwap`）。
    pub swap_bytes: u64,
    pub threads: u64,
}

/// 读取进程内存分项；非 Linux 平台或读取失败为 `None`。
pub fn process_memory() -> Option<ProcessMemory> {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .map(|text| parse_proc_status(&text))
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// 解析 `/proc/<pid>/status`：内存行形如 `VmRSS:\t  12345 kB`，`Threads:` 是个数。缺失的行记 0。
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_proc_status(text: &str) -> ProcessMemory {
    let mut out = ProcessMemory::default();
    for line in text.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let mut parts = value.split_whitespace();
        let Some(n) = parts.next().and_then(|v| v.parse::<u64>().ok()) else {
            continue;
        };
        let bytes = if parts.next() == Some("kB") {
            n.saturating_mul(1024)
        } else {
            n
        };
        match key {
            "VmRSS" => out.rss_bytes = bytes,
            "RssAnon" => out.rss_anon_bytes = bytes,
            "RssFile" => out.rss_file_bytes = bytes,
            "RssShmem" => out.rss_shmem_bytes = bytes,
            "VmSwap" => out.swap_bytes = bytes,
            "Threads" => out.threads = n,
            _ => {}
        }
    }
    out
}

mod sqlite {
    use libsqlite3_sys as ffi;

    fn status(op: std::os::raw::c_int) -> i64 {
        let (mut current, mut highwater) = (0i64, 0i64);
        // SAFETY: `sqlite3_status64` 只读取库内的全局统计并写入两个调用方提供的有效 i64 出参；
        // reset 参数为 0 不修改统计；SQLite 以 THREADSAFE=1 编译，统计读取自带互斥，任何线程可调用。
        #[allow(unsafe_code)]
        let rc = unsafe { ffi::sqlite3_status64(op, &mut current, &mut highwater, 0) };
        if rc == ffi::SQLITE_OK { current } else { 0 }
    }

    pub(crate) fn memory() -> super::SqliteMemory {
        // SAFETY: 两个函数都只读取全局内存统计（`sqlite3_memory_highwater(0)` 不重置高水位），无指针参数，
        // 线程安全，且在 SQLite 尚未初始化时也可调用（返回 0）。
        #[allow(unsafe_code)]
        let (used, highwater) =
            unsafe { (ffi::sqlite3_memory_used(), ffi::sqlite3_memory_highwater(0)) };
        super::SqliteMemory {
            used_bytes: used,
            highwater_bytes: highwater,
            page_cache_bytes: status(ffi::SQLITE_STATUS_PAGECACHE_OVERFLOW),
            allocations: status(ffi::SQLITE_STATUS_MALLOC_COUNT),
        }
    }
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

    pub(crate) fn heap_stats() -> Option<super::HeapStats> {
        // SAFETY: `mallinfo2`（glibc ≥ 2.33；Linux 发布包在 ubuntu-latest 上构建，本来就要求更新的 glibc）
        // 按值返回统计结构体，内部逐个加锁遍历 arena，只读不改任何分配状态，线程安全。
        #[allow(unsafe_code)]
        let info = unsafe { libc::mallinfo2() };
        let n = |v: usize| v as u64;
        Some(super::HeapStats {
            arena_bytes: n(info.arena),
            in_use_bytes: n(info.uordblks),
            free_bytes: n(info.fordblks),
            mmap_bytes: n(info.hblkhd),
            mmap_count: n(info.hblks),
            top_releasable_bytes: n(info.keepcost),
            free_chunks: n(info.ordblks),
        })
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

    pub(crate) fn heap_stats() -> Option<super::HeapStats> {
        None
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
            if !SIGNAL.churn.load(Ordering::Relaxed) && trim_count() > before {
                break;
            }
        }
        assert!(
            !SIGNAL.churn.load(Ordering::Relaxed),
            "标记后应在若干个间隔内被后台任务取走"
        );
        assert!(trim_count() > before, "取走标记后应整理一次");
        handle.abort();
    }

    /// 用独立的信号与计数驱动整理循环（不碰全局状态，和其它测试并行也互不干扰）。
    fn start_loop(
        signal: &'static TrimSignal,
        count: &'static AtomicU64,
        interval: Duration,
        settle: Duration,
        min_gap: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let policy = TrimPolicy {
            interval,
            settle,
            min_gap,
        };
        tokio::spawn(trim_loop(signal, policy, move || {
            count.fetch_add(1, Ordering::SeqCst);
            true
        }))
    }

    async fn wait_until(deadline: Duration, cond: impl Fn() -> bool) -> bool {
        let start = Instant::now();
        while start.elapsed() < deadline {
            if cond() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cond()
    }

    const HOUR: Duration = Duration::from_secs(3600);

    /// 请求在合并窗口后立即整理，不必等检查间隔（这里间隔是 1 小时）；紧接着的请求受最小间隔约束，不会马上再整理。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn request_trims_soon_without_waiting_for_interval() {
        static SIG: TrimSignal = TrimSignal::new();
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let handle = start_loop(&SIG, &COUNT, HOUR, Duration::from_millis(10), HOUR);
        SIG.request();
        assert!(
            wait_until(Duration::from_secs(5), || COUNT.load(Ordering::SeqCst) == 1).await,
            "请求后应很快整理一次"
        );
        for _ in 0..20 {
            SIG.request();
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(COUNT.load(Ordering::SeqCst), 1, "最小间隔内不应再整理");
        handle.abort();
    }

    /// 合并窗口内的一串请求只整理一次。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn burst_of_requests_coalesces_into_one_trim() {
        static SIG: TrimSignal = TrimSignal::new();
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let handle = start_loop(
            &SIG,
            &COUNT,
            HOUR,
            Duration::from_millis(300),
            Duration::from_millis(1),
        );
        for _ in 0..50 {
            SIG.request();
        }
        assert!(wait_until(Duration::from_secs(5), || COUNT.load(Ordering::SeqCst) >= 1).await);
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(COUNT.load(Ordering::SeqCst), 1);
        assert_eq!(SIG.requests.load(Ordering::SeqCst), 50);
        handle.abort();
    }

    /// 最小间隔内到达的请求被推迟到间隔满后再整理（不丢）。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn request_within_min_gap_is_deferred_not_dropped() {
        static SIG: TrimSignal = TrimSignal::new();
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let min_gap = Duration::from_millis(600);
        let handle = start_loop(&SIG, &COUNT, HOUR, Duration::from_millis(5), min_gap);
        SIG.request();
        assert!(wait_until(Duration::from_secs(5), || COUNT.load(Ordering::SeqCst) == 1).await);
        let first = Instant::now();
        SIG.request();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(COUNT.load(Ordering::SeqCst), 1, "间隔未满不整理");
        assert!(wait_until(Duration::from_secs(5), || COUNT.load(Ordering::SeqCst) == 2).await);
        assert!(first.elapsed() >= min_gap - Duration::from_millis(100));
        handle.abort();
    }

    /// 请求触发的整理同时清掉标记，且节拍重新计时：不会紧跟着再因标记整理一次。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn request_trim_also_covers_churn_mark() {
        static SIG: TrimSignal = TrimSignal::new();
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let interval = Duration::from_millis(500);
        let handle = start_loop(&SIG, &COUNT, interval, Duration::from_millis(5), interval);
        SIG.churn.store(true, Ordering::SeqCst);
        SIG.request();
        assert!(wait_until(Duration::from_secs(5), || COUNT.load(Ordering::SeqCst) == 1).await);
        assert!(!SIG.churn.load(Ordering::SeqCst));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(COUNT.load(Ordering::SeqCst), 1);
        // 之后再打标记：照常在后面的节拍整理。
        SIG.churn.store(true, Ordering::SeqCst);
        assert!(wait_until(Duration::from_secs(5), || COUNT.load(Ordering::SeqCst) == 2).await);
        handle.abort();
    }

    /// 合并窗口里第二次请求留下的通知许可在整理之后才被取走；整理期间又打了标记。这个过期许可不能绕过最小间隔
    /// 立即再整理一次（原先此时 `requested=false`、`churn=true`，直接整理）。标记仍保留，交给之后的检查节拍。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_wakeup_does_not_bypass_min_gap() {
        static SIG: TrimSignal = TrimSignal::new();
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let policy = TrimPolicy {
            interval: HOUR,
            settle: Duration::from_millis(300),
            min_gap: HOUR,
        };
        // 整理期间有一批建索引完成：打标记。
        let handle = tokio::spawn(trim_loop(&SIG, policy, || {
            COUNT.fetch_add(1, Ordering::SeqCst);
            SIG.churn.store(true, Ordering::SeqCst);
            true
        }));
        SIG.request();
        // 第二次请求落在合并窗口里：并入第一次整理，但留下一个通知许可。
        tokio::time::sleep(Duration::from_millis(100)).await;
        SIG.request();
        assert!(wait_until(Duration::from_secs(5), || COUNT.load(Ordering::SeqCst) == 1).await);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(COUNT.load(Ordering::SeqCst), 1, "最小间隔内不应再整理");
        assert!(SIG.churn.load(Ordering::SeqCst), "标记留给之后的检查节拍");
        handle.abort();
    }

    #[test]
    fn trim_on_drop_sends_one_request() {
        let before = trim_request_count();
        {
            let _guard = TrimOnDrop::new();
        }
        assert!(trim_request_count() > before);
    }

    /// 堆统计：支持的平台上各项自洽，且持有一块大分配时能看到它（在用或 mmap 大块里）。
    #[test]
    fn heap_stats_reflect_live_allocations() {
        assert_eq!(heap_stats().is_some(), SUPPORTED, "只有 glibc 平台有堆统计");
        let Some(before) = heap_stats() else {
            return;
        };
        assert!(before.in_use_bytes > 0);
        // 64 MiB 超过 glibc 动态 mmap 阈值的上限（64 位 32 MiB），必然单独 mmap。并行的其它测试也会分配/释放，
        // 所以只断言绝对量：这块还活着时 mmap 大块总量至少有 64 MiB。
        let block = vec![7u8; 64 << 20];
        let during = heap_stats().expect("同一平台");
        assert!(
            during.mmap_bytes >= 64 << 20 && during.mmap_count >= 1,
            "大分配应体现在统计里：{before:?} -> {during:?}"
        );
        // 同一次 mallinfo2 里每个 arena 都满足「在用 + 空闲 = 向系统申请的量」。
        assert_eq!(during.in_use_bytes + during.free_bytes, during.arena_bytes);
        drop(block);
    }

    /// SQLite 统计：计数自洽（高水位不低于当前值，页缓存是总量的一部分）；本测试进程里可能没有任何 SQLite
    /// 连接，所以不要求非零。
    #[test]
    fn sqlite_memory_is_consistent() {
        let m = sqlite_memory();
        assert!(m.used_bytes >= 0 && m.allocations >= 0);
        assert!(m.highwater_bytes >= m.used_bytes);
        assert!(m.page_cache_bytes <= m.highwater_bytes);
    }

    #[test]
    fn sqlite_idle_release_setting_and_default() {
        // 未设定时是默认值，不读进程环境变量（配置可能来自 `.env` / `--env-file`，由装配层设定）。
        assert_eq!(sqlite_idle_release(), Some(DEFAULT_SQLITE_IDLE_RELEASE));
        set_sqlite_idle_release(Some(Duration::from_millis(250)));
        assert_eq!(sqlite_idle_release(), Some(Duration::from_millis(250)));
        set_sqlite_idle_release(None);
        assert_eq!(sqlite_idle_release(), None);
        set_sqlite_idle_release(Some(Duration::ZERO));
        assert_eq!(sqlite_idle_release(), None);
        // 恢复「未设定」。
        SQLITE_IDLE_RELEASE_MS.store(u64::MAX, Ordering::Relaxed);
        assert_eq!(sqlite_idle_release(), Some(DEFAULT_SQLITE_IDLE_RELEASE));
    }

    #[test]
    fn parse_proc_status_reads_memory_lines() {
        let text = "Name:\toce\nVmRSS:\t  2048 kB\nRssAnon:\t  1024 kB\nRssFile:\t   512 kB\n\
                    RssShmem:\t     0 kB\nVmSwap:\t     8 kB\nThreads:\t9\nbogus line\n";
        let m = parse_proc_status(text);
        assert_eq!(
            m,
            ProcessMemory {
                rss_bytes: 2048 * 1024,
                rss_anon_bytes: 1024 * 1024,
                rss_file_bytes: 512 * 1024,
                rss_shmem_bytes: 0,
                swap_bytes: 8 * 1024,
                threads: 9,
            }
        );
    }

    #[test]
    fn process_memory_is_available_on_linux() {
        let m = process_memory();
        if cfg!(target_os = "linux") {
            let m = m.expect("Linux 上应能读 /proc/self/status");
            assert!(m.rss_bytes > 0 && m.threads >= 1);
            assert!(m.rss_anon_bytes <= m.rss_bytes);
        } else {
            assert!(m.is_none());
        }
    }
}
