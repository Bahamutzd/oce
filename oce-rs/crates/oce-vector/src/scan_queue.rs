//! 并发检索请求的扫描合并队列（group commit）。
//!
//! 大库 / 少核时 int8 粗排扫描受内存带宽限制，N 个并发请求各自扫一遍整库会互相抢带宽。
//! 这里把「已经在排队」的、scope / top_k / 阈值完全相同的请求并进同一次 `kernel::search`
//! （内核对一行同时算多条查询，行数据只读一遍）。
//!
//! 约束：
//! - 不引入等待窗口：同时在跑的扫描批次数 < `leaders` 时，请求立刻成为 leader 自己扫；
//!   只有所有 leader 席位都被占满时请求才排队，由先结束的 leader 下一轮带走。
//! - 每条查询的语义与单独执行完全一致：内核按查询独立维护粗排候选池（容量只取决于 k）、
//!   阈值和同分主键排序，合并只改变「一次读几条查询」，所以结果逐位相同。
//! - 不同 (scope, top_k, 阈值) 绝不合并；队首请求每一轮必被服务（FIFO），不会饿死。
//! - 请求方 future 被 drop：leader 发送结果时发现接收端已关闭，直接丢弃；
//!   还没被取走的已取消请求在出队时被跳过，不浪费扫描。
//! - 扫描 panic：被 `catch_unwind` 隔离，该批请求得到错误，leader 继续服务后续批次。

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use oce_core::search::SearchHit;
use oce_core::{OceError, OceResult};
use tokio::sync::oneshot;

/// 可合并的请求必须逐项相等的部分。`scope` 是已排序去重的 blob id（`None` = 全表）。
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct ScanKey {
    pub scope: Option<Vec<u32>>,
    pub top_k: usize,
    /// 阈值的位模式：逐位相等才合并（NaN / ±0 不会被误并）。
    pub threshold_bits: u64,
}

impl ScanKey {
    pub(crate) fn new(scope: Option<Vec<u32>>, top_k: usize, threshold: f64) -> Self {
        let scope = scope.map(|mut s| {
            // 行集合与 blob 顺序、重复无关，规范化后才能判等。
            s.sort_unstable();
            s.dedup();
            s
        });
        Self {
            scope,
            top_k,
            threshold_bits: threshold.to_bits(),
        }
    }

    pub(crate) fn threshold(&self) -> f64 {
        f64::from_bits(self.threshold_bits)
    }
}

type ScanResult = OceResult<Vec<Vec<SearchHit>>>;

struct Pending {
    key: ScanKey,
    queries: Vec<Vec<f32>>,
    tx: oneshot::Sender<ScanResult>,
}

#[derive(Default)]
struct Inner {
    queue: VecDeque<Pending>,
    /// 正在运行（或已派出）的 leader 数。
    active: usize,
}

pub(crate) struct ScanQueue {
    inner: Mutex<Inner>,
    /// 同时在跑的扫描批次上限。
    leaders: AtomicUsize,
    /// 统计（测试与诊断用）：已执行的扫描批次数 / 其中合并了多个请求的批次数。
    batches: AtomicU64,
    merged_batches: AtomicU64,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// 默认 leader 数：扫描池线程数的一半，限制在 1..=4；环境变量 `OCE_VECTOR_SCAN_LEADERS` 覆盖。
///
/// 实测（cc-switch x5，8 并发）：2 核时 1 个 leader 最优（所有排队请求并成一批，带宽省得最多）；
/// 8 核时 1~2 个 leader 会让单次扫描吃不满核，4 个最稳。
fn default_leaders() -> usize {
    std::env::var("OCE_VECTOR_SCAN_LEADERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or_else(|| {
            let threads = crate::kernel::scan_pool().map_or(1, |p| p.current_num_threads());
            (threads / 2).clamp(1, 4)
        })
}

impl ScanQueue {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            leaders: AtomicUsize::new(default_leaders()),
            batches: AtomicU64::new(0),
            merged_batches: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_leaders(&self, n: usize) {
        self.leaders.store(n.max(1), Ordering::Relaxed);
    }

    /// (扫描批次数, 合并了多个请求的批次数)。
    #[cfg(test)]
    pub(crate) fn stats(&self) -> (u64, u64) {
        (
            self.batches.load(Ordering::Relaxed),
            self.merged_batches.load(Ordering::Relaxed),
        )
    }

    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        lock(&self.inner).queue.len()
    }

    /// 提交一个请求并等待结果。`run` 对一批（同 key）查询做一次扫描，返回与查询一一对应的命中。
    pub(crate) async fn submit<F>(
        self: &Arc<Self>,
        key: ScanKey,
        queries: Vec<Vec<f32>>,
        run: F,
    ) -> ScanResult
    where
        F: Fn(&ScanKey, &[Vec<f32>]) -> OceResult<Vec<Vec<SearchHit>>> + Send + Sync + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let become_leader = {
            let mut g = lock(&self.inner);
            g.queue.push_back(Pending { key, queries, tx });
            if g.active < self.leaders.load(Ordering::Relaxed) {
                g.active += 1;
                true
            } else {
                false
            }
        };
        if become_leader {
            let this = Arc::clone(self);
            // leader 与请求方 future 解耦：请求被取消也不影响它继续服务队列里的其它请求。
            // 结果通过 oneshot 送回，JoinHandle 不需要等。
            drop(tokio::task::spawn_blocking(move || this.lead(&run)));
        }
        rx.await.unwrap_or_else(|_| {
            Err(OceError::Infrastructure(
                "向量检索任务失败: 扫描批次中止".to_owned(),
            ))
        })
    }

    /// leader 主循环：反复取「队首 + 与其兼容的全部排队请求」合并扫描，队列空了才交还席位。
    fn lead<F>(&self, run: &F)
    where
        F: Fn(&ScanKey, &[Vec<f32>]) -> OceResult<Vec<Vec<SearchHit>>>,
    {
        loop {
            let batch = {
                let mut g = lock(&self.inner);
                match Self::take_batch(&mut g.queue) {
                    Some(b) => b,
                    None => {
                        g.active -= 1;
                        return;
                    }
                }
            };
            self.batches.fetch_add(1, Ordering::Relaxed);
            if batch.len() > 1 {
                self.merged_batches.fetch_add(1, Ordering::Relaxed);
            }
            let key = batch[0].key.clone();
            let counts: Vec<usize> = batch.iter().map(|p| p.queries.len()).collect();
            let total: usize = counts.iter().sum();
            let mut all = Vec::with_capacity(total);
            let mut txs = Vec::with_capacity(batch.len());
            for p in batch {
                all.extend(p.queries);
                txs.push(p.tx);
            }
            match catch_unwind(AssertUnwindSafe(|| run(&key, &all))) {
                Ok(Ok(hits)) if hits.len() == total => {
                    // 按各请求的查询数依次切回；接收端已被 drop（请求取消）时 send 失败，直接忽略。
                    let mut rest = hits.into_iter();
                    for (tx, n) in txs.into_iter().zip(counts) {
                        let part: Vec<Vec<SearchHit>> = rest.by_ref().take(n).collect();
                        let _ = tx.send(Ok(part));
                    }
                }
                Ok(Err(e)) => {
                    // 错误（如锁中毒）广播给整批；OceError 不一定 Clone，按文本重建。
                    let msg = e.to_string();
                    for tx in txs {
                        let _ = tx.send(Err(OceError::Infrastructure(msg.clone())));
                    }
                }
                // panic 或结果条数异常：丢弃发送端，各请求收到「批次中止」错误。
                _ => drop(txs),
            }
        }
    }

    /// 取队首第一个未取消的请求，并把队列里所有 key 相同、未取消的请求并入（保持入队顺序）。
    fn take_batch(queue: &mut VecDeque<Pending>) -> Option<Vec<Pending>> {
        let first = loop {
            let p = queue.pop_front()?;
            if !p.tx.is_closed() {
                break p;
            }
        };
        let mut batch = vec![first];
        let mut rest = VecDeque::with_capacity(queue.len());
        for p in queue.drain(..) {
            if p.tx.is_closed() {
                continue;
            }
            if p.key == batch[0].key {
                batch.push(p);
            } else {
                rest.push_back(p);
            }
        }
        *queue = rest;
        Some(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(k: usize) -> ScanKey {
        ScanKey::new(None, k, 0.0)
    }

    /// 扫描 panic 只让该批请求失败；leader 席位被归还，后续请求照常被服务。
    #[tokio::test]
    async fn panic_in_scan_fails_only_that_batch() {
        let q = Arc::new(ScanQueue::new());
        q.set_leaders(1);
        let run = |k: &ScanKey, qs: &[Vec<f32>]| {
            assert_ne!(k.top_k, 99, "注入的 panic");
            Ok(vec![Vec::new(); qs.len()])
        };
        let bad = q.submit(key(99), vec![vec![1.0]], run).await;
        assert!(bad.is_err());
        let ok = q
            .submit(key(3), vec![vec![1.0], vec![2.0]], run)
            .await
            .unwrap();
        assert_eq!(ok.len(), 2);
        // 结果先经 oneshot 送达，leader 随后才在锁内确认队列已空并归还席位，两者之间有一个短暂窗口；
        // 限时等待席位归还即可（该窗口内新到的请求会被这个 leader 取走，不会丢）。
        for _ in 0..200 {
            if lock(&q.inner).active == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(lock(&q.inner).active, 0, "leader 应在队列清空后归还席位");
    }
}
