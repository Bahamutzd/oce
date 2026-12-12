//! 扫描内核：运行时分派的 SIMD 点积、按块并行的批量 top-k。
//!
//! 约束：workspace 禁止 `unsafe`，SIMD 通过 `pulp` 的安全 API 实现（运行时探测 AVX2/FMA 等，
//! 通用 x86-64 目标下也能分派，不依赖 `target-cpu=native`）。

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use pulp::{Arch, Simd, WithSimd};
use rayon::prelude::*;

/// 每个分片至少承担的乘加次数（行数 × 维度 × 查询数）；更小的任务不值得跨线程调度。
const DEFAULT_MIN_SHARD_WORK: usize = 4 << 20;
static MIN_SHARD_WORK: AtomicUsize = AtomicUsize::new(DEFAULT_MIN_SHARD_WORK);

/// 测试里调小分片阈值以覆盖多分片路径；结果与分片数无关，所以全局修改不影响其它测试的正确性。
#[cfg(test)]
pub(crate) fn set_min_shard_work(v: usize) {
    MIN_SHARD_WORK.store(v, AtomicOrdering::Relaxed);
}

/// 扫描表的只读视图。
pub(crate) trait RowStore: Sync {
    /// 取第 `r` 行的 f32 视图：f32 副本直接借用；f16 副本批量转换进 `scratch` 后借用它。
    fn row_into<'s>(&'s self, r: u32, scratch: &'s mut Vec<f32>) -> &'s [f32];
    /// 同分时按主键升序决定先后，保证结果确定。
    fn id(&self, r: u32) -> &str;
    /// int8 粗排副本与该行的缩放系数；未启用量化时为 `None`。
    fn q8_row(&self, r: u32) -> Option<(&[i8], f32)>;
}

/// 参与扫描的行集合。
pub(crate) enum RowSet {
    /// 全表（行号 0..n）。
    All(usize),
    /// 行号位图；`count` 为置位数。
    Bits { words: Vec<u64>, count: usize },
}

impl RowSet {
    pub(crate) fn count(&self) -> usize {
        match self {
            RowSet::All(n) => *n,
            RowSet::Bits { count, .. } => *count,
        }
    }

    /// 切成至多 `n` 个负载大致均衡的区间（All 为行号区间，Bits 为字区间）。
    fn split(&self, n: usize) -> Vec<(usize, usize)> {
        match self {
            RowSet::All(len) => {
                let step = len.div_ceil(n.max(1)).max(1);
                (0..*len)
                    .step_by(step)
                    .map(|lo| (lo, (lo + step).min(*len)))
                    .collect()
            }
            RowSet::Bits { words, count } => {
                let target = count.div_ceil(n.max(1)).max(1);
                let (mut out, mut lo, mut acc) = (Vec::new(), 0, 0usize);
                for (i, w) in words.iter().enumerate() {
                    acc += w.count_ones() as usize;
                    if acc >= target {
                        out.push((lo, i + 1));
                        lo = i + 1;
                        acc = 0;
                    }
                }
                if lo < words.len() && acc > 0 {
                    out.push((lo, words.len()));
                }
                out
            }
        }
    }
}

/// 候选：`Ord` 里「更差」的更大，因此 `BinaryHeap` 的堆顶就是当前第 k 名（最差者）。
struct Cand<'a> {
    score: f32,
    row: u32,
    id: &'a str,
}

impl Ord for Cand<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.id.cmp(other.id))
    }
}
impl PartialOrd for Cand<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Cand<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Cand<'_> {}

#[inline(always)]
fn dot_scalar(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; 8];
    let (ac, bc) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ar, br) = (ac.remainder(), bc.remainder());
    for (x, y) in ac.zip(bc) {
        for i in 0..8 {
            acc[i] += x[i] * y[i];
        }
    }
    let tail: f32 = ar.iter().zip(br).map(|(x, y)| x * y).sum();
    acc.iter().sum::<f32>() + tail
}

/// 4 条独立 FMA 累加链隐藏延迟；`a`、`b` 等长。
#[inline(always)]
fn dot_simd<S: Simd>(simd: S, a: &[f32], b: &[f32]) -> f32 {
    let (ah, at) = S::as_simd_f32s(a);
    let (bh, bt) = S::as_simd_f32s(b);
    let mut a0 = simd.splat_f32s(0.0);
    let mut a1 = a0;
    let mut a2 = a0;
    let mut a3 = a0;
    let (ac, bc) = (ah.chunks_exact(4), bh.chunks_exact(4));
    let (ar, br) = (ac.remainder(), bc.remainder());
    for (x, y) in ac.zip(bc) {
        a0 = simd.mul_add_f32s(x[0], y[0], a0);
        a1 = simd.mul_add_f32s(x[1], y[1], a1);
        a2 = simd.mul_add_f32s(x[2], y[2], a2);
        a3 = simd.mul_add_f32s(x[3], y[3], a3);
    }
    for (x, y) in ar.iter().zip(br) {
        a0 = simd.mul_add_f32s(*x, *y, a0);
    }
    let sum = simd.reduce_sum_f32s(simd.add_f32s(simd.add_f32s(a0, a1), simd.add_f32s(a2, a3)));
    sum + at.iter().zip(bt).map(|(x, y)| x * y).sum::<f32>()
}

/// 单次点积（归一化等非热路径使用）。
pub(crate) fn dot(a: &[f32], b: &[f32]) -> f32 {
    struct Op<'a>(&'a [f32], &'a [f32]);
    impl WithSimd for Op<'_> {
        type Output = f32;
        #[inline(always)]
        fn with_simd<S: Simd>(self, simd: S) -> f32 {
            dot_simd(simd, self.0, self.1)
        }
    }
    if simd_enabled() {
        Arch::new().dispatch(Op(a, b))
    } else {
        dot_scalar(a, b)
    }
}

/// `OCE_VECTOR_SIMD=off` 关闭 SIMD（仅用于 A/B 对比测量）。
fn simd_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| !std::env::var("OCE_VECTOR_SIMD").is_ok_and(|v| v == "off"))
}

/// 是否启用「int8 粗排 + f32 精排」：扫描只读 1/4 的内存带宽，取前 `RERANK_FACTOR * k` 个候选
/// 再用 f32 精确点积重排（返回的分数仍是精确分）。默认开启（实测 top-30 召回 1.0，见 BASELINE.md），
/// 额外占用约 25% 内存；`OCE_VECTOR_QUANT=off` 可关闭。
pub(crate) fn quant_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("OCE_VECTOR_QUANT")
            .map_or(true, |v| !matches!(v.as_str(), "off" | "0" | "false"))
    })
}

/// 路径表是否也维护 int8 粗排副本（在 [`quant_enabled`] 之上按表关闭；全局关闭时路径表必然关闭）。
/// 默认开启，与引入本开关之前一致；`OCE_VECTOR_QUANT_PATHS=off` 只关路径表。
///
/// 关闭后路径检索的打分路径：[`search`] 里 `use_quant == false`，对 scope 内每一行用精排副本（f16 时先转 f32）
/// 与查询做精确点积，堆里保留 top-k（同分按 path_id 升序），返回的就是精确 top-k。开启时先用 int8 近似分取
/// `max(10k, 100)` 个候选，再对候选用同一个精确点积重排取 top-k：同一行两种模式的分数逐位相同，只有真 top-k
/// 落在粗排候选池之外时开启模式才会漏掉它，所以关闭后的结果与开启时一致或更精确。
/// 代价是扫描读 f16 副本（每行 2×维度字节）而不是 int8（每行 1×维度字节）；路径表行数约为 chunk 表的 40%，
/// 检索 top_k = 20 且 scope 限定在工作集内，精排全扫描的绝对耗时小。省下的内存 = 路径行数 × (维度 + 4) 字节。
pub(crate) fn quant_paths_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("OCE_VECTOR_QUANT_PATHS")
            .map_or(true, |v| !matches!(v.as_str(), "off" | "0" | "false"))
    })
}

/// 是否把精排向量副本存成 f16（省一半内存，分数误差约 1e-5 量级，实测 Top-1 不变）。默认开启；
/// `OCE_VECTOR_F16=off` 回到 f32 副本（结果与未引入 f16 时逐位相同）。
pub(crate) fn f16_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("OCE_VECTOR_F16")
            .map_or(true, |v| !matches!(v.as_str(), "off" | "0" | "false"))
    })
}

/// 参与扫描的行数低于此值时不值得粗排（精确扫描本来就很快），直接走 f32。
///
/// 阈值取 2048：f32 扫描是内存带宽受限（见 BASELINE），1 万行量级的库 f32 要读 40MB，int8 只读 10MB，
/// 粗排池 300 行的 f32 精排只多读 1.2MB；更小的库两种路径都在 1ms 内，没必要。
/// `OCE_VECTOR_QUANT_MIN_ROWS=N` 可覆盖（A/B 对比用）。
const DEFAULT_QUANT_MIN_ROWS: usize = 2_048;
/// 0 表示尚未设置，按环境变量/默认值；测试里 `set_quant_min_rows` 写入非零值。
static QUANT_MIN_ROWS: AtomicUsize = AtomicUsize::new(0);

fn quant_min_rows() -> usize {
    let v = QUANT_MIN_ROWS.load(AtomicOrdering::Relaxed);
    if v != 0 {
        return v;
    }
    static ENV: OnceLock<usize> = OnceLock::new();
    *ENV.get_or_init(|| {
        std::env::var("OCE_VECTOR_QUANT_MIN_ROWS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(DEFAULT_QUANT_MIN_ROWS)
    })
}

#[cfg(test)]
pub(crate) fn set_quant_min_rows(v: usize) {
    QUANT_MIN_ROWS.store(v, AtomicOrdering::Relaxed);
}
/// 粗排候选池 = max(k * RERANK_FACTOR, RERANK_MIN_POOL)。
const RERANK_FACTOR: usize = 10;
const RERANK_MIN_POOL: usize = 100;

/// 逐行对称量化：scale = max|x| / 127。
pub(crate) fn quantize(v: &[f32]) -> (Vec<i8>, f32) {
    let mut q = Vec::new();
    let scale = quantize_into(v, &mut q);
    (q, scale)
}

/// 同 [`quantize`]，结果写进可复用的缓冲（启动加载逐行量化时省掉每行一次分配）。
pub(crate) fn quantize_into(v: &[f32], out: &mut Vec<i8>) -> f32 {
    out.clear();
    let max = v.iter().fold(0f32, |m, x| m.max(x.abs()));
    if max == 0.0 || !max.is_finite() {
        out.resize(v.len(), 0);
        return 0.0;
    }
    let scale = max / 127.0;
    let inv = 127.0 / max;
    out.extend(v.iter().map(|x| {
        // 四舍五入写成「加 ±0.5 后截断」：libm 的 roundf 不能向量化，逐元素函数调用在启动加载/写入时
        // 占了可观的 CPU；粗排量化允许边界值差 1 个量化级。
        let y = x * inv;
        (y + 0.5f32.copysign(y)).clamp(-127.0, 127.0) as i8
    }));
    scale
}

/// 8 位整数点积。写成「乘后求和」的朴素形式，LLVM 在 AVX2 下会生成 vpmaddwd。
#[inline(always)]
fn dot_i8(a: &[i8], b: &[i8]) -> i32 {
    a.iter()
        .zip(b)
        .map(|(x, y)| i32::from(*x) * i32::from(*y))
        .sum()
}

/// 把候选压进容量为 `k` 的堆（堆顶是当前最差者）。
#[inline(always)]
fn offer<'a, T: RowStore>(
    heap: &mut BinaryHeap<Cand<'a>>,
    k: usize,
    store: &'a T,
    r: u32,
    score: f32,
) {
    if heap.len() < k {
        heap.push(Cand {
            score,
            row: r,
            id: store.id(r),
        });
    } else if let Some(mut worst) = heap.peek_mut() {
        // 只有分数持平时才需要取主键比较，热路径不碰字符串。
        if score > worst.score || (score == worst.score && store.id(r) < worst.id) {
            *worst = Cand {
                score,
                row: r,
                id: store.id(r),
            };
        }
    }
}

type Heaps<'a> = Vec<BinaryHeap<Cand<'a>>>;

/// 点积策略。用 trait 而不是闭包：pulp 的 SIMD 指令只有被内联进带 target_feature 的分派函数才是真指令，
/// 多处调用点的闭包不会被内联，退化成软件 fma（实测慢 2 倍以上）。
trait Dot {
    fn dot(&self, a: &[f32], b: &[f32]) -> f32;
}

struct SimdDot<S: Simd>(S);
impl<S: Simd> Dot for SimdDot<S> {
    #[inline(always)]
    fn dot(&self, a: &[f32], b: &[f32]) -> f32 {
        dot_simd(self.0, a, b)
    }
}

struct ScalarDot;
impl Dot for ScalarDot {
    #[inline(always)]
    fn dot(&self, a: &[f32], b: &[f32]) -> f32 {
        dot_scalar(a, b)
    }
}

struct ScanOp<'a, 'q, T: RowStore> {
    store: &'a T,
    rows: &'q RowSet,
    range: (usize, usize),
    /// 各查询（已归一化）按行主序拼接，长度 = nq * dim。
    queries: &'q [f32],
    dim: usize,
    k: usize,
    threshold: f64,
}

impl<'a, 'q, T: RowStore> ScanOp<'a, 'q, T> {
    /// 同一行对 Q 条查询连续计算：行数据在 L1，只从内存读一遍。
    #[inline(always)]
    fn scan_row<D: Dot>(&self, d: &D, r: u32, heaps: &mut Heaps<'a>, scratch: &mut Vec<f32>) {
        let v = self.store.row_into(r, scratch);
        for (q, heap) in self.queries.chunks_exact(self.dim).zip(heaps.iter_mut()) {
            let score = d.dot(v, q);
            if score.is_nan() || f64::from(score) < self.threshold {
                continue;
            }
            offer(heap, self.k, self.store, r, score);
        }
    }

    #[inline(always)]
    fn run<D: Dot>(&self, d: &D) -> Heaps<'a> {
        let nq = self.queries.len() / self.dim;
        let mut heaps: Heaps<'a> = (0..nq)
            .map(|_| BinaryHeap::with_capacity(self.k + 1))
            .collect();
        let mut scratch = Vec::new();
        let (lo, hi) = self.range;
        match self.rows {
            RowSet::All(_) => {
                for r in lo..hi {
                    self.scan_row(d, r as u32, &mut heaps, &mut scratch);
                }
            }
            RowSet::Bits { words, .. } => {
                for (w, &word) in words[lo..hi].iter().enumerate() {
                    let mut bits = word;
                    while bits != 0 {
                        let r = (lo + w) * 64 + bits.trailing_zeros() as usize;
                        self.scan_row(d, r as u32, &mut heaps, &mut scratch);
                        bits &= bits - 1;
                    }
                }
            }
        }
        heaps
    }
}

impl<'a, 'q, T: RowStore> WithSimd for ScanOp<'a, 'q, T> {
    type Output = Heaps<'a>;
    #[inline(always)]
    fn with_simd<S: Simd>(self, simd: S) -> Heaps<'a> {
        self.run(&SimdDot(simd))
    }
}

/// int8 粗排：同样的行遍历，打分换成 i8 点积 × 行缩放 × 查询缩放（近似分）。
struct CoarseOp<'a, 'q, T: RowStore> {
    store: &'a T,
    rows: &'q RowSet,
    range: (usize, usize),
    /// 各查询的 int8 量化（按行主序拼接）与缩放系数。
    queries: &'q [i8],
    q_scales: &'q [f32],
    dim: usize,
    pool: usize,
}

impl<'a, 'q, T: RowStore> CoarseOp<'a, 'q, T> {
    #[inline(always)]
    fn scan_row(&self, r: u32, heaps: &mut Heaps<'a>) {
        let Some((v, vs)) = self.store.q8_row(r) else {
            return;
        };
        for ((q, qs), heap) in self
            .queries
            .chunks_exact(self.dim)
            .zip(self.q_scales)
            .zip(heaps.iter_mut())
        {
            let score = dot_i8(v, q) as f32 * vs * qs;
            offer(heap, self.pool, self.store, r, score);
        }
    }

    #[inline(always)]
    fn run(&self) -> Heaps<'a> {
        let nq = self.q_scales.len();
        let mut heaps: Heaps<'a> = (0..nq)
            .map(|_| BinaryHeap::with_capacity(self.pool + 1))
            .collect();
        let (lo, hi) = self.range;
        match self.rows {
            RowSet::All(_) => {
                for r in lo..hi {
                    self.scan_row(r as u32, &mut heaps);
                }
            }
            RowSet::Bits { words, .. } => {
                for (w, &word) in words[lo..hi].iter().enumerate() {
                    let mut bits = word;
                    while bits != 0 {
                        let r = (lo + w) * 64 + bits.trailing_zeros() as usize;
                        self.scan_row(r as u32, &mut heaps);
                        bits &= bits - 1;
                    }
                }
            }
        }
        heaps
    }
}

impl<'a, 'q, T: RowStore> WithSimd for CoarseOp<'a, 'q, T> {
    type Output = Heaps<'a>;
    #[inline(always)]
    fn with_simd<S: Simd>(self, _simd: S) -> Heaps<'a> {
        self.run()
    }
}

fn coarse_shard<'a, T: RowStore>(op: CoarseOp<'a, '_, T>) -> Heaps<'a> {
    if simd_enabled() {
        Arch::new().dispatch(op)
    } else {
        op.run()
    }
}

fn scan_shard<'a, T: RowStore>(op: ScanOp<'a, '_, T>) -> Heaps<'a> {
    if simd_enabled() {
        Arch::new().dispatch(op)
    } else {
        op.run(&ScalarDot)
    }
}

/// 进程内共享、大小受限的扫描线程池：所有请求的分片都落在这一个池里，
/// 并发请求不会各自铺满全部核互相争抢。线程数默认取核数，`OCE_VECTOR_SCAN_THREADS` 可覆盖。
/// 线程创建失败时返回 `None`，调用方退化为串行扫描。
pub(crate) fn scan_pool() -> Option<&'static rayon::ThreadPool> {
    static POOL: OnceLock<Option<rayon::ThreadPool>> = OnceLock::new();
    POOL.get_or_init(|| {
        let n = std::env::var("OCE_VECTOR_SCAN_THREADS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism().map_or(2, std::num::NonZeroUsize::get)
            });
        rayon::ThreadPoolBuilder::new()
            .num_threads(n)
            .thread_name(|i| format!("oce-vscan-{i}"))
            .build()
            .ok()
    })
    .as_ref()
}

/// 一次扫描同时计算全部查询的 top-k，返回与 `queries` 一一对应的 (分数, 行号)，
/// 按分数降序、同分按主键升序。
pub(crate) fn search<T: RowStore>(
    store: &T,
    rows: &RowSet,
    queries: &[Vec<f32>],
    dim: usize,
    k: usize,
    threshold: f64,
) -> Vec<Vec<(f32, u32)>> {
    let nq = queries.len();
    if nq == 0 || k == 0 || rows.count() == 0 || dim == 0 {
        return vec![Vec::new(); nq];
    }
    let work = rows.count().saturating_mul(dim).saturating_mul(nq);
    // 单线程池（1 核/配额 1 核）时分片并行没有收益，反而多一次线程切换：直接在调用线程里串行扫描。
    let pool = scan_pool().filter(|p| p.current_num_threads() > 1);
    let max_shards = pool.map_or(1, |p| p.current_num_threads() * 2);
    let n_shards =
        (work / MIN_SHARD_WORK.load(AtomicOrdering::Relaxed).max(1)).clamp(1, max_shards);
    let shards = rows.split(n_shards);
    // 分片并行：有池且分片数 > 1 时投到共享扫描池，否则调用线程内串行。
    fn run_shards<R: Send>(
        pool: Option<&rayon::ThreadPool>,
        shards: Vec<(usize, usize)>,
        f: impl Fn((usize, usize)) -> R + Sync + Send,
    ) -> Vec<R> {
        match pool {
            Some(pool) if shards.len() > 1 => {
                pool.install(|| shards.into_par_iter().map(&f).collect())
            }
            _ => shards.into_iter().map(f).collect(),
        }
    }

    let use_quant = store.q8_row(0).is_some() && rows.count() >= quant_min_rows();
    let (per_shard, cap): (Vec<Heaps<'_>>, usize) = if use_quant {
        let cap = (k * RERANK_FACTOR).max(RERANK_MIN_POOL);
        let (mut qq, mut qs) = (Vec::with_capacity(nq * dim), Vec::with_capacity(nq));
        for q in queries {
            let (v, s) = quantize(q);
            qq.extend(v);
            qs.push(s);
        }
        let heaps = run_shards(pool, shards, |range| {
            coarse_shard(CoarseOp {
                store,
                rows,
                range,
                queries: &qq,
                q_scales: &qs,
                dim,
                pool: cap,
            })
        });
        (heaps, cap)
    } else {
        let flat: Vec<f32> = queries.iter().flatten().copied().collect();
        let heaps = run_shards(pool, shards, |range| {
            scan_shard(ScanOp {
                store,
                rows,
                range,
                queries: &flat,
                dim,
                k,
                threshold,
            })
        });
        (heaps, k)
    };
    let mut merged: Vec<Vec<Cand<'_>>> = (0..nq).map(|_| Vec::new()).collect();
    for heaps in per_shard {
        for (dst, heap) in merged.iter_mut().zip(heaps) {
            dst.extend(heap);
        }
    }
    merged
        .into_iter()
        .zip(queries)
        .map(|(mut c, q)| {
            c.sort_unstable();
            c.truncate(cap);
            if use_quant {
                // 精排：候选池里用 f32（f16 副本则先转回 f32）点积重新打分、过阈值、取 top-k。
                let mut scratch = Vec::new();
                let mut exact: Vec<Cand<'_>> = c
                    .into_iter()
                    .map(|c| Cand {
                        score: dot(store.row_into(c.row, &mut scratch), q),
                        ..c
                    })
                    .filter(|c| !c.score.is_nan() && f64::from(c.score) >= threshold)
                    .collect();
                exact.sort_unstable();
                exact.truncate(k);
                exact.into_iter().map(|c| (c.score, c.row)).collect()
            } else {
                c.into_iter().map(|c| (c.score, c.row)).collect()
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simd_dot_matches_scalar_for_odd_lengths() {
        for n in [0usize, 1, 3, 7, 8, 9, 31, 33, 64, 100, 1024, 1027] {
            let a: Vec<f32> = (0..n).map(|i| (i as f32 * 0.37).sin()).collect();
            let b: Vec<f32> = (0..n).map(|i| (i as f32 * 0.11).cos()).collect();
            let want: f64 = a
                .iter()
                .zip(&b)
                .map(|(x, y)| f64::from(*x) * f64::from(*y))
                .sum();
            assert!((f64::from(dot(&a, &b)) - want).abs() < 1e-3, "n={n}");
            assert!((f64::from(dot_scalar(&a, &b)) - want).abs() < 1e-3, "n={n}");
        }
    }
}
