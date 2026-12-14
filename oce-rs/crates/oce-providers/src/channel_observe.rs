//! 模型分组渠道的运行时观测（`GET /admin/model-groups/runtime` 在原有字段之外新增的字段）：
//! 生效的并发 / 批参数、成功请求耗时直方图、每个真实 HTTP 请求的条数分布与装批结束原因、
//! 在途数对时间的积分、按流量类型（建索引正文 / 建索引路径 / 查询）分开的请求数与 token。
//!
//! 用来判断建索引的瓶颈在哪：渠道名额是否被持续占满（平均在途数、占满时长）、单请求是否装满
//! （条数分布、结束原因）、加并发后上游是否变慢（耗时分位数）、短路径文档占了多少请求。
//!
//! 同一次派发（请求数、条数、字符数、装批结束原因、流量分类）或同一次成功（成功数、耗时、token）对应的
//! 几项计数，在渠道的一把计数锁里一次更新、一次读出，快照里「各结束原因之和 = 请求数」「耗时样本数 = 成功数」
//! 这类关联始终成立；每个 HTTP 请求只多两次无竞争的短加锁（派发一次、成功一次），相对请求本身可以忽略。
//! 在途积分随并发计数一起在渠道已有的状态锁里推进。
//! 不记录任何文本、密钥或请求内容。统计随渠道池重建（热加载）清零。

use std::future::Future;
use std::time::Duration;

use oce_core::credentials::ChannelRuntimeStats;
use serde::Serialize;
use tokio::time::Instant;

/// 嵌入流量类型（只用于观测，不影响调度）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmbedTraffic {
    /// 建索引：chunk 正文。
    IndexContent,
    /// 建索引：路径文档。
    IndexPath,
    /// 检索：查询向量；重排请求也记在这一类。
    Query,
}

impl EmbedTraffic {
    const COUNT: usize = 3;

    fn slot(self) -> usize {
        match self {
            Self::IndexContent => 0,
            Self::IndexPath => 1,
            Self::Query => 2,
        }
    }
}

tokio::task_local! {
    static TRAFFIC: EmbedTraffic;
}

/// 在 `fut` 内发出的建索引嵌入请求按 `traffic` 记入渠道观测。不在任何作用域内的建索引请求记为正文；
/// 查询向量（`embed_query`）固定记为查询。与 `collect_usage` 一样，作用域不跨 `tokio::spawn`。
pub async fn with_embed_traffic<F: Future>(traffic: EmbedTraffic, fut: F) -> F::Output {
    TRAFFIC.scope(traffic, fut).await
}

/// 当前作用域下建索引请求的流量类型（默认正文）。
pub(crate) fn index_traffic() -> EmbedTraffic {
    TRAFFIC
        .try_with(|traffic| *traffic)
        .unwrap_or(EmbedTraffic::IndexContent)
}

/// 一个真实 HTTP 请求的装批在第几条结束、为什么结束（观测用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatchEnd {
    /// 达到渠道单请求条数上限。
    FullItems,
    /// 再加下一条会超过渠道单请求字符上限。
    FullChars,
    /// 队列里剩下的全部取完（含一次调用本身就不满一批）。
    QueueDrained,
    /// 含此前失败放回队首的条目，或检索路径在「已在该渠道失败过」的条目前截断。
    RetrySplit,
}

impl BatchEnd {
    const COUNT: usize = 4;

    fn slot(self) -> usize {
        match self {
            Self::FullItems => 0,
            Self::FullChars => 1,
            Self::QueueDrained => 2,
            Self::RetrySplit => 3,
        }
    }
}

/// 一个即将发出的 HTTP 请求的观测信息。
#[derive(Debug, Clone, Copy)]
pub(crate) struct BatchMeta {
    pub(crate) items: usize,
    pub(crate) chars: u64,
    pub(crate) end: BatchEnd,
    pub(crate) traffic: EmbedTraffic,
}

/// 成功请求耗时的桶上界（毫秒，含）；超过最后一个的进溢出桶。
const LATENCY_BOUNDS_MS: &[u64] = &[
    5, 10, 25, 50, 100, 200, 300, 500, 750, 1_000, 1_500, 2_000, 3_000, 5_000, 7_500, 10_000,
    15_000, 20_000, 30_000, 60_000,
];

/// 单个 HTTP 请求条数的桶上界（含）：24、25 各自成桶，能直接看出 moark 免费档（≤25 条）是否装满。
const BATCH_ITEM_BOUNDS: &[u64] = &[1, 2, 4, 8, 12, 16, 20, 24, 25, 32, 48, 64, 96, 128, 256];

/// 固定桶直方图：没有分配；由调用方在渠道计数锁里更新。
#[derive(Clone)]
pub(crate) struct FixedHistogram {
    bounds: &'static [u64],
    /// `bounds.len() + 1` 个桶，最后一个是溢出桶。
    counts: Box<[u64]>,
    sum: u64,
}

impl FixedHistogram {
    fn new(bounds: &'static [u64]) -> Self {
        Self {
            bounds,
            counts: vec![0; bounds.len() + 1].into_boxed_slice(),
            sum: 0,
        }
    }

    pub(crate) fn observe(&mut self, value: u64) {
        // 第一个 >= value 的上界；都小于 value 时落进溢出桶。
        let bucket = self.bounds.partition_point(|&bound| bound < value);
        self.counts[bucket] = self.counts[bucket].saturating_add(1);
        self.sum = self.sum.saturating_add(value);
    }

    fn counts(&self) -> &[u64] {
        &self.counts
    }

    fn sum(&self) -> u64 {
        self.sum
    }
}

/// 直方图的一个桶。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct HistogramBucket {
    /// 桶上界（含）；`None` = 正无穷（溢出桶）。
    pub le: Option<u64>,
    pub count: u64,
}

fn buckets(bounds: &[u64], counts: &[u64]) -> Vec<HistogramBucket> {
    counts
        .iter()
        .enumerate()
        .map(|(i, &count)| HistogramBucket {
            le: bounds.get(i).copied(),
            count,
        })
        .collect()
}

/// 分位数估计：落在哪个桶就在该桶上下界之间线性插值；落在溢出桶时返回最后一个有限上界（下限估计）。
/// 没有样本时返回 `None`。
pub(crate) fn quantile(bounds: &[u64], counts: &[u64], q: f64) -> Option<f64> {
    let total: u64 = counts.iter().sum();
    if total == 0 {
        return None;
    }
    let rank = q.clamp(0.0, 1.0) * total as f64;
    let mut before = 0u64;
    for (i, &count) in counts.iter().enumerate() {
        if count == 0 {
            continue;
        }
        let through = before + count;
        if through as f64 >= rank {
            let Some(&upper) = bounds.get(i) else {
                break;
            };
            let lower = if i == 0 { 0 } else { bounds[i - 1] };
            let fraction = ((rank - before as f64) / count as f64).clamp(0.0, 1.0);
            return Some(lower as f64 + (upper - lower) as f64 * fraction);
        }
        before = through;
    }
    bounds.last().map(|&bound| bound as f64)
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// 在途数对时间的积分。随渠道并发计数一起在渠道状态锁里推进：每次在途数变化之前，
/// 先把上一段时间按变化前的在途数记账。
#[derive(Debug, Clone)]
pub(crate) struct InFlightClock {
    started: Instant,
    last: Instant,
    /// ∑ 在途数 × 时长（请求·微秒）。
    integral_us: u64,
    /// 在途数 > 0 的累计时长。
    busy_us: u64,
    /// 在途数达到并发上限的累计时长（不限并发的渠道恒为 0）。
    saturated_us: u64,
    peak: usize,
}

/// [`InFlightClock`] 的读数（毫秒）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct InFlightReading {
    pub(crate) integral_ms: f64,
    pub(crate) busy_ms: f64,
    pub(crate) saturated_ms: f64,
    pub(crate) observed_ms: f64,
    pub(crate) peak: usize,
}

impl InFlightClock {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            started: now,
            last: now,
            integral_us: 0,
            busy_us: 0,
            saturated_us: 0,
            peak: 0,
        }
    }

    /// 把 `[last, now)` 按在途数 `current` 记账；`limit` 为并发上限（`None` = 不限）。
    /// 调用方的时间戳可能比别的线程已经记过的更旧，旧时间戳直接忽略（时间只前进）。
    pub(crate) fn advance(&mut self, now: Instant, current: usize, limit: Option<usize>) {
        if now <= self.last {
            return;
        }
        let elapsed = micros(now - self.last);
        self.last = now;
        if current == 0 {
            return;
        }
        let current_u64 = u64::try_from(current).unwrap_or(u64::MAX);
        self.integral_us = self
            .integral_us
            .saturating_add(elapsed.saturating_mul(current_u64));
        self.busy_us = self.busy_us.saturating_add(elapsed);
        if limit.is_some_and(|max| current >= max) {
            self.saturated_us = self.saturated_us.saturating_add(elapsed);
        }
    }

    /// 在途数刚变成 `current`：更新峰值。
    pub(crate) fn note(&mut self, current: usize) {
        self.peak = self.peak.max(current);
    }

    /// 截至 `now` 的读数（含尚未结算的最后一段，不修改自身）。
    pub(crate) fn reading(
        &self,
        now: Instant,
        current: usize,
        limit: Option<usize>,
    ) -> InFlightReading {
        let mut clock = self.clone();
        clock.advance(now, current, limit);
        let ms = |us: u64| us as f64 / 1000.0;
        InFlightReading {
            integral_ms: ms(clock.integral_us),
            busy_ms: ms(clock.busy_us),
            saturated_ms: ms(clock.saturated_us),
            observed_ms: ms(micros(now.saturating_duration_since(clock.started))),
            peak: clock.peak,
        }
    }
}

/// 每个渠道一份的计数，整体放在渠道的计数锁里：同一次派发 / 成功的关联计数一起更新，快照一次读出。
/// `requests`、`successes`、`tokens` 是原有统计字段（`ChannelRuntimeStats`），与新增观测放在一起，
/// 才能保证「请求数 = 各装批结束原因之和」「成功数 = 耗时样本数」「token = 各流量 token 之和」。
#[derive(Clone)]
pub(crate) struct ChannelObserver {
    requests: u64,
    successes: u64,
    tokens: u64,
    latency_ms: FixedHistogram,
    batch_items: FixedHistogram,
    batch_chars: u64,
    batch_end: [u64; BatchEnd::COUNT],
    traffic_requests: [u64; EmbedTraffic::COUNT],
    traffic_tokens: [u64; EmbedTraffic::COUNT],
    hedge: HedgeCounts,
}

impl Default for ChannelObserver {
    fn default() -> Self {
        Self {
            requests: 0,
            successes: 0,
            tokens: 0,
            latency_ms: FixedHistogram::new(LATENCY_BOUNDS_MS),
            batch_items: FixedHistogram::new(BATCH_ITEM_BOUNDS),
            batch_chars: 0,
            batch_end: [0; BatchEnd::COUNT],
            traffic_requests: [0; EmbedTraffic::COUNT],
            traffic_tokens: [0; EmbedTraffic::COUNT],
            hedge: HedgeCounts::default(),
        }
    }
}

impl ChannelObserver {
    /// 一个真实 HTTP 请求即将发出（含失败后的重试）：请求数与它的装批观测一起记。
    pub(crate) fn record_dispatch(&mut self, meta: &BatchMeta) {
        self.requests = self.requests.saturating_add(1);
        self.batch_items
            .observe(u64::try_from(meta.items).unwrap_or(u64::MAX));
        self.batch_chars = self.batch_chars.saturating_add(meta.chars);
        let end = &mut self.batch_end[meta.end.slot()];
        *end = end.saturating_add(1);
        let requests = &mut self.traffic_requests[meta.traffic.slot()];
        *requests = requests.saturating_add(1);
    }

    /// 请求成功：成功数、耗时（发出到解析完响应）与 token 一起记。
    pub(crate) fn record_success(&mut self, traffic: EmbedTraffic, elapsed: Duration, tokens: u64) {
        self.successes = self.successes.saturating_add(1);
        self.tokens = self.tokens.saturating_add(tokens);
        self.latency_ms
            .observe(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX));
        let slot = &mut self.traffic_tokens[traffic.slot()];
        *slot = slot.saturating_add(tokens);
    }

    /// 查询嵌入对冲的一次事件（请求数本身仍由 `record_dispatch` 记：对冲请求也是真实 HTTP 请求）。
    pub(crate) fn record_hedge(&mut self, event: HedgeEvent) {
        let slot = match event {
            HedgeEvent::Triggered => &mut self.hedge.triggered,
            HedgeEvent::Skipped => &mut self.hedge.skipped,
            HedgeEvent::PrimaryWon => &mut self.hedge.primary_won,
            HedgeEvent::Sent => &mut self.hedge.sent,
            HedgeEvent::Won => &mut self.hedge.won,
        };
        *slot = slot.saturating_add(1);
    }

    pub(crate) fn requests(&self) -> u64 {
        self.requests
    }

    pub(crate) fn successes(&self) -> u64 {
        self.successes
    }

    pub(crate) fn tokens(&self) -> u64 {
        self.tokens
    }

    /// 汇总成可序列化的快照；在途积分由调用方在渠道状态锁里读出后传入。
    pub(crate) fn snapshot(
        &self,
        limits: ChannelLimits,
        in_flight: InFlightReading,
    ) -> ChannelObservation {
        let latency_counts = self.latency_ms.counts();
        let traffic = |slot: usize| TrafficCounts {
            requests: self.traffic_requests[slot],
            tokens: self.traffic_tokens[slot],
        };
        let end = |slot: usize| self.batch_end[slot];
        let ratio = |part: f64| {
            if in_flight.observed_ms > 0.0 {
                part / in_flight.observed_ms
            } else {
                0.0
            }
        };
        let as_u64 = |v: usize| u64::try_from(v).unwrap_or(u64::MAX);
        ChannelObservation {
            max_concurrency: limits.max_concurrency.map(as_u64),
            max_batch_size: limits.max_batch_size.map(as_u64),
            max_batch_chars: limits.max_batch_chars.map(as_u64),
            latency_ms_p50: quantile(LATENCY_BOUNDS_MS, latency_counts, 0.50),
            latency_ms_p95: quantile(LATENCY_BOUNDS_MS, latency_counts, 0.95),
            latency_ms_sum: self.latency_ms.sum(),
            latency_ms_buckets: buckets(LATENCY_BOUNDS_MS, latency_counts),
            batch_items_buckets: buckets(BATCH_ITEM_BOUNDS, self.batch_items.counts()),
            batch_items_sum: self.batch_items.sum(),
            batch_chars_sum: self.batch_chars,
            batch_end: BatchEndCounts {
                full_items: end(BatchEnd::FullItems.slot()),
                full_chars: end(BatchEnd::FullChars.slot()),
                queue_drained: end(BatchEnd::QueueDrained.slot()),
                retry_split: end(BatchEnd::RetrySplit.slot()),
            },
            in_flight_integral_ms: in_flight.integral_ms,
            busy_ms: in_flight.busy_ms,
            saturated_ms: in_flight.saturated_ms,
            observed_ms: in_flight.observed_ms,
            avg_in_flight: ratio(in_flight.integral_ms),
            busy_ratio: ratio(in_flight.busy_ms),
            peak_in_flight: as_u64(in_flight.peak),
            traffic: TrafficBreakdown {
                index_content: traffic(EmbedTraffic::IndexContent.slot()),
                index_path: traffic(EmbedTraffic::IndexPath.slot()),
                query: traffic(EmbedTraffic::Query.slot()),
            },
            hedge: self.hedge.clone(),
        }
    }
}

/// 查询嵌入对冲（`EMBED_QUERY_HEDGE_MS`）的一次事件。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HedgeEvent {
    /// 本渠道的主请求超过阈值，对冲请求已发往另一渠道。
    Triggered,
    /// 本渠道的主请求超过阈值，但此刻没有可放行（或一次装不下整批）的其它渠道，没有对冲。
    Skipped,
    /// 已对冲的主请求仍先成功返回。
    PrimaryWon,
    /// 本渠道作为对冲方发出了请求。
    Sent,
    /// 本渠道的对冲请求先成功返回、胜出。
    Won,
}

/// 查询嵌入对冲计数（只有开启 `EMBED_QUERY_HEDGE_MS` 的嵌入渠道会非零）。主请求一方记
/// `triggered` / `skipped` / `primary_won`，对冲一方记 `sent` / `won`；被另一方抢先而取消的请求
/// 不记成功也不记失败（渠道没有出错），它仍计入 `requests`。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct HedgeCounts {
    pub triggered: u64,
    pub skipped: u64,
    pub primary_won: u64,
    pub sent: u64,
    pub won: u64,
}

/// 渠道生效的限制（已按「渠道 → 环境变量默认值」回落）。
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ChannelLimits {
    pub(crate) max_concurrency: Option<usize>,
    pub(crate) max_batch_size: Option<usize>,
    pub(crate) max_batch_chars: Option<usize>,
}

/// 各装批结束原因的请求数（四者之和 = `requests`）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct BatchEndCounts {
    /// 达到单请求条数上限。
    pub full_items: u64,
    /// 达到单请求字符上限。
    pub full_chars: u64,
    /// 队列取完（一次调用的尾批或本身不满一批）。
    pub queue_drained: u64,
    /// 失败后重发 / 重拆的批。
    pub retry_split: u64,
}

/// 一类流量的 HTTP 请求数（含失败重试）与成功响应里的 token 数。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct TrafficCounts {
    pub requests: u64,
    pub tokens: u64,
}

/// 按流量类型分开的请求数与 token。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct TrafficBreakdown {
    /// 建索引：chunk 正文。
    pub index_content: TrafficCounts,
    /// 建索引：路径文档。
    pub index_path: TrafficCounts,
    /// 检索：查询向量（重排渠道的请求也记在这里）。
    pub query: TrafficCounts,
}

/// 渠道观测快照（`ChannelRuntimeStats` 之外新增的字段）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct ChannelObservation {
    /// 生效的同时在途请求上限（嵌入渠道未设置时已回落 `EMBED_MAX_CONCURRENCY`）；`None` = 不限。
    pub max_concurrency: Option<u64>,
    /// 生效的单请求条数上限（嵌入渠道未设置时已回落 `EMBED_MAX_BATCH_SIZE`）；`None` = 不拆分。
    pub max_batch_size: Option<u64>,
    /// 生效的单请求字符上限（嵌入渠道未设置时已回落 `EMBED_MAX_BATCH_CHARS`）；重排渠道为 `None`。
    pub max_batch_chars: Option<u64>,
    /// 成功请求耗时（发出到解析完响应）的 p50 / p95 估计，毫秒，固定桶内线性插值；还没有成功请求时为 `None`。
    pub latency_ms_p50: Option<f64>,
    pub latency_ms_p95: Option<f64>,
    /// 成功请求耗时之和（毫秒）；除以 `successes` 得平均耗时。
    pub latency_ms_sum: u64,
    pub latency_ms_buckets: Vec<HistogramBucket>,
    /// 每个真实 HTTP 请求（含失败重试）的条数分布。
    pub batch_items_buckets: Vec<HistogramBucket>,
    /// 全部 HTTP 请求的条数之和、字符数之和（重排渠道不统计字符，为 0）；除以 `requests` 得平均装载。
    pub batch_items_sum: u64,
    pub batch_chars_sum: u64,
    /// 装批结束原因计数。
    pub batch_end: BatchEndCounts,
    /// 在途数对时间的积分（请求·毫秒）。
    pub in_flight_integral_ms: f64,
    /// 有在途请求的累计毫秒数。
    pub busy_ms: f64,
    /// 在途数达到 `max_concurrency` 的累计毫秒数（不限并发时为 0）。
    pub saturated_ms: f64,
    /// 统计起点（进程启动或上次热加载重建渠道池）至今的毫秒数。
    pub observed_ms: f64,
    /// 平均在途数 = `in_flight_integral_ms / observed_ms`。
    pub avg_in_flight: f64,
    /// 繁忙占比 = `busy_ms / observed_ms`。
    pub busy_ratio: f64,
    pub peak_in_flight: u64,
    pub traffic: TrafficBreakdown,
    /// 查询嵌入对冲计数（新增字段；未开启对冲时全为 0）。
    pub hedge: HedgeCounts,
}

/// `GET /admin/model-groups/runtime` 的每渠道一项：原有统计字段与新增观测字段平铺在同一层 JSON 里，
/// 原有字段的名字、类型与含义都不变。
#[derive(Debug, Clone, Default, Serialize)]
pub struct ChannelRuntimeReport {
    #[serde(flatten)]
    pub stats: ChannelRuntimeStats,
    #[serde(flatten)]
    pub observation: ChannelObservation,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_buckets_are_inclusive_upper_bounds() {
        let mut h = FixedHistogram::new(BATCH_ITEM_BOUNDS);
        for v in [1, 2, 3, 24, 25, 25, 26, 1000] {
            h.observe(v);
        }
        let counts = h.counts().to_vec();
        let at = |le: u64| counts[BATCH_ITEM_BOUNDS.iter().position(|&b| b == le).unwrap()];
        assert_eq!((at(1), at(2), at(4)), (1, 1, 1));
        assert_eq!((at(24), at(25), at(32)), (1, 2, 1));
        assert_eq!(*counts.last().unwrap(), 1, "1000 进溢出桶");
        assert_eq!(h.sum(), 1 + 2 + 3 + 24 + 25 + 25 + 26 + 1000);
        let b = buckets(BATCH_ITEM_BOUNDS, &counts);
        assert_eq!(b.len(), BATCH_ITEM_BOUNDS.len() + 1);
        assert_eq!(b.last().unwrap().le, None);
    }

    #[test]
    fn quantile_interpolates_within_bucket() {
        let bounds = &[100, 200, 400];
        let close = |got: Option<f64>, want: f64| {
            assert!(
                got.is_some_and(|g| (g - want).abs() < 1e-9),
                "{got:?} != {want}"
            );
        };
        assert_eq!(quantile(bounds, &[0, 0, 0, 0], 0.5), None);
        // 10 个样本都在 (100, 200]：p50 在桶中点，p95 接近上界。
        close(quantile(bounds, &[0, 10, 0, 0], 0.5), 150.0);
        close(quantile(bounds, &[0, 10, 0, 0], 0.95), 195.0);
        // 一半在 [0,100]，一半在 (200,400]：p50 落在第一个桶的上界，p95 在第三个桶里。
        close(quantile(bounds, &[5, 0, 5, 0], 0.5), 100.0);
        close(quantile(bounds, &[5, 0, 5, 0], 0.95), 380.0);
        // 落在溢出桶：返回最后一个有限上界。
        close(quantile(bounds, &[0, 0, 0, 3], 0.5), 400.0);
    }

    #[test]
    fn in_flight_clock_integrates_busy_and_saturated_time() {
        let t0 = Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        let mut clock = InFlightClock::new(t0);
        // 0–100ms 空闲；100ms 起 1 个在途；200ms 起 2 个（= 上限 2）；400ms 降到 1；500ms 归零。
        clock.advance(at(100), 0, Some(2));
        clock.note(1);
        clock.advance(at(200), 1, Some(2));
        clock.note(2);
        clock.advance(at(400), 2, Some(2));
        clock.note(1);
        // 旧时间戳被忽略，不回拨。
        clock.advance(at(300), 1, Some(2));
        clock.advance(at(500), 1, Some(2));
        clock.note(0);
        let r = clock.reading(at(1000), 0, Some(2));
        assert_eq!(r.integral_ms, 100.0 + 400.0 + 100.0);
        assert_eq!(r.busy_ms, 400.0);
        assert_eq!(r.saturated_ms, 200.0);
        assert_eq!(r.observed_ms, 1000.0);
        assert_eq!(r.peak, 2);
        // 读数包含尚未结算的最后一段，且不改变自身。
        let mut open = InFlightClock::new(t0);
        open.note(3);
        let r = open.reading(at(10), 3, None);
        assert_eq!(
            (r.integral_ms, r.busy_ms, r.saturated_ms),
            (30.0, 10.0, 0.0)
        );
        assert_eq!(open.reading(at(10), 3, None), r);
    }

    #[tokio::test]
    async fn traffic_scope_defaults_to_index_content() {
        assert_eq!(index_traffic(), EmbedTraffic::IndexContent);
        let inner = with_embed_traffic(EmbedTraffic::IndexPath, async { index_traffic() }).await;
        assert_eq!(inner, EmbedTraffic::IndexPath);
        assert_eq!(index_traffic(), EmbedTraffic::IndexContent);
    }

    #[test]
    fn report_flattens_new_fields_next_to_existing_ones() {
        let report = ChannelRuntimeReport {
            stats: ChannelRuntimeStats {
                credential_id: 3,
                requests: 7,
                tokens: 99,
                ..Default::default()
            },
            observation: ChannelObserver::default().snapshot(
                ChannelLimits {
                    max_concurrency: Some(4),
                    max_batch_size: Some(25),
                    max_batch_chars: Some(32_000),
                },
                InFlightClock::new(Instant::now()).reading(Instant::now(), 0, Some(4)),
            ),
        };
        let v = serde_json::to_value(&report).unwrap();
        // 原有字段原样保留在顶层。
        for key in [
            "credential_id",
            "kind",
            "group_id",
            "name",
            "requests",
            "successes",
            "rate_limited",
            "failures",
            "in_flight",
            "cooldown_seconds",
            "tokens",
        ] {
            assert!(v.get(key).is_some(), "缺少原有字段 {key}");
        }
        assert_eq!(
            (v["credential_id"].as_i64(), v["requests"].as_u64()),
            (Some(3), Some(7))
        );
        assert_eq!(v["max_concurrency"], 4);
        assert_eq!(v["max_batch_size"], 25);
        assert_eq!(v["max_batch_chars"], 32_000);
        assert!(v["latency_ms_p50"].is_null());
        assert_eq!(v["batch_end"]["full_items"], 0);
        assert_eq!(v["traffic"]["index_path"]["requests"], 0);
        assert!(v["avg_in_flight"].is_number() && v["busy_ratio"].is_number());
        assert_eq!(v["hedge"]["triggered"], 0);
        assert_eq!(v["hedge"]["won"], 0);
    }

    #[test]
    fn hedge_events_are_counted_per_kind() {
        let mut observer = ChannelObserver::default();
        for event in [
            HedgeEvent::Triggered,
            HedgeEvent::Triggered,
            HedgeEvent::Skipped,
            HedgeEvent::PrimaryWon,
            HedgeEvent::Sent,
            HedgeEvent::Won,
        ] {
            observer.record_hedge(event);
        }
        let snap = observer.snapshot(
            ChannelLimits::default(),
            InFlightClock::new(Instant::now()).reading(Instant::now(), 0, None),
        );
        assert_eq!(
            snap.hedge,
            HedgeCounts {
                triggered: 2,
                skipped: 1,
                primary_won: 1,
                sent: 1,
                won: 1,
            }
        );
        // 对冲事件不改请求数（请求数只由派发记）。
        assert_eq!(observer.requests(), 0);
    }
}
