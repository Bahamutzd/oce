//! 标识符「出现位置」召回（grep 式）：在 chunk 正文上做大小写不敏感的子串匹配，含引用。
//!
//! 为什么不直接 `LIKE '%X%'`：openidea（4.5 万 chunk / 82 MB 正文）上单个标识符的 SQLite `LIKE` 扫描
//! 约 400–700 ms，多标识符线性叠加，PostgreSQL `ILIKE` 更慢；部署的 2 核服务器上单个标识符 100–180 ms。
//! 为什么不做内存倒排：openidea 的「标识符→chunk」整词倒排粗估 30 MB 以上，超出常驻内存预算（≤ 5 MB）。
//!
//! 这里用一份**派生的按位切片（bit-sliced）trigram 签名**：每个 chunk 一个 4096 位签名（正文 ASCII 小写化后
//! 所有不含空白的 3 字节窗口各置一位），按 4096 个 chunk 一段，把「每个 chunk 的 4096 位」转置成
//! 「每一位一列、每列 4096 位（512 字节）」存进 `ident_sig_cols`。查询词的 trigram 只对应几列，
//! 把这几列按位与起来就是候选 chunk，读取量只有 `查询位数 × 段数 × 512 B`（openidea 约 11 段，几十 KB），
//! 而不是整张签名表（openidea 约 23 MB）。流程：
//! 1. 读查询需要的列 -> 按位与得到候选（无漏判，只有少量误判）；
//! 2. 候选 content_hash 经 `blob_chunks` 映射到 scope 内的出现位置；
//! 3. 只读回候选 chunk 的正文，在 Rust 里精确验证并打分（同时识别注解「处理用法」）。
//!
//! 生命周期（跨进程一致）：签名表和一行水位（`ident_sig_meta.watermark` = 已覆盖的 `MAX(blob_chunks.id)`）
//! 都在数据库里。
//! - 启动：服务开始监听前 [`SqlIdentSearchStore::sync_now`] 同步补齐（已索引的仓库首次全量构建，之后只比水位）；
//! - 每次需要本通道的查询：先取廉价指纹 `MAX(blob_chunks.id)` 与水位比较；有新增就同步增量补齐（有等待上限），
//!   别的进程（上传/worker/其它副本）写入的新 chunk 因此一定能被看到；
//! - 删除（GC）只留下无害的多余签名（候选验证时读不到正文、scope 过滤也会挡掉），多余过多或水位回退时
//!   在后台整体重建：新签名写入新的段号，完成后才删旧的，重建期间继续使用旧索引；
//! - 未就绪（首次构建中、增量超过等待上限、表不可用）：结果里带 `index_pending`，上层在输出最前面明确提示，
//!   **不会**悄悄退回别的路径。
//!
//! 签名表是纯派生数据：不进迁移（`CREATE TABLE IF NOT EXISTS`）、不碰写入路径。

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use oce_core::OceResult;
use oce_core::ports::IdentSearchStore;
use oce_core::search::{IdentRecall, IdentTerm, SearchHit};
use oce_db::{DbPool, MAX_BIND_PARAMS};
use sqlx::{QueryBuilder, Row};
use tokio::sync::{Notify, OnceCell};
use tracing::{debug, info, warn};

use crate::conn::{IN_BATCH, batches, on, shrink, shrink_idle, with_pool_conn};
use crate::ident_rank::{
    AnnotationEvidence, Group, IdentFeature, Needle, SIG_BITS_N, SIG_BYTES, Scored,
    annotation_evidence, annotation_noise_mask, build_groups, chunk_score, handler_mask,
    is_selective, mark_defined_annotations, noise_free_weights, parse_needles, reserve_picks,
    score_content, select, selectivity_weight, signature,
};

const SEGS: &str = "ident_sig_segs";
const COLS: &str = "ident_sig_cols";
const META: &str = "ident_sig_meta";
/// 每段 chunk 数；一列 = 一位签名在这一段里 4096 个 chunk 上的取值（512 字节）。
const SEG_CHUNKS: usize = 4096;
const COL_WORDS: usize = SEG_CHUNKS / 64;
const COL_BYTES: usize = SEG_CHUNKS / 8;
/// 列键 = 段号 × `COL_STRIDE` + 位号。
const COL_STRIDE: i64 = SIG_BITS_N as i64;
/// 每个「处理/定义」分组最多收集的候选 chunk。
const HANDLER_GROUP_CAP: usize = 300;
/// 其它语言（C#/TS）的定义/处理用法分组最多收集的候选 chunk（真命中通常只有个位数）。
const AUX_GROUP_CAP: usize = 100;
/// 全部辅助分组合计最多进入正文验证的候选数（各分组轮流取），给普通分组留足验证名额。
const AUX_TOTAL_CAP: usize = 300;
/// 每个普通分组最多收集的候选 chunk。
const BASE_GROUP_CAP: usize = 250;
/// 强注解标识符（`@X`）的普通分组验证上限：处理类可能排在候选很靠后的位置，
/// 签名命中数不超过它就全部验证，避免处理用法 chunk 落在未验证部分。
const STRONG_CAP: usize = 1_000;
/// 普通分组签名命中数超过这个值就算「常见词」：只取前 [`COMMON_CAP`] 个候选做验证
/// （它权重低、本来就不参与保底，处理用法由「处理/定义」分组单独找），避免常见词把验证成本拉满。
const COMMON_THRESHOLD: usize = 300;
const COMMON_CAP: usize = 150;
/// 进入正文验证的 chunk 上限（scope 内、去重后）。
/// 短标识符（只有一个 trigram，如 `SM4`）的签名误判率高，候选里真命中占比低：多验证一些，免得漏掉。
const SHORT_CAP: usize = 1_500;
const MAX_VERIFY: usize = 2_500;
/// 一次查询最多映射多少个候选到 blob（含范围外的），给总耗时设上界。
const LOCATE_MAX: usize = 20_000;
/// 范围内候选不足时的加深倍数。
const SCOPE_DEPTH: usize = 6;
/// 映射到 blob 出现位置时每批 content_hash 数。
const LOCATE_BATCH: usize = 1_000;
/// 读正文每批 content_hash 数。
const FETCH_BATCH: usize = 500;
/// 读列时每批列键数。
const COL_BATCH: usize = 4_000;
/// 同步时每次从 chunks 表读取的 content_hash 个数。
const SYNC_PAGE: i64 = 2_000;
/// 增量同步时每个 id 窗口覆盖的 blob_chunks id 个数。
const ID_WINDOW: i64 = 20_000;
/// 同步时凑够多少个缺失 chunk 就读正文、算签名。
const SYNC_FLUSH: usize = 512;
/// 签名条目数超过「现有 chunk 数 ×（1 + 1/REBUILD_WASTE_DIV）+ REBUILD_SLACK」时整体重建（旧索引继续可用）。
/// 增量同步只追加新内容，多余条目只剩被删 chunk 的残留：它们占扫描的候选名额、拖慢扫描与定位，
/// 积到约四分之一就重建一次（6 万 chunk 时约 25 秒的后台 CPU）。
const REBUILD_WASTE_DIV: i64 = 4;
const REBUILD_SLACK: i64 = 1_000;
/// 一次召回里扫描签名的最多次数（段在扫描期间被整体重建替换时重扫）。
const SCAN_ATTEMPTS: usize = 3;
/// 元数据键：整体重建进行中时新一代的起始段号。扫描不看段号不小于它的段（做到一半的新一代与旧一代同时可见
/// 会重复计数、挤掉候选名额）；切换（删旧一代）与撤掉这个键在同一事务里。
const REBUILD_FROM: &str = "rebuild_from";
/// 默认的就绪等待上限。
const DEFAULT_READY_WAIT: Duration = Duration::from_secs(2);
/// 同步锁租约（秒）：持有者每处理一批就续租，进程崩溃后最多这么久被别人接管。
const LOCK_LEASE_SECS: i64 = 30;
const DEFAULT_LOCK_WAIT: Duration = Duration::from_secs(60);
/// 默认的迟到提交检查间隔。
const GAP_CHECK_INTERVAL: Duration = Duration::from_secs(10);
/// 一次召回超过这么久就按 info 记分阶段耗时（否则 debug）；进程内第一次召回总是按 info 记，
/// 用来对照「重启后首问」与稳态的差别。
const SLOW_SEARCH_LOG: Duration = Duration::from_millis(500);
/// 页预热时每条语句覆盖的 rowid 个数：正文表一段约几 MB，单条语句占用池连接不超过几十毫秒。
const WARM_ROWS: i64 = 2_048;

/// 一次召回的分阶段耗时（日志用）。
#[derive(Debug, Default)]
struct Phases {
    scan: Duration,
    locate: Duration,
    fetch: Duration,
    /// 扫描轮数（范围内候选不足时会加深再扫一次）。
    rounds: usize,
    /// 进入正文验证的候选 chunk 数。
    verified: usize,
    /// 读回的正文字节数（验证 + 最终命中）。
    fetched_bytes: usize,
}

/// 标识符通道数据页预热（[`SqlIdentSearchStore::warm_pages`]）的结果。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdentWarmPages {
    /// 预读的表数与执行的语句数。
    pub tables: usize,
    pub statements: usize,
    /// 扫过的行数与正文（含溢出页）字节数。
    pub rows: i64,
    pub content_bytes: i64,
    pub elapsed: Duration,
    /// 未执行的原因（非 SQLite、签名表不可用）。
    pub skipped: Option<String>,
}

type Hash = [u8; 32];

fn hash_of(hex_str: &str) -> Option<Hash> {
    let mut out = [0u8; 32];
    hex::decode_to_slice(hex_str, &mut out).ok()?;
    Some(out)
}

fn infra(error: sqlx::Error) -> oce_core::OceError {
    oce_core::OceError::infra(error)
}

#[derive(Clone)]
pub struct SqlIdentSearchStore {
    inner: Arc<Inner>,
}

struct Inner {
    pool: DbPool,
    ready_wait: Duration,
    table_ready: OnceCell<()>,
    syncing: AtomicBool,
    /// 发现了遗留重建标记、恢复重建还没成功：期间查询一律提示未就绪（见 `ensure_fresh`）。
    recovering: AtomicBool,
    /// 本进程已确认覆盖到的 `MAX(blob_chunks.id)`；`i64::MIN` 表示尚未确认。
    synced_fp: AtomicI64,
    /// 同步任务结束（无论成败）时唤醒等待者。
    done: Notify,
    /// 最近一次同步失败的原因（成功后清空），等待者据此立即放弃等待。
    last_error: std::sync::Mutex<Option<String>>,
    /// 等待别的进程的同步锁的上限。
    lock_wait: Duration,
    /// 本进程持有的同步锁令牌（`ident_sig_meta` 里 `lock` 行的值）。
    lease: std::sync::Mutex<Option<i64>>,
    /// 「水位以内是否出现迟到提交的行」检查的最小间隔。
    gap_check_interval: Duration,
    last_gap_check: std::sync::Mutex<Option<std::time::Instant>>,
    /// 本进程是否已经记过一次召回的分阶段耗时（首问总是按 info 记）。
    first_search_logged: AtomicBool,
}

/// 一个标识符「普通分组」的扫描结果。
struct BaseList {
    /// 签名命中的候选（最多收集 `limit * depth` 个，含范围外的）。
    hashes: Vec<Hash>,
    /// 签名命中总数（全库，含少量误判）。
    total: usize,
    /// 按 scope 过滤之后最多验证多少个。
    limit: usize,
}

struct ScanOut {
    handler: Vec<Vec<Hash>>,
    /// 其它语言的定义/处理用法分组：排在 `handler` 之后，合计受 [`AUX_TOTAL_CAP`] 限制。
    aux: Vec<Vec<Hash>>,
    /// 收集深度（范围外命中多时加深），`union` 按它放大辅助分组的合计上限。
    depth: usize,
    base: Vec<Option<BaseList>>,
}

/// 各列表轮流取（第 k 轮取每个列表的第 k 个），跳过已有的，新增至多 `budget` 个。
fn round_robin<'a>(
    lists: impl Iterator<Item = Vec<&'a Hash>>,
    seen: &mut HashSet<Hash>,
    out: &mut Vec<Hash>,
    budget: usize,
) {
    let lists: Vec<Vec<&Hash>> = lists.collect();
    let longest = lists.iter().map(Vec::len).max().unwrap_or(0);
    let mut added = 0;
    for k in 0..longest {
        for list in &lists {
            if added >= budget {
                return;
            }
            if let Some(h) = list.get(k) {
                if seen.insert(**h) {
                    out.push(**h);
                    added += 1;
                }
            }
        }
    }
}

impl ScanOut {
    /// 去重后的全部候选：先处理/定义分组，再把各标识符的普通分组**轮流交错**。
    /// 交错是为了让后面的全局定位上限（`LOCATE_MAX`）按组均分：按组依次拼接会让前几个标识符
    /// （尤其是短标识符）的范围外命中吃光上限，后面的标识符完全失去定位机会。
    fn union(&self) -> Vec<Hash> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for h in self.handler.iter().flatten() {
            if seen.insert(*h) {
                out.push(*h);
            }
        }
        let longest = self
            .base
            .iter()
            .flatten()
            .map(|b| b.hashes.len())
            .max()
            .unwrap_or(0);
        for k in 0..longest {
            for b in self.base.iter().flatten() {
                if let Some(h) = b.hashes.get(k) {
                    if seen.insert(*h) {
                        out.push(*h);
                    }
                }
            }
        }
        // 辅助分组排在最后：前面的顺序与没有辅助分组时完全一致，全局上限只会截掉辅助候选。
        round_robin(
            self.aux.iter().map(|l| l.iter().collect()),
            &mut seen,
            &mut out,
            AUX_TOTAL_CAP * self.depth,
        );
        out
    }

    /// 按 scope 过滤后截断并排序：先「处理/定义」类分组，再把各标识符的普通分组轮流交错，最后是其它语言的辅助分组。
    /// 返回 (候选, 每个标识符在 scope 内估计的命中总数, 每个标识符实际取的候选数, 是否因范围外命中占位而不足)。
    fn order(&self, in_scope: &HashSet<Hash>) -> (Vec<Hash>, Vec<usize>, Vec<usize>, bool) {
        let mut seen: HashSet<Hash> = HashSet::new();
        let mut ordered: Vec<Hash> = Vec::new();
        for list in &self.handler {
            for h in list
                .iter()
                .filter(|h| in_scope.contains(*h))
                .take(HANDLER_GROUP_CAP)
            {
                if seen.insert(*h) {
                    ordered.push(*h);
                }
            }
        }
        let mut est_total = vec![0usize; self.base.len()];
        let mut taken = vec![0usize; self.base.len()];
        let mut shortfall = false;
        let filtered: Vec<Vec<Hash>> = self
            .base
            .iter()
            .enumerate()
            .map(|(i, b)| {
                let Some(b) = b else { return Vec::new() };
                let kept: Vec<Hash> = b
                    .hashes
                    .iter()
                    .filter(|h| in_scope.contains(*h))
                    .copied()
                    .collect();
                let truncated = b.hashes.len() < b.total;
                est_total[i] = if truncated && !b.hashes.is_empty() {
                    kept.len() * b.total / b.hashes.len()
                } else {
                    kept.len()
                };
                taken[i] = kept.len().min(b.limit);
                if truncated && kept.len() < b.limit {
                    shortfall = true;
                }
                kept
            })
            .collect();
        let longest = filtered.iter().map(Vec::len).max().unwrap_or(0);
        for k in 0..longest {
            for (i, list) in filtered.iter().enumerate() {
                let limit = self.base[i].as_ref().map_or(0, |b| b.limit);
                if k >= limit {
                    continue;
                }
                if let Some(h) = list.get(k) {
                    if seen.insert(*h) {
                        ordered.push(*h);
                    }
                }
            }
        }
        // 辅助分组排在最后，只用剩下的正文验证名额（`MAX_VERIFY` 截断只会截掉它们）。
        round_robin(
            self.aux.iter().map(|l| {
                l.iter()
                    .filter(|h| in_scope.contains(*h))
                    .take(AUX_GROUP_CAP)
                    .collect()
            }),
            &mut seen,
            &mut ordered,
            AUX_TOTAL_CAP,
        );
        (ordered, est_total, taken, shortfall)
    }
}

/// 一次出现位置：(blob_name, path, start_line, end_line)。
type Occurrence = (String, String, u32, u32);

impl SqlIdentSearchStore {
    pub fn new(pool: DbPool) -> Self {
        Self {
            inner: Arc::new(Inner {
                pool,
                ready_wait: DEFAULT_READY_WAIT,
                table_ready: OnceCell::new(),
                syncing: AtomicBool::new(false),
                recovering: AtomicBool::new(false),
                synced_fp: AtomicI64::new(i64::MIN),
                done: Notify::new(),
                last_error: std::sync::Mutex::new(None),
                lock_wait: DEFAULT_LOCK_WAIT,
                lease: std::sync::Mutex::new(None),
                gap_check_interval: GAP_CHECK_INTERVAL,
                last_gap_check: std::sync::Mutex::new(None),
                first_search_logged: AtomicBool::new(false),
            }),
        }
    }

    /// 查询时等待签名补齐的上限（超过则带 `index_pending` 返回）。需在共享前调用。
    pub fn with_ready_wait(mut self, wait: Duration) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.ready_wait = wait;
        }
        self
    }

    /// 等待别的进程同步锁的上限（测试用）。需在共享前调用。
    pub fn with_lock_wait(mut self, wait: Duration) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.lock_wait = wait;
        }
        self
    }

    /// 迟到提交检查的最小间隔（测试用）。需在共享前调用。
    pub fn with_gap_check_interval(mut self, interval: Duration) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.gap_check_interval = interval;
        }
        self
    }

    /// 同步补齐签名并返回新写入的签名数；启动预热、签名跟随与测试使用。删除留下的残留条目过多时顺带整体重建。
    /// 失败时返回错误：调用方只记日志，后续查询会再次尝试，并在未就绪时明确提示。
    pub async fn sync_now(&self) -> OceResult<usize> {
        if !self.ensure_table().await {
            return Ok(0);
        }
        self.inner.run_sync(true).await
    }

    /// 扫描会看的段号（不含整体重建中未发布的新一代）。测试用。
    #[cfg(test)]
    pub(crate) async fn published_segments(&self) -> Vec<i64> {
        self.inner
            .seg_list()
            .await
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect()
    }

    /// 开始监听之前的同步：只做查询正确性需要的部分（首次构建、迟到提交后的重建、增量补齐），
    /// 残留条目的整理留给监听后的启动预热与定期核对，不让升级后的首次启动等一次整体重建。
    pub async fn sync_before_listen(&self) -> OceResult<usize> {
        if !self.ensure_table().await {
            return Ok(0);
        }
        self.inner.run_sync(false).await
    }

    /// 签名是否落后于数据库当前指纹：落后时返回当前指纹 `Some(fp)`（调用方决定何时 [`Self::sync_now`]）。
    /// 别的进程已经补齐（水位等于指纹）时顺带确认并返回 `None`。只读两个廉价的标量；后台跟随任务定期调用，
    /// 让新写入的 chunk 在查询到来之前就补进签名，查询不必在 `ensure_fresh` 里等待。
    pub async fn pending_fingerprint(&self) -> OceResult<Option<i64>> {
        if !self.ensure_table().await {
            return Ok(None);
        }
        let fp = self.inner.fingerprint().await?;
        if self.inner.synced_fp.load(Ordering::Acquire) == fp {
            return Ok(None);
        }
        if self.inner.read_watermark().await? == Some(fp) {
            self.inner.synced_fp.store(fp, Ordering::Release);
            return Ok(None);
        }
        Ok(Some(fp))
    }

    /// 预读标识符召回会碰到的数据库页（仅 SQLite），让重启后的第一次召回不必逐页冷读磁盘。
    ///
    /// 一次召回要读：签名段与查询位对应的签名列（`ident_sig_segs` / `ident_sig_cols`）、候选 chunk 的出现位置
    /// （`blob_chunks` 的 content_hash 索引与行、`blobs` 的主键索引与路径）、最多 2500 个候选的正文（`chunks`，
    /// 长正文在溢出页）。这些都是随机读：SQLite 自己的页缓存每连接只有约 2 MB（且静默后释放），稳态靠的是
    /// 操作系统页缓存；进程重启（尤其启动时加载向量库要读几百 MB 文件）之后它们多半已被换出，第一问要付全部随机读。
    /// 这里按 rowid 分段顺序扫这几张表（大列取 `length` 迫使读溢出页）、再整段计数它们的每个索引，
    /// 把页读进操作系统缓存；每条语句之后让出 `pause`，不长时间占用池连接。只读，不改变任何数据与查询结果。
    pub async fn warm_pages(&self, pause: Duration) -> OceResult<IdentWarmPages> {
        let started = Instant::now();
        let mut report = IdentWarmPages::default();
        let DbPool::Sqlite(pool) = &self.inner.pool else {
            report.skipped = Some("非 SQLite（数据库服务自有缓存）".to_owned());
            return Ok(report);
        };
        if !self.ensure_table().await {
            report.skipped = Some("签名表不可用".to_owned());
            return Ok(report);
        }
        // (表, 需要读出的大列)：TEXT 的 length 要数字符所以会读出正文；BLOB 的 length 可能只看记录头，
        // 拼接空串才会真正读出溢出页。
        let tables: [(&str, Option<&str>); 5] = [
            (SEGS, Some("LENGTH(hashes || '')")),
            (COLS, None),
            ("blob_chunks", None),
            ("blobs", None),
            ("chunks", Some("LENGTH(content)")),
        ];
        for (table, column) in tables {
            let max: Option<i64> = sqlx::query_scalar(&format!("SELECT MAX(rowid) FROM {table}"))
                .fetch_one(pool)
                .await
                .map_err(infra)?;
            let measure = column.unwrap_or("0");
            let sql = format!(
                "SELECT CAST(COUNT(*) AS BIGINT), CAST(COALESCE(SUM({measure}), 0) AS BIGINT) \
                 FROM {table} WHERE rowid > ? AND rowid <= ?"
            );
            let mut lo = 0i64;
            while let Some(max) = max.filter(|m| lo < *m) {
                let hi = lo.saturating_add(WARM_ROWS).min(max);
                let (rows, bytes): (i64, i64) = sqlx::query_as(&sql)
                    .bind(lo)
                    .bind(hi)
                    .fetch_one(pool)
                    .await
                    .map_err(infra)?;
                report.rows += rows;
                report.content_bytes += bytes;
                report.statements += 1;
                lo = hi;
                tokio::time::sleep(pause).await;
            }
            // 部分索引（如 `ix_blobs_not_done`）不能无条件 INDEXED BY（没有满足其 WHERE 的查询计划），跳过；
            // 它们只含少数行，查询路径也不用。
            let indexes: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_index_list(?) WHERE \"partial\" = 0")
                    .bind(table)
                    .fetch_all(pool)
                    .await
                    .map_err(infra)?;
            for index in indexes {
                // INDEXED BY 让计数走这个索引的 b-tree，读到它的每一页。预热只是锦上添花：单个索引失败不中断。
                let sql = format!("SELECT COUNT(*) FROM \"{table}\" INDEXED BY \"{index}\"");
                match sqlx::query(&sql).fetch_one(pool).await {
                    Ok(_) => report.statements += 1,
                    Err(error) => debug!(table = %table, index = %index, "跳过索引页预热: {error}"),
                }
                tokio::time::sleep(pause).await;
            }
            report.tables += 1;
        }
        shrink_idle(&self.inner.pool).await;
        report.elapsed = started.elapsed();
        Ok(report)
    }

    /// 建表；只缓存成功：短暂的 SQLITE_BUSY/连接错误不能让通道永久不可用。
    async fn ensure_table(&self) -> bool {
        self.inner
            .table_ready
            .get_or_try_init(|| async {
                let blob = match &self.inner.pool {
                    DbPool::Sqlite(_) => "BLOB",
                    DbPool::Postgres(_) => "BYTEA",
                };
                let statements = [
                    format!(
                        "CREATE TABLE IF NOT EXISTS {SEGS} (seg_id BIGINT PRIMARY KEY, n BIGINT NOT NULL, \
                         hashes {blob} NOT NULL)"
                    ),
                    format!(
                        "CREATE TABLE IF NOT EXISTS {COLS} (ck BIGINT PRIMARY KEY, bits {blob} NOT NULL)"
                    ),
                    format!(
                        "CREATE TABLE IF NOT EXISTS {META} (k TEXT PRIMARY KEY, v BIGINT NOT NULL)"
                    ),
                ];
                for sql in statements {
                    let result = match &self.inner.pool {
                        DbPool::Sqlite(p) => sqlx::query(&sql).execute(p).await.map(|_| ()),
                        DbPool::Postgres(p) => sqlx::query(&sql).execute(p).await.map(|_| ()),
                    };
                    if let Err(error) = result {
                        warn!("标识符签名表不可用（下次查询会重试），出现位置召回将提示未就绪: {error}");
                        return Err(());
                    }
                }
                Ok(())
            })
            .await
            .is_ok()
    }
}

/// 内存里正在构建的一段：已收的 chunk 与转置后的列位图（1 MB）。
struct SegBuilder {
    id: i64,
    hashes: Vec<Hash>,
    cols: Vec<u64>,
}

impl SegBuilder {
    fn new(id: i64) -> Self {
        Self {
            id,
            hashes: Vec::new(),
            cols: vec![0; SIG_BITS_N * COL_WORDS],
        }
    }

    fn is_full(&self) -> bool {
        self.hashes.len() >= SEG_CHUNKS
    }

    fn add(&mut self, hash: Hash, sig: &[u8; SIG_BYTES]) {
        let pos = self.hashes.len();
        let (word, bit) = (pos / 64, 1u64 << (pos % 64));
        for (byte_index, byte) in sig.iter().enumerate() {
            if *byte == 0 {
                continue;
            }
            for k in 0..8 {
                if byte & (1 << k) != 0 {
                    self.cols[(byte_index * 8 + k) * COL_WORDS + word] |= bit;
                }
            }
        }
        self.hashes.push(hash);
    }
}

impl Inner {
    async fn fingerprint(&self) -> OceResult<i64> {
        const SQL: &str = "SELECT CAST(COALESCE(MAX(id), 0) AS BIGINT) AS m FROM blob_chunks";
        let value = match &self.pool {
            DbPool::Sqlite(p) => sqlx::query(SQL).fetch_one(p).await.map(|r| r.try_get("m")),
            DbPool::Postgres(p) => sqlx::query(SQL).fetch_one(p).await.map(|r| r.try_get("m")),
        };
        value.map_err(infra)?.map_err(infra)
    }

    async fn read_watermark(&self) -> OceResult<Option<i64>> {
        self.read_meta("watermark").await
    }

    async fn read_meta(&self, key: &str) -> OceResult<Option<i64>> {
        let sql = format!("SELECT v FROM {META} WHERE k = '{key}'");
        let row = match &self.pool {
            DbPool::Sqlite(p) => sqlx::query(&sql)
                .fetch_optional(p)
                .await
                .map(|r| r.map(|r| r.try_get::<i64, _>("v"))),
            DbPool::Postgres(p) => sqlx::query(&sql)
                .fetch_optional(p)
                .await
                .map(|r| r.map(|r| r.try_get::<i64, _>("v"))),
        }
        .map_err(infra)?;
        row.transpose().map_err(infra)
    }

    /// 写一个元数据键的语句（一个整数参数）。
    fn upsert_meta_sql(&self, key: &str) -> String {
        format!(
            "INSERT INTO {META} (k, v) VALUES ('{key}', {}) \
             ON CONFLICT (k) DO UPDATE SET v = excluded.v",
            self.placeholder(1)
        )
    }

    async fn write_meta(&self, key: &str, value: i64) -> OceResult<()> {
        let sql = self.upsert_meta_sql(key);
        match &self.pool {
            DbPool::Sqlite(p) => sqlx::query(&sql).bind(value).execute(p).await.map(|_| ()),
            DbPool::Postgres(p) => sqlx::query(&sql).bind(value).execute(p).await.map(|_| ()),
        }
        .map_err(infra)
    }

    /// 水位与已覆盖的 blob_chunks 行数一起落库：行数用来发现「水位以内的迟到提交」。
    async fn write_state(&self, watermark: i64, rows: i64) -> OceResult<()> {
        self.write_meta("covered_rows", rows).await?;
        self.write_meta("watermark", watermark).await
    }

    /// `id <= upto` 的 blob_chunks 行数。PostgreSQL 的 BIGSERIAL 分配顺序不等于提交顺序：
    /// 事务 A 先拿到 id=2 还没提交，B 的 id=3 先提交，同步读到 3 就推进水位；A 提交后 MAX 仍是 3。
    /// 行数却会变多，借此发现并整体重建。
    async fn count_upto(&self, upto: i64) -> OceResult<i64> {
        let sql = format!(
            "SELECT CAST(COUNT(*) AS BIGINT) AS n FROM blob_chunks WHERE id <= {}",
            self.placeholder(1)
        );
        let value = match &self.pool {
            DbPool::Sqlite(p) => sqlx::query(&sql)
                .bind(upto)
                .fetch_one(p)
                .await
                .map(|r| r.try_get("n")),
            DbPool::Postgres(p) => sqlx::query(&sql)
                .bind(upto)
                .fetch_one(p)
                .await
                .map(|r| r.try_get("n")),
        };
        value.map_err(infra)?.map_err(infra)
    }

    fn now_secs() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0))
    }

    /// 数据库层的同步锁（`ident_sig_meta` 里一行带租约的 `lock`）：多进程共享数据库时，
    /// 整个同步周期（读水位、写段、写水位）必须串行，否则「按旧指纹构建的旧段」会覆盖别人刚写入的新段，
    /// 而水位却显示已就绪。SQLite 与 PostgreSQL 用同一份 SQL（条件 upsert，原子）。
    async fn acquire_lock(&self) -> OceResult<()> {
        let deadline = tokio::time::Instant::now() + self.lock_wait;
        loop {
            let now = Self::now_secs();
            let token = (now + LOCK_LEASE_SECS) * 1_000_000
                + i64::from(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0, |d| d.subsec_micros()),
                );
            let sql = format!(
                "INSERT INTO {META} (k, v) VALUES ('lock', {}) \
                 ON CONFLICT (k) DO UPDATE SET v = excluded.v WHERE {META}.v < {}",
                self.placeholder(1),
                self.placeholder(2)
            );
            let affected = match &self.pool {
                DbPool::Sqlite(p) => sqlx::query(&sql)
                    .bind(token)
                    .bind(now * 1_000_000)
                    .execute(p)
                    .await
                    .map(|r| r.rows_affected()),
                DbPool::Postgres(p) => sqlx::query(&sql)
                    .bind(token)
                    .bind(now * 1_000_000)
                    .execute(p)
                    .await
                    .map(|r| r.rows_affected()),
            }
            .map_err(infra)?;
            if affected == 1 {
                *self.lease.lock().unwrap_or_else(|p| p.into_inner()) = Some(token);
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(oce_core::OceError::infra("签名同步锁被其它进程占用"));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// 续租；租约已被别人接管（本进程太慢或停顿过久）则放弃本轮同步，避免两个同步者同时写。
    async fn refresh_lease(&self) -> OceResult<()> {
        let Some(token) = *self.lease.lock().unwrap_or_else(|p| p.into_inner()) else {
            return Ok(());
        };
        let new_token = (Self::now_secs() + LOCK_LEASE_SECS) * 1_000_000 + (token % 1_000_000);
        let sql = format!(
            "UPDATE {META} SET v = {} WHERE k = 'lock' AND v = {}",
            self.placeholder(1),
            self.placeholder(2)
        );
        let affected = match &self.pool {
            DbPool::Sqlite(p) => sqlx::query(&sql)
                .bind(new_token)
                .bind(token)
                .execute(p)
                .await
                .map(|r| r.rows_affected()),
            DbPool::Postgres(p) => sqlx::query(&sql)
                .bind(new_token)
                .bind(token)
                .execute(p)
                .await
                .map(|r| r.rows_affected()),
        }
        .map_err(infra)?;
        if affected != 1 {
            return Err(oce_core::OceError::infra(
                "签名同步锁已被其它进程接管，放弃本轮同步",
            ));
        }
        *self.lease.lock().unwrap_or_else(|p| p.into_inner()) = Some(new_token);
        Ok(())
    }

    async fn release_lock(&self) {
        let token = self.lease.lock().unwrap_or_else(|p| p.into_inner()).take();
        let Some(token) = token else { return };
        let sql = format!(
            "DELETE FROM {META} WHERE k = 'lock' AND v = {}",
            self.placeholder(1)
        );
        let _ = match &self.pool {
            DbPool::Sqlite(p) => sqlx::query(&sql).bind(token).execute(p).await.map(|_| ()),
            DbPool::Postgres(p) => sqlx::query(&sql).bind(token).execute(p).await.map(|_| ()),
        };
    }

    fn placeholder(&self, n: usize) -> String {
        match self.pool {
            DbPool::Sqlite(_) => "?".to_owned(),
            DbPool::Postgres(_) => format!("${n}"),
        }
    }

    /// 最后一段的 (段号, 已有 chunk 数)；没有任何段时返回 `None`。
    async fn last_segment(&self) -> OceResult<Option<(i64, usize)>> {
        let sql = format!("SELECT seg_id, n FROM {SEGS} ORDER BY seg_id DESC LIMIT 1");
        macro_rules! one {
            ($pool:expr) => {{
                let row = sqlx::query(&sql)
                    .fetch_optional($pool)
                    .await
                    .map_err(infra)?;
                match row {
                    Some(r) => Some((
                        r.try_get::<i64, _>("seg_id").map_err(infra)?,
                        usize::try_from(r.try_get::<i64, _>("n").map_err(infra)?).unwrap_or(0),
                    )),
                    None => None,
                }
            }};
        }
        Ok(match &self.pool {
            DbPool::Sqlite(p) => one!(p),
            DbPool::Postgres(p) => one!(p),
        })
    }

    /// 单飞执行一次同步；已有同步在跑时等它结束。返回本次写入的签名数。
    /// `compact`：是否在残留条目过多时整体重建（见 [`Self::sync_once`]）。
    async fn run_sync(self: &Arc<Self>, compact: bool) -> OceResult<usize> {
        if self.syncing.swap(true, Ordering::AcqRel) {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.syncing.load(Ordering::Acquire) {
                notified.await;
            }
            return Ok(0);
        }
        let result = match self.acquire_lock().await {
            Ok(()) => {
                let r = self.sync_once(compact).await;
                self.release_lock().await;
                r
            }
            Err(error) => Err(error),
        };
        match &result {
            Ok(_) => {
                *self.last_error.lock().unwrap_or_else(|p| p.into_inner()) = None;
                // 一次完整同步本身就核对过行数（迟到提交检查）：重启后的第一个查询不必再在后台补一次，
                // 免得它与首问抢连接、抢磁盘。
                *self
                    .last_gap_check
                    .lock()
                    .unwrap_or_else(|p| p.into_inner()) = Some(std::time::Instant::now());
            }
            Err(error) => {
                warn!("标识符签名同步失败: {error}");
                *self.last_error.lock().unwrap_or_else(|p| p.into_inner()) =
                    Some(error.to_string());
            }
        }
        self.syncing.store(false, Ordering::Release);
        self.done.notify_waiters();
        result
    }

    fn spawn_sync(self: &Arc<Self>) {
        let inner = self.clone();
        tokio::spawn(async move {
            let _ = inner.run_sync(true).await;
        });
    }

    /// 查询前确认签名已覆盖到数据库当前指纹。`Err(原因)` 表示索引未就绪（上层要明确提示）。
    async fn ensure_fresh(self: &Arc<Self>) -> Result<(), String> {
        if self.recovering.load(Ordering::Acquire) {
            // 遗留重建标记的恢复还没成功（例如作废水位的事务就失败了）：标记之后的段被扫描排除，旧水位又可能
            // 仍与指纹一致，这时放行会静默少召回。恢复成功前一律提示未就绪，并在后台重试。
            if !self.syncing.load(Ordering::Acquire) {
                self.spawn_sync();
            }
            return Err("签名重建未完成，正在重新整体重建".to_owned());
        }
        let fp = self.fingerprint().await.map_err(|e| e.to_string())?;
        if self.synced_fp.load(Ordering::Acquire) == fp {
            // 指纹没变也要隔一段时间核对一次行数：迟到提交的行 id 比水位小，指纹看不出来。
            let due = {
                let mut last = self
                    .last_gap_check
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                let due = last.is_none_or(|t| t.elapsed() >= self.gap_check_interval);
                if due {
                    *last = Some(std::time::Instant::now());
                }
                due
            };
            if due {
                self.spawn_sync();
            }
            return Ok(());
        }
        // 可能是别的进程已经补齐：水位与指纹一致就直接确认。
        let watermark = self.read_watermark().await.map_err(|e| e.to_string())?;
        if watermark == Some(fp) {
            self.synced_fp.store(fp, Ordering::Release);
            return Ok(());
        }
        self.spawn_sync();
        // 水位比指纹大（行被删除、id 回退）时旧索引仍可用，后台重建即可，不必等。
        if watermark.is_some_and(|w| w > fp) {
            return Ok(());
        }
        let deadline = tokio::time::Instant::now() + self.ready_wait;
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.synced_fp.load(Ordering::Acquire) >= fp {
                return Ok(());
            }
            if let Some(error) = self
                .last_error
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
            {
                return Err(format!("签名同步失败: {error}"));
            }
            if !self.syncing.load(Ordering::Acquire) {
                // 同步任务已结束却没推进指纹（指纹又变了）：再起一次。
                self.spawn_sync();
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return Err("签名尚在构建".to_owned());
            }
        }
    }

    async fn sync_once(&self, compact: bool) -> OceResult<usize> {
        // 上一次整体重建没走完（进程退出、出错或租约被接管）：标记还在，扫描只看旧一代。本轮直接完整重建一次
        // （见 [`Self::rebuild`] 的恢复说明）；开始监听之前也做，只在重建被打断后发生。
        let stale_mark = self.read_meta(REBUILD_FROM).await?;
        // 每轮按库里是否还有遗留标记设置：标记被别的进程恢复后撤掉时，本进程不会一直卡在「恢复中」。
        self.recovering
            .store(stale_mark.is_some(), Ordering::Release);
        if let Some(from) = stale_mark {
            warn!(from, "上一次标识符签名重建未完成，重新整体重建");
        }
        let fp = self.fingerprint().await?;
        // 先取行数再读内容：期间才提交的行只会让下次核对偏保守（多一次重建），不会漏。
        let rows_fp = self.count_upto(fp).await?;
        let watermark = self.read_watermark().await?;
        let stored_rows = self.read_meta("covered_rows").await?;
        let (added, rebuilt) = match watermark {
            _ if stale_mark.is_some() => {
                let added = self.rebuild(fp, rows_fp).await?;
                self.recovering.store(false, Ordering::Release);
                (added, true)
            }
            Some(w) if w <= fp => {
                let rows_w = if w == fp {
                    rows_fp
                } else {
                    self.count_upto(w).await?
                };
                if stored_rows.is_some_and(|s| rows_w > s) {
                    // 水位以内出现了迟到提交的行：整体重建（旧索引继续可用）。
                    debug!(
                        rows_w,
                        stored_rows, "水位以内出现迟到提交的行，重建标识符签名"
                    );
                    (self.rebuild(fp, rows_fp).await?, true)
                } else if w == fp {
                    if stored_rows != Some(rows_fp) {
                        // 删除让行数变少：下调，免得之后的迟到提交被旧的大数掩盖。
                        self.write_meta("covered_rows", rows_fp).await?;
                    }
                    (0, false)
                } else {
                    (self.sync_incremental(w, fp, rows_fp).await?, false)
                }
            }
            // 没有水位（首次）或指纹回退（行被删后 id 可能被复用）：整体重建。
            _ => (self.rebuild(fp, rows_fp).await?, true),
        };
        // 删除留下的残留条目过多时整体重建（旧索引继续可用）。没有新行时也核对：GC 删掉大量 chunk 之后，
        // 启动预热或定期的迟到提交检查就会触发，不必等到下一次有新写入。开始监听之前不做（`compact` 为 false）。
        let added = if rebuilt || !compact {
            added
        } else {
            // 增量已经提交：先发布就绪，等着它的查询不必再等后面的整理（整理期间旧一代照常可用）。
            self.synced_fp.store(fp, Ordering::Release);
            self.done.notify_waiters();
            let (entries, live) = self.entry_counts().await?;
            if entries > live + live / REBUILD_WASTE_DIV + REBUILD_SLACK {
                debug!(entries, live, "标识符签名多余条目过多，重建");
                added + self.rebuild(fp, rows_fp).await?
            } else {
                added
            }
        };
        self.synced_fp.store(fp, Ordering::Release);
        shrink_idle(&self.pool).await;
        Ok(added)
    }

    async fn entry_counts(&self) -> OceResult<(i64, i64)> {
        let sql = format!(
            "SELECT CAST(COALESCE((SELECT SUM(n) FROM {SEGS}), 0) AS BIGINT) AS entries, \
             CAST((SELECT COUNT(*) FROM chunks) AS BIGINT) AS live"
        );
        macro_rules! counts {
            ($pool:expr) => {{
                let row = sqlx::query(&sql).fetch_one($pool).await.map_err(infra)?;
                (
                    row.try_get::<i64, _>("entries").map_err(infra)?,
                    row.try_get::<i64, _>("live").map_err(infra)?,
                )
            }};
        }
        Ok(match &self.pool {
            DbPool::Sqlite(p) => counts!(p),
            DbPool::Postgres(p) => counts!(p),
        })
    }

    /// 新增 chunk 总是伴随 `id` 更大的 blob_chunks 行：只处理 `(from, to]` 范围内出现的 content_hash，
    /// 追加到最后一段（段满了开新段）。
    ///
    /// SQLite 上跳过已有 `id <= lo` 的行引用过的内容：写事务串行，`id` 的分配顺序就是提交顺序，水位以内的行
    /// 在补齐时都已存在并被覆盖（前面窗口的行已在本次构建里）；签名条目只在整体重建时删除，重建从 chunks 表
    /// 全量读，所以那份内容的条目一定还在。增量同步改一个文件会让它没变的 chunk 也出现在新 blob 的行里，
    /// 原来每次都重复追加，频繁同步的仓库几天就积出大量重复条目，占满扫描的候选名额、拖慢召回。
    /// PostgreSQL 的 BIGSERIAL 可能晚提交较小的 id，与删除叠加时迟到检查（按行数）看不出来，那里沿用逐窗口
    /// 全部追加（重复条目无害，残留过多时由整体重建收回）。
    ///
    /// 没有新内容时不读写尾段；写回前续租一次，租约已被别的进程接管就放弃本轮（不覆盖它写的段与水位）。
    async fn sync_incremental(&self, from: i64, to: i64, rows: i64) -> OceResult<usize> {
        let dedup = matches!(self.pool, DbPool::Sqlite(_));
        let mut builder: Option<SegBuilder> = None;
        let mut added = 0usize;
        let mut lo = from;
        while lo < to {
            let hi = (lo + ID_WINDOW).min(to);
            let hashes: Vec<String> = with_pool_conn!(&self.pool, conn, {
                on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT DISTINCT bc.content_hash AS content_hash FROM blob_chunks bc WHERE bc.id > ",
                    );
                    qb.push_bind(lo).push(" AND bc.id <= ").push_bind(hi);
                    if dedup {
                        // 内容哈希索引按 (content_hash, rowid) 有序，NOT EXISTS 是一次索引区间探测。
                        qb.push(
                            " AND NOT EXISTS (SELECT 1 FROM blob_chunks o \
                             WHERE o.content_hash = bc.content_hash AND o.id <= ",
                        )
                        .push_bind(lo)
                        .push(")");
                    }
                    let rows = qb.build().fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push(r.try_get::<String, _>("content_hash")?);
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?
            });
            for group in hashes.chunks(SYNC_FLUSH) {
                // 第一次真有新内容时才读回未满的尾段。
                let mut b = match builder.take() {
                    Some(b) => b,
                    None => match self.last_segment().await? {
                        Some((id, n)) if n < SEG_CHUNKS => self.load_segment(id, n).await?,
                        Some((id, _)) => SegBuilder::new(id + 1),
                        None => SegBuilder::new(1),
                    },
                };
                added += self.add_hashes(&mut b, group).await?;
                builder = Some(b);
            }
            lo = hi;
        }
        self.refresh_lease().await?;
        match &builder {
            // 尾段与水位、行数同一事务：中途退出不会出现「段已写、水位还是旧的」而在重试时重复追加。
            Some(b) => self.write_segment(b, Some((to, rows))).await?,
            None => self.write_state(to, rows).await?,
        }
        Ok(added)
    }

    /// 读回一个未满的段（chunk 列表与全部列），继续往里追加。
    async fn load_segment(&self, id: i64, n: usize) -> OceResult<SegBuilder> {
        let mut builder = SegBuilder::new(id);
        let sql = format!(
            "SELECT hashes FROM {SEGS} WHERE seg_id = {}",
            self.placeholder(1)
        );
        let blob: Vec<u8> = match &self.pool {
            DbPool::Sqlite(p) => sqlx::query_scalar(&sql).bind(id).fetch_one(p).await,
            DbPool::Postgres(p) => sqlx::query_scalar(&sql).bind(id).fetch_one(p).await,
        }
        .map_err(infra)?;
        for h in blob.chunks_exact(32).take(n) {
            if let Ok(h) = Hash::try_from(h) {
                builder.hashes.push(h);
            }
        }
        let base = id * COL_STRIDE;
        let rows: Vec<(i64, Vec<u8>)> = with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                let mut qb =
                    QueryBuilder::<Db>::new(format!("SELECT ck, bits FROM {COLS} WHERE ck >= "));
                qb.push_bind(base)
                    .push(" AND ck < ")
                    .push_bind(base + COL_STRIDE);
                let rows = qb.build().fetch_all(&mut *c).await?;
                let mut parsed = Vec::with_capacity(rows.len());
                for r in rows {
                    parsed.push((r.try_get::<i64, _>("ck")?, r.try_get::<Vec<u8>, _>("bits")?));
                }
                Ok::<_, sqlx::Error>(parsed)
            })?
        });
        for (ck, bits) in rows {
            let bit = usize::try_from(ck - base).unwrap_or(usize::MAX);
            if bit >= SIG_BITS_N || bits.len() != COL_BYTES {
                continue;
            }
            for (w, chunk) in bits.chunks_exact(8).enumerate() {
                let mut arr = [0u8; 8];
                arr.copy_from_slice(chunk);
                builder.cols[bit * COL_WORDS + w] = u64::from_le_bytes(arr);
            }
        }
        Ok(builder)
    }

    /// 读正文、算签名、加入构建中的段；段满了就落库并开下一段。返回加入的 chunk 数。
    async fn add_hashes(&self, builder: &mut SegBuilder, hashes: &[String]) -> OceResult<usize> {
        self.refresh_lease().await?;
        let contents = self.fetch_contents(hashes).await?;
        // 签名计算是 CPU 活，放阻塞线程。
        let sigs = tokio::task::spawn_blocking(move || {
            contents
                .into_iter()
                .filter_map(|(h, text)| Some((hash_of(&h)?, signature(&text))))
                .collect::<Vec<(Hash, [u8; SIG_BYTES])>>()
        })
        .await
        .map_err(oce_core::OceError::infra)?;
        let total = sigs.len();
        for (hash, sig) in sigs {
            if builder.is_full() {
                self.write_segment(builder, None).await?;
                *builder = SegBuilder::new(builder.id + 1);
            }
            builder.add(hash, &sig);
        }
        Ok(total)
    }

    /// 整体重建：新段号接在现有最大段号之后，完成后才删除旧段，期间旧索引继续可用。
    /// 已有旧一代时先记下新一代的起始段号（[`REBUILD_FROM`]），扫描在切换之前只看旧一代；切换（删旧一代、撤标记、
    /// 写水位与行数）在同一事务里。
    ///
    /// 恢复：开始时已有标记，说明上一次重建没走完。标记之后的段本来就不可见，马上又要完整重建，先删掉它们，
    /// 同一事务里作废水位（反复中断不会累积半成品；期间若有不认识标记的旧版本程序往后追加或重建过段，也一并重建回来；
    /// 恢复再被打断时，任何版本的程序都会因为没有水位而整体重建，查询期间提示未就绪），新一代从标记处开始，切换前同样不可见。
    ///
    /// SQLite 上只收 `id <= fp` 的行引用的内容：重建期间新写入的内容留给之后从 `fp` 起的增量（它只追加首次出现的
    /// 内容），否则会被两边各收一次、重复计数。PostgreSQL 不按更早行去重，照旧收全表。
    async fn rebuild(&self, fp: i64, rows: i64) -> OceResult<usize> {
        let upto_fp = matches!(self.pool, DbPool::Sqlite(_));
        let mark = self.read_meta(REBUILD_FROM).await?;
        if let Some(from) = mark {
            // 删半成品的同一事务里作废水位与行数：之后不论哪个版本的程序接手（包括不认识标记的旧版本），
            // 看到没有水位都会整体重建，不会把空了一截的签名当成已就绪。
            self.refresh_lease().await?;
            self.run_in_tx(&[
                (
                    format!(
                        "DELETE FROM {COLS} WHERE ck >= {}",
                        from.saturating_mul(COL_STRIDE)
                    ),
                    None,
                ),
                (format!("DELETE FROM {SEGS} WHERE seg_id >= {from}"), None),
                (
                    format!("DELETE FROM {META} WHERE k IN ('watermark', 'covered_rows')"),
                    None,
                ),
            ])
            .await?;
        }
        let old_max = self.last_segment().await?.map_or(0, |(id, _)| id);
        let start = mark.map_or(old_max + 1, |from| from.max(old_max + 1));
        // 写标记前先续租：租约已被别的进程接管就不写（免得挡住它刚发布的一代）。
        if old_max > 0 && mark.is_none() {
            self.refresh_lease().await?;
            self.write_meta(REBUILD_FROM, start).await?;
        }
        let mut builder = SegBuilder::new(start);
        let mut added = 0usize;
        let mut pending: Vec<String> = Vec::new();
        let mut after = String::new();
        loop {
            let page: Vec<String> = with_pool_conn!(&self.pool, conn, {
                on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT ch.content_hash AS content_hash FROM chunks ch WHERE ch.content_hash > ",
                    );
                    qb.push_bind(after.as_str());
                    if upto_fp {
                        qb.push(
                            " AND EXISTS (SELECT 1 FROM blob_chunks bc \
                             WHERE bc.content_hash = ch.content_hash AND bc.id <= ",
                        )
                        .push_bind(fp)
                        .push(")");
                    }
                    qb.push(" ORDER BY ch.content_hash LIMIT ")
                        .push_bind(SYNC_PAGE);
                    let rows = qb.build().fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push(r.try_get::<String, _>("content_hash")?);
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?
            });
            let Some(last) = page.last() else { break };
            after = last.clone();
            pending.extend(page);
            while pending.len() >= SYNC_FLUSH {
                let rest = pending.split_off(SYNC_FLUSH);
                let batch = std::mem::replace(&mut pending, rest);
                added += self.add_hashes(&mut builder, &batch).await?;
            }
        }
        if !pending.is_empty() {
            added += self.add_hashes(&mut builder, &pending).await?;
        }
        self.write_segment(&builder, None).await?;
        // 切换：删旧一代（没有旧一代时不删）、撤掉标记、写水位与行数在同一事务里，读者要么看到旧一代、要么看到
        // 新一代；中途退出也不会出现「新一代已发布、水位还是旧的」而让之后的增量重复追加。
        let mut stmts: Vec<(String, Option<i64>)> = Vec::new();
        if old_max > 0 {
            stmts.push((
                format!(
                    "DELETE FROM {COLS} WHERE ck < {}",
                    (old_max + 1) * COL_STRIDE
                ),
                None,
            ));
            stmts.push((
                format!("DELETE FROM {SEGS} WHERE seg_id <= {old_max}"),
                None,
            ));
        }
        stmts.push((
            format!("DELETE FROM {META} WHERE k = '{REBUILD_FROM}'"),
            None,
        ));
        stmts.push((self.upsert_meta_sql("covered_rows"), Some(rows)));
        stmts.push((self.upsert_meta_sql("watermark"), Some(fp)));
        self.run_in_tx(&stmts).await?;
        Ok(added)
    }

    /// 在一个事务里依次执行语句（各自可带一个整数参数）。
    async fn run_in_tx(&self, stmts: &[(String, Option<i64>)]) -> OceResult<()> {
        macro_rules! in_tx {
            ($begin:expr) => {{
                let mut tx = $begin.await.map_err(infra)?;
                for (sql, arg) in stmts {
                    let mut q = sqlx::query(sql);
                    if let Some(v) = arg {
                        q = q.bind(*v);
                    }
                    q.execute(&mut *tx).await.map_err(infra)?;
                }
                tx.commit().await.map_err(infra)
            }};
        }
        match &self.pool {
            // 与本库其它写事务一致：SQLite 一开始就取写锁，不在读锁升级时撞 BUSY。
            DbPool::Sqlite(p) => in_tx!(p.begin_with("BEGIN IMMEDIATE")),
            DbPool::Postgres(p) => in_tx!(p.begin()),
        }
    }

    /// 把一段（chunk 列表 + 全部非零列）在一个事务里 upsert 落库；`state` 为 `Some((水位, 行数))` 时同一事务里一起写。
    async fn write_segment(&self, b: &SegBuilder, state: Option<(i64, i64)>) -> OceResult<()> {
        if b.hashes.is_empty() {
            if let Some((watermark, rows)) = state {
                self.write_state(watermark, rows).await?;
            }
            return Ok(());
        }
        let (up_rows, up_watermark) = (
            self.upsert_meta_sql("covered_rows"),
            self.upsert_meta_sql("watermark"),
        );
        let mut hash_blob = Vec::with_capacity(b.hashes.len() * 32);
        for h in &b.hashes {
            hash_blob.extend_from_slice(h);
        }
        let n = b.hashes.len() as i64;
        let base = b.id * COL_STRIDE;
        // 所有非零列拼进同一块缓冲区（大块分配，用完直接还给系统），行里只记偏移，避免上千个 512 字节小分配留下堆碎片。
        let mut col_bytes: Vec<u8> = Vec::new();
        let mut rows: Vec<(i64, usize)> = Vec::new();
        for bit in 0..SIG_BITS_N {
            let words = &b.cols[bit * COL_WORDS..(bit + 1) * COL_WORDS];
            if words.iter().all(|w| *w == 0) {
                continue;
            }
            rows.push((base + bit as i64, col_bytes.len()));
            for w in words {
                col_bytes.extend_from_slice(&w.to_le_bytes());
            }
        }
        let begin = match self.pool {
            DbPool::Sqlite(_) => "BEGIN IMMEDIATE",
            DbPool::Postgres(_) => "BEGIN",
        };
        let rows_per_stmt = (MAX_BIND_PARAMS / 2).min(2_000);
        with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                sqlx::query(begin).execute(&mut *c).await?;
                let result: Result<(), sqlx::Error> = async {
                    let mut qb = QueryBuilder::<Db>::new(format!(
                        "INSERT INTO {SEGS} (seg_id, n, hashes) VALUES ("
                    ));
                    qb.push_bind(b.id)
                        .push(", ")
                        .push_bind(n)
                        .push(", ")
                        .push_bind(hash_blob.as_slice())
                        .push(") ON CONFLICT (seg_id) DO UPDATE SET n = excluded.n, hashes = excluded.hashes");
                    qb.build().persistent(false).execute(&mut *c).await?;
                    for group in rows.chunks(rows_per_stmt) {
                        let mut qb = QueryBuilder::<Db>::new(format!("INSERT INTO {COLS} (ck, bits) "));
                        qb.push_values(group, |mut row, (ck, offset)| {
                            row.push_bind(*ck)
                                .push_bind(&col_bytes[*offset..*offset + COL_BYTES]);
                        });
                        qb.push(" ON CONFLICT (ck) DO UPDATE SET bits = excluded.bits");
                        qb.build().persistent(false).execute(&mut *c).await?;
                    }
                    if let Some((watermark, rows)) = state {
                        sqlx::query::<Db>(&up_rows).bind(rows).execute(&mut *c).await?;
                        sqlx::query::<Db>(&up_watermark)
                            .bind(watermark)
                            .execute(&mut *c)
                            .await?;
                    }
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        sqlx::query("COMMIT").execute(&mut *c).await?;
                        Ok::<_, sqlx::Error>(())
                    }
                    Err(error) => {
                        let _ = sqlx::query("ROLLBACK").execute(&mut *c).await;
                        Err(error)
                    }
                }
            })?;
        });
        Ok(())
    }

    /// 已发布段的 `(段号, 条目数)`，按段号升序（不含整体重建中做到一半的新一代）。
    async fn seg_list(&self) -> OceResult<Vec<(i64, usize)>> {
        let sql = format!(
            "SELECT seg_id, n FROM {SEGS} WHERE seg_id < COALESCE(\
             (SELECT v FROM {META} WHERE k = '{REBUILD_FROM}'), {}) ORDER BY seg_id",
            i64::MAX
        );
        macro_rules! all {
            ($pool:expr) => {{
                let rows = sqlx::query(&sql).fetch_all($pool).await.map_err(infra)?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push((
                        r.try_get::<i64, _>("seg_id").map_err(infra)?,
                        usize::try_from(r.try_get::<i64, _>("n").map_err(infra)?).unwrap_or(0),
                    ));
                }
                out
            }};
        }
        Ok(match &self.pool {
            DbPool::Sqlite(p) => all!(p),
            DbPool::Postgres(p) => all!(p),
        })
    }

    /// 扫描签名。段列表、列与段内 hash 分几条语句读：整体重建恰好在其间切换（删掉旧一代）时，读不到的列会被
    /// 当成「这一段没有命中」而静默漏召回。读完后复核段号集合，变了就重扫，最多 [`SCAN_ATTEMPTS`] 次，仍不一致
    /// 就报错（上层提示索引未就绪）；尾段条目数随增量追加变化不影响已读到的列，不触发重扫。
    async fn scan(
        &self,
        groups: &[Group],
        needle_count: usize,
        shallow: &[bool],
        depth: usize,
    ) -> OceResult<ScanOut> {
        let same_ids = |a: &[(i64, usize)], b: &[(i64, usize)]| {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.0 == y.0)
        };
        let mut attempt = 1;
        loop {
            let segs = self.seg_list().await?;
            let out = self
                .scan_segs(&segs, groups, needle_count, shallow, depth)
                .await?;
            if same_ids(&segs, &self.seg_list().await?) {
                return Ok(out);
            }
            if attempt >= SCAN_ATTEMPTS {
                // 不返回可能缺段的结果：上层按「索引未就绪」明确提示，而不是静默少召回。
                return Err(oce_core::OceError::infra(
                    "签名段在扫描期间反复切换（整体重建中）",
                ));
            }
            debug!(attempt, "扫描期间签名段被整体重建替换，重扫");
            attempt += 1;
        }
    }

    /// 读取查询需要的列、按位与得到候选，返回 (候选 content_hash, 每个标识符「普通分组」的命中总数)。
    /// 候选顺序：先「处理/定义」类分组，再把各标识符的普通分组轮流交错（保证每个标识符都有候选进入验证）；
    /// 命中总数不受收集上限约束，用来估计标识符有多常见（含少量误判）。
    async fn scan_segs(
        &self,
        segs: &[(i64, usize)],
        groups: &[Group],
        needle_count: usize,
        shallow: &[bool],
        depth: usize,
    ) -> OceResult<ScanOut> {
        // 需要的列号并集；列键 = 段号 × COL_STRIDE + 位号。
        let wanted_bits: BTreeSet<usize> =
            groups.iter().flat_map(|g| g.bits.iter().copied()).collect();
        let mut keys: Vec<i64> = Vec::with_capacity(segs.len() * wanted_bits.len());
        for (id, _) in segs {
            keys.extend(wanted_bits.iter().map(|b| id * COL_STRIDE + *b as i64));
        }
        let mut columns: HashMap<i64, Vec<u64>> = HashMap::with_capacity(keys.len());
        with_pool_conn!(&self.pool, conn, {
            for group in batches(&keys, COL_BATCH) {
                let rows: Vec<(i64, Vec<u8>)> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(format!(
                        "SELECT ck, bits FROM {COLS} WHERE ck IN ("
                    ));
                    let mut sep = qb.separated(", ");
                    for k in group {
                        sep.push_bind(*k);
                    }
                    sep.push_unseparated(")");
                    let rows = qb.build().persistent(false).fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((r.try_get::<i64, _>("ck")?, r.try_get::<Vec<u8>, _>("bits")?));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                for (ck, bytes) in rows {
                    if bytes.len() != COL_BYTES {
                        continue;
                    }
                    let words = bytes
                        .chunks_exact(8)
                        .map(|c| {
                            let mut a = [0u8; 8];
                            a.copy_from_slice(c);
                            u64::from_le_bytes(a)
                        })
                        .collect();
                    columns.insert(ck, words);
                }
            }
            shrink(&mut conn).await;
        });

        // 每个分组：逐段按位与，收集候选 (段下标, 段内位置)。
        let caps: Vec<usize> = groups
            .iter()
            .map(|g| {
                let base = if g.aux {
                    AUX_GROUP_CAP
                } else if g.handler {
                    HANDLER_GROUP_CAP
                } else if g.short {
                    SHORT_CAP
                } else if !shallow[g.ident] {
                    STRONG_CAP
                } else {
                    BASE_GROUP_CAP
                };
                // 收集时多收一些（depth 倍）：库里有多个仓库/历史版本时，范围外的命中会占掉前面的名额，
                // 候选要等 `locate` 按 scope 过滤之后才截断到 `base`。
                base * depth
            })
            .collect();
        let mut found: Vec<Vec<(usize, usize)>> = vec![Vec::new(); groups.len()];
        let mut totals: Vec<usize> = vec![0; groups.len()];
        for (si, (id, n)) in segs.iter().enumerate() {
            for (gi, group) in groups.iter().enumerate() {
                let mut acc = vec![u64::MAX; COL_WORDS];
                let mut dead = false;
                for bit in &group.bits {
                    match columns.get(&(id * COL_STRIDE + *bit as i64)) {
                        Some(col) => {
                            for (a, c) in acc.iter_mut().zip(col) {
                                *a &= *c;
                            }
                        }
                        // 这一列在本段全 0：没有任何 chunk 同时含有该 trigram。
                        None => {
                            dead = true;
                            break;
                        }
                    }
                }
                if dead {
                    continue;
                }
                for (w, word) in acc.iter().enumerate() {
                    let mut bits = *word;
                    while bits != 0 {
                        let pos = w * 64 + bits.trailing_zeros() as usize;
                        bits &= bits - 1;
                        if pos >= *n {
                            break;
                        }
                        totals[gi] += 1;
                        if found[gi].len() < caps[gi] {
                            found[gi].push((si, pos));
                        }
                    }
                }
            }
        }

        // 取候选所在段的 chunk 列表，把 (段, 位置) 换成 content_hash。
        let needed_segs: BTreeSet<usize> = found.iter().flatten().map(|(si, _)| *si).collect();
        let mut seg_hashes: HashMap<usize, Vec<u8>> = HashMap::new();
        if !needed_segs.is_empty() {
            let ids: Vec<i64> = needed_segs.iter().map(|si| segs[*si].0).collect();
            let by_id: HashMap<i64, usize> =
                needed_segs.iter().map(|si| (segs[*si].0, *si)).collect();
            with_pool_conn!(&self.pool, conn, {
                let rows: Vec<(i64, Vec<u8>)> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(format!(
                        "SELECT seg_id, hashes FROM {SEGS} WHERE seg_id IN ("
                    ));
                    let mut sep = qb.separated(", ");
                    for id in &ids {
                        sep.push_bind(*id);
                    }
                    sep.push_unseparated(")");
                    let rows = qb.build().persistent(false).fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((
                            r.try_get::<i64, _>("seg_id")?,
                            r.try_get::<Vec<u8>, _>("hashes")?,
                        ));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                for (id, blob) in rows {
                    if let Some(si) = by_id.get(&id) {
                        seg_hashes.insert(*si, blob);
                    }
                }
                shrink(&mut conn).await;
            });
        }
        let hash_at = |si: usize, pos: usize| -> Option<Hash> {
            let blob = seg_hashes.get(&si)?;
            Hash::try_from(blob.get(pos * 32..(pos + 1) * 32)?).ok()
        };

        let mut out = ScanOut {
            handler: Vec::new(),
            aux: Vec::new(),
            depth,
            base: (0..needle_count).map(|_| None).collect(),
        };
        for (gi, group) in groups.iter().enumerate() {
            let hashes: Vec<Hash> = found[gi]
                .iter()
                .filter_map(|(si, pos)| hash_at(*si, *pos))
                .collect();
            if group.aux {
                out.aux.push(hashes);
            } else if group.handler {
                out.handler.push(hashes);
            } else {
                let limit = if totals[gi] > COMMON_THRESHOLD && !group.short && shallow[group.ident]
                {
                    COMMON_CAP
                } else {
                    caps[gi] / depth
                };
                out.base[group.ident] = Some(BaseList {
                    hashes,
                    total: totals[gi],
                    limit,
                });
            }
        }
        Ok(out)
    }

    async fn locate(
        &self,
        candidates: &[Hash],
        scope: &HashSet<&str>,
    ) -> OceResult<(Vec<String>, HashMap<String, Vec<Occurrence>>)> {
        let hex_list: Vec<String> = candidates
            .iter()
            .take(LOCATE_MAX)
            .map(hex::encode)
            .collect();
        let mut order: Vec<String> = Vec::new();
        let mut occurrences: HashMap<String, Vec<Occurrence>> = HashMap::new();
        with_pool_conn!(&self.pool, conn, {
            for group in batches(&hex_list, LOCATE_BATCH) {
                let rows: Vec<(String, String, String, i64, i64)> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT bc.content_hash AS content_hash, bc.blob_name AS blob_name, b.path AS path, \
                         bc.start_line AS start_line, bc.end_line AS end_line \
                         FROM blob_chunks bc JOIN blobs b ON b.blob_name = bc.blob_name \
                         WHERE bc.content_hash IN (",
                    );
                    let mut sep = qb.separated(", ");
                    for h in group {
                        sep.push_bind(h.as_str());
                    }
                    sep.push_unseparated(")");
                    let rows = qb.build().persistent(false).fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((
                            r.try_get("content_hash")?,
                            r.try_get("blob_name")?,
                            r.try_get("path")?,
                            r.try_get("start_line")?,
                            r.try_get("end_line")?,
                        ));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                for (hash, blob, path, start, end) in rows {
                    if !scope.contains(blob.as_str()) {
                        continue;
                    }
                    let entry = occurrences.entry(hash.clone()).or_default();
                    if entry.is_empty() {
                        order.push(hash);
                    }
                    entry.push((
                        blob,
                        path,
                        u32::try_from(start.max(0)).unwrap_or(0),
                        u32::try_from(end.max(0)).unwrap_or(0),
                    ));
                }
            }
            shrink(&mut conn).await;
        });
        // 保持候选优先级顺序（批内行序不保证）。
        let rank: HashMap<&str, usize> = hex_list
            .iter()
            .enumerate()
            .map(|(i, h)| (h.as_str(), i))
            .collect();
        order.sort_by_key(|h| rank.get(h.as_str()).copied().unwrap_or(usize::MAX));
        Ok((order, occurrences))
    }

    async fn fetch_contents(&self, hashes: &[String]) -> OceResult<Vec<(String, String)>> {
        let mut out = Vec::with_capacity(hashes.len());
        with_pool_conn!(&self.pool, conn, {
            for group in batches(hashes, FETCH_BATCH.min(IN_BATCH)) {
                let rows: Vec<(String, String)> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT content_hash, content FROM chunks WHERE content_hash IN (",
                    );
                    let mut sep = qb.separated(", ");
                    for h in group {
                        sep.push_bind(h.as_str());
                    }
                    sep.push_unseparated(")");
                    // IN 列表长度不定：不进 prepared-statement 缓存，避免每条连接缓存一堆大语句。
                    let rows = qb.build().persistent(false).fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((r.try_get("content_hash")?, r.try_get("content")?));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                out.extend(rows);
            }
            shrink(&mut conn).await;
        });
        Ok(out)
    }

    async fn search(
        &self,
        needles: &[Needle],
        scope: &[String],
        top_k: usize,
        max_per_path: usize,
        phases: &mut Phases,
    ) -> OceResult<IdentRecall> {
        let groups = build_groups(needles);
        if groups.is_empty() {
            return Ok(IdentRecall::default());
        }
        let shallow: Vec<bool> = needles.iter().map(|n| n.weak || !n.annotation).collect();
        let scope_set: HashSet<&str> = scope.iter().map(String::as_str).collect();
        // 候选要按 scope 过滤之后才能截断：库里有多个仓库/历史版本时，范围外的命中会占掉前面的名额。
        // 先按默认深度收集；若有标识符因此在范围内凑不够，再加深一次（总量仍有上限）。
        let mut depth = 1usize;
        let (mut order, mut occurrences, base_totals, base_taken) = loop {
            phases.rounds += 1;
            let t = Instant::now();
            let scan = self.scan(&groups, needles.len(), &shallow, depth).await?;
            phases.scan += t.elapsed();
            let union = scan.union();
            if union.is_empty() {
                return Ok(IdentRecall::default());
            }
            let t = Instant::now();
            let (_, occurrences) = self.locate(&union, &scope_set).await?;
            phases.locate += t.elapsed();
            let in_scope: HashSet<Hash> = occurrences.keys().filter_map(|h| hash_of(h)).collect();
            let (ordered, est_total, taken, shortfall) = scan.order(&in_scope);
            if shortfall && depth < SCOPE_DEPTH {
                depth = SCOPE_DEPTH;
                continue;
            }
            let order: Vec<String> = ordered.iter().map(hex::encode).collect();
            break (order, occurrences, est_total, taken);
        };
        order.truncate(MAX_VERIFY);
        {
            // 用集合判断成员：候选上千时 `Vec::contains` 是平方级。
            let kept: HashSet<&str> = order.iter().map(String::as_str).collect();
            occurrences.retain(|h, _| kept.contains(h.as_str()));
        }
        phases.verified = order.len();
        let t = Instant::now();
        let contents = self.fetch_contents(&order).await?;
        phases.fetch += t.elapsed();
        phases.fetched_bytes += contents.iter().map(|(_, c)| c.len()).sum::<usize>();

        // 先验证并提取特征，同时统计每个标识符命中的文件数（选择性）；得分要等选择性算出来才能定。
        // 正文验证完就丢弃：只有最终入选的几条才会再读一次正文，避免上千条正文同时占内存。
        // 数据驱动的注解判定：问句没写 `@`（`CestcIgnore` 注解在哪被引用），但 scope 里存在它的注解定义时，
        // 同样按注解处理（处理用法优先、只贴注解的 chunk 不进融合候选与保底）。
        let candidates: Vec<usize> = needles
            .iter()
            .enumerate()
            .filter(|(_, n)| !n.weak && (n.annotation || n.type_like))
            .map(|(i, _)| i)
            .collect();
        let mut evidence = vec![AnnotationEvidence::default(); needles.len()];
        if !candidates.is_empty() {
            for (_, content) in &contents {
                let lc = content.to_ascii_lowercase();
                for &i in &candidates {
                    evidence[i].merge(annotation_evidence(content, &lc, &needles[i].bare));
                }
            }
        }
        let needles_owned = mark_defined_annotations(needles, &evidence);
        let needles: &[Needle] = &needles_owned;

        let mut verified: Vec<(String, Vec<IdentFeature>)> = Vec::new();
        let mut files: Vec<HashSet<&str>> = vec![HashSet::new(); needles.len()];
        let mut verified_chunks = vec![0usize; needles.len()];
        let mut handler_files: Vec<HashSet<&str>> = vec![HashSet::new(); needles.len()];
        for (hash, content) in contents {
            let features = score_content(&content, needles);
            if features.is_empty() {
                continue;
            }
            if let Some(places) = occurrences.get(&hash) {
                for f in &features {
                    verified_chunks[f.idx] += 1;
                    for (blob, ..) in places {
                        files[f.idx].insert(blob.as_str());
                        if f.handler > 0.0 {
                            handler_files[f.idx].insert(blob.as_str());
                        }
                    }
                }
            }
            verified.push((hash, features));
        }
        // 候选被上限截断时，验证样本里的文件数偏低：按「签名命中总数 / 实际验证的候选数」
        // 外推整个 scope 里的命中文件数（样本取自签名表顺序，近似随机；误判的候选也算在分母里，
        // 所以短标识符不会被外推放大）。
        let weights: Vec<f64> = needles
            .iter()
            .enumerate()
            .map(|(i, n)| {
                let mut df = files[i].len() as f64;
                if verified_chunks[i] > 0 && base_totals[i] > base_taken[i] && base_taken[i] > 0 {
                    df *= base_totals[i] as f64 / base_taken[i] as f64;
                }
                selectivity_weight((df.round() as usize).min(scope.len()), scope.len(), n.weak)
            })
            .collect();
        // 参与保底的标识符：(下标, 是否只从定义/处理用法里取)。
        // - 总命中够稀有：任何含它的 chunk 都可以作为保底；
        // - 总命中很多（贴注解的业务代码），但「定义/处理用法」只在很少的文件里（<= 10 个或 <= 1% scope）：
        //   也保底，且只取那些定义/处理用法 chunk，只贴了 `@X` 的业务代码永远不作为保底候选。
        let only_one = {
            let strong_selective = needles
                .iter()
                .enumerate()
                .filter(|(i, n)| !n.weak && is_selective(weights[*i], false))
                .count();
            strong_selective <= 1
        };
        let selective: Vec<(usize, bool, usize)> = needles
            .iter()
            .enumerate()
            .filter(|(_, n)| !n.weak)
            .filter_map(|(i, _)| {
                if is_selective(weights[i], false) {
                    // 普通稀有标识符：补入未入选的 1–2 个（只有它一个时 2 个）。
                    return Some((i, false, if only_one { 2 } else { 1 }));
                }
                let hf = handler_files[i].len();
                let rare_handler = hf > 0
                    && weights[i] > 0.0
                    && (hf <= 10 || (hf as f64) <= scope.len() as f64 * 0.01);
                // 处理用法集合小：排名前 min(3, hf) 个定义/处理文件都要出现在最终结果里。
                rare_handler.then_some((i, true, hf.min(3)))
            })
            .collect();
        let selective_idents: Vec<usize> = selective.iter().map(|(i, _, _)| *i).collect();

        // 注解噪声：有处理用法时，只贴注解的命中按未命中计分（见 `noise_free_weights`），
        // 一个有效命中都不剩的 chunk 不进入通道输出（也不进保底）。
        let noise = annotation_noise_mask(
            needles,
            verified
                .iter()
                .filter(|(hash, _)| occurrences.get(hash).is_some_and(|p| !p.is_empty()))
                .map(|(_, features)| handler_mask(features, &weights)),
        );
        let mut scored: Vec<Scored> = Vec::new();
        for (hash, features) in &verified {
            let Some(places) = occurrences.get(hash) else {
                continue;
            };
            let handlers = handler_mask(features, &weights);
            let chunk_weights = noise_free_weights(&weights, noise & !handlers);
            for (blob, path, start, end) in places {
                let Some((mask, score)) = chunk_score(features, &chunk_weights, needles, path)
                else {
                    continue;
                };
                scored.push(Scored {
                    hit: SearchHit {
                        blob_name: blob.clone(),
                        path: path.clone(),
                        content: String::new(),
                        score: 0.0,
                        content_hash: hash.clone(),
                        start_line: *start,
                        end_line: *end,
                    },
                    mask,
                    handler_mask: handlers,
                    score,
                });
            }
        }
        // 保底候选先于 select 取（select 会消耗 scored）：来自本通道自己的排序，不依赖 rerank 幸存者。
        let mut reserved = reserve_picks(&mut scored, &selective, needles);
        let mut hits = select(scored, &selective_idents, top_k, max_per_path);
        let wanted: Vec<String> = {
            let mut seen = HashSet::new();
            hits.iter()
                .chain(reserved.iter().flat_map(|g| g.hits.iter()))
                .filter(|h| seen.insert(h.content_hash.as_str()))
                .map(|h| h.content_hash.clone())
                .collect()
        };
        let t = Instant::now();
        let texts: HashMap<String, String> =
            self.fetch_contents(&wanted).await?.into_iter().collect();
        phases.fetch += t.elapsed();
        phases.fetched_bytes += texts.values().map(String::len).sum::<usize>();
        for hit in hits
            .iter_mut()
            .chain(reserved.iter_mut().flat_map(|g| g.hits.iter_mut()))
        {
            if let Some(content) = texts.get(&hit.content_hash) {
                hit.content = content.clone();
            }
        }
        let weight_scale = if hits.is_empty() {
            0.0
        } else {
            weights.iter().copied().fold(0.0, f64::max)
        };
        let reserve: Vec<String> = selective_idents
            .iter()
            .map(|&i| needles[i].bare.clone())
            .collect();
        debug!(
            idents = ?needles
                .iter()
                .enumerate()
                .map(|(i, n)| format!(
                    "{}{}:verified_files={}/{} handler_files={} sig_total={} verified={} weight={:.2}",
                    n.bare,
                    if n.weak { "(weak)" } else { "" },
                    files[i].len(),
                    scope.len(),
                    handler_files[i].len(),
                    base_totals[i],
                    base_taken[i],
                    weights[i]
                ))
                .collect::<Vec<_>>(),
            hits = hits.len(),
            top5 = ?hits.iter().take(5).map(|h| h.path.as_str()).collect::<Vec<_>>(),
            reserve_candidates = ?reserved
                .iter()
                .map(|g| (g.top_n, g.target, g.hits.iter().map(|h| h.path.as_str()).collect::<Vec<_>>()))
                .collect::<Vec<_>>(),
            "标识符出现位置召回"
        );
        Ok(IdentRecall {
            hits,
            weight_scale,
            reserve,
            reserved,
            index_pending: None,
        })
    }
}

/// 记一次召回的分阶段耗时：进程内第一次或超过 [`SLOW_SEARCH_LOG`] 时按 info，其余 debug。
/// 重启后首问慢在哪一段（等水位、读签名列、定位、读正文、验证）由这一行直接看出。
fn log_phases(inner: &Inner, total: Duration, fresh: Duration, phases: &Phases) {
    let first = !inner.first_search_logged.swap(true, Ordering::AcqRel);
    let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    let verify = total.saturating_sub(fresh + phases.scan + phases.locate + phases.fetch);
    if first || total >= SLOW_SEARCH_LOG {
        info!(
            first_in_process = first,
            total_ms = ms(total),
            ensure_fresh_ms = ms(fresh),
            scan_ms = ms(phases.scan),
            locate_ms = ms(phases.locate),
            fetch_ms = ms(phases.fetch),
            verify_ms = ms(verify),
            rounds = phases.rounds,
            verified = phases.verified,
            fetched_kb = phases.fetched_bytes / 1024,
            "标识符召回分阶段耗时"
        );
    } else {
        debug!(
            total_ms = ms(total),
            ensure_fresh_ms = ms(fresh),
            scan_ms = ms(phases.scan),
            locate_ms = ms(phases.locate),
            fetch_ms = ms(phases.fetch),
            verify_ms = ms(verify),
            "标识符召回分阶段耗时"
        );
    }
}

#[async_trait]
impl IdentSearchStore for SqlIdentSearchStore {
    async fn search_ident(
        &self,
        terms: &[IdentTerm],
        allowed_blob_names: &[String],
        top_k: usize,
        max_per_path: usize,
    ) -> OceResult<IdentRecall> {
        let needles = parse_needles(terms);
        if needles.is_empty() || allowed_blob_names.is_empty() || top_k == 0 {
            return Ok(IdentRecall::default());
        }
        let pending = |reason: String| IdentRecall {
            index_pending: Some(reason),
            ..IdentRecall::default()
        };
        if !self.ensure_table().await {
            return Ok(pending("签名表不可用".to_owned()));
        }
        let started = Instant::now();
        if let Err(reason) = self.inner.ensure_fresh().await {
            warn!(
                waited_ms = started.elapsed().as_millis() as u64,
                "标识符签名未就绪: {reason}"
            );
            return Ok(pending(reason));
        }
        let fresh = started.elapsed();
        let mut phases = Phases::default();
        let result = self
            .inner
            .search(
                &needles,
                allowed_blob_names,
                top_k,
                max_per_path,
                &mut phases,
            )
            .await;
        log_phases(&self.inner, started.elapsed(), fresh, &phases);
        match result {
            Ok(recall) => Ok(recall),
            Err(error) => {
                warn!("标识符出现位置召回失败: {error}");
                Ok(pending(format!("读取失败: {error}")))
            }
        }
    }
}

#[cfg(test)]
mod union_tests {
    use super::*;

    fn h(n: u32) -> Hash {
        let mut out = [0u8; 32];
        out[..4].copy_from_slice(&n.to_le_bytes());
        out
    }

    /// 前三个短标识符各有 8000 个候选，第四个只有 1 个：全局定位上限 20000 截断后，第四个的候选仍在。
    #[test]
    fn union_interleaves_so_a_global_cap_keeps_every_identifier() {
        let list = |range: std::ops::Range<u32>| BaseList {
            total: range.len(),
            limit: 1_500,
            hashes: range.map(h).collect(),
        };
        let scan = ScanOut {
            handler: Vec::new(),
            aux: Vec::new(),
            depth: 1,
            base: vec![
                Some(list(0..8_000)),
                Some(list(10_000..18_000)),
                Some(list(20_000..28_000)),
                Some(list(30_000..30_001)),
            ],
        };
        let union = scan.union();
        assert_eq!(union.len(), 24_001);
        let kept: HashSet<Hash> = union.into_iter().take(LOCATE_MAX).collect();
        assert!(kept.contains(&h(30_000)), "第四个标识符的唯一候选被截掉了");
    }

    /// 7 个类型名各有 5 个满额的辅助分组（共 3500 个互不重叠的候选）：辅助候选合计不超过上限，
    /// 第 7 个标识符唯一的普通候选仍在正文验证范围内，且每个辅助分组都轮到了。
    #[test]
    fn aux_groups_share_a_total_budget() {
        let aux: Vec<Vec<Hash>> = (0..35u32)
            .map(|g| (g * 1_000..g * 1_000 + 100).map(h).collect())
            .collect();
        let base_only = BaseList {
            total: 1,
            limit: 250,
            hashes: vec![h(99_999)],
        };
        let scan = ScanOut {
            handler: Vec::new(),
            aux,
            depth: 1,
            base: vec![Some(base_only)],
        };
        let union = scan.union();
        assert_eq!(union.len(), AUX_TOTAL_CAP + 1);
        let in_scope: HashSet<Hash> = union.iter().copied().collect();
        let (ordered, ..) = scan.order(&in_scope);
        assert_eq!(ordered.len(), AUX_TOTAL_CAP + 1);
        assert!(ordered[..MAX_VERIFY.min(ordered.len())].contains(&h(99_999)));
        for g in 0..35u32 {
            assert!(ordered.contains(&h(g * 1_000)), "辅助分组 {g} 没轮到");
        }
    }

    /// 原有处理分组已有 2400 个候选时，普通分组的唯一命中仍排在辅助候选之前、落在正文验证上限之内。
    #[test]
    fn aux_candidates_never_push_base_past_the_verify_cap() {
        let handler: Vec<Vec<Hash>> = (0..8u32)
            .map(|g| (g * 1_000..g * 1_000 + 300).map(h).collect())
            .collect();
        let aux: Vec<Vec<Hash>> = (0..5u32)
            .map(|g| {
                (50_000 + g * 1_000..50_000 + g * 1_000 + 100)
                    .map(h)
                    .collect()
            })
            .collect();
        let scan = ScanOut {
            handler,
            aux,
            depth: 1,
            base: vec![Some(BaseList {
                total: 1,
                limit: 250,
                hashes: vec![h(99_999)],
            })],
        };
        let in_scope: HashSet<Hash> = scan.union().into_iter().collect();
        let (ordered, ..) = scan.order(&in_scope);
        let pos = ordered.iter().position(|x| *x == h(99_999)).unwrap();
        assert_eq!(pos, 2_400);
        assert!(pos < MAX_VERIFY);
    }
}

/// 重启后首问的计时参考（只断言正确性，耗时写进程 stderr，CI 日志里可见）。
///
/// 在 SQLite 文件库里造一份「生产形状」的数据（Java 文件、约三分之二的正文落在溢出页），模拟服务重启：
/// 关池、checkpoint 并 fsync、用 `dd iflag=nocache count=0`（posix_fadvise DONTNEED）丢掉这个文件的操作系统页缓存，
/// 再开新池。对比：冷启动首问、紧接着的第二问（稳态）、先 [`SqlIdentSearchStore::warm_pages`] 再问。
/// 测试构建没开优化（SQLite 也是 -O0），CPU 段偏大，主要看 locate/fetch 两段的冷热差别。
#[cfg(test)]
mod cold_start_tests {
    use std::io::Write as _;

    use super::*;

    const FILES: i64 = 6_000;

    fn drop_page_cache(path: &std::path::Path) -> bool {
        let mut ok = true;
        for suffix in ["", "-wal", "-shm"] {
            let file = std::path::PathBuf::from(format!("{}{suffix}", path.display()));
            if !file.exists() {
                continue;
            }
            if let Ok(f) = std::fs::File::open(&file) {
                let _ = f.sync_all();
            }
            let status = std::process::Command::new("dd")
                .arg(format!("if={}", file.display()))
                .args(["iflag=nocache", "count=0", "status=none"])
                .status();
            ok &= status.is_ok_and(|s| s.success());
        }
        ok
    }

    async fn open(url: &str) -> (DbPool, SqlIdentSearchStore) {
        let pool = oce_db::connect_and_migrate(url, 4, 0).await.unwrap();
        let store = SqlIdentSearchStore::new(pool.clone());
        (pool, store)
    }

    async fn close(pool: DbPool) {
        if let DbPool::Sqlite(p) = &pool {
            sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
                .execute(p)
                .await
                .unwrap();
        }
        pool.close().await;
    }

    type Timed = (Vec<(String, u32)>, Duration, Duration, Phases);

    async fn timed(store: &SqlIdentSearchStore, terms: &[IdentTerm], scope: &[String]) -> Timed {
        let needles = parse_needles(terms);
        let started = Instant::now();
        store.inner.ensure_fresh().await.unwrap();
        let fresh = started.elapsed();
        let mut phases = Phases::default();
        let recall = store
            .inner
            .search(&needles, scope, 12, 2, &mut phases)
            .await
            .unwrap();
        let hits = recall
            .hits
            .iter()
            .map(|h| (h.path.clone(), h.start_line))
            .collect();
        (hits, started.elapsed(), fresh, phases)
    }

    fn line(label: &str, total: Duration, fresh: Duration, p: &Phases) -> String {
        format!(
            "  {label:<28} total={total:>10.1?} ensure_fresh={fresh:>9.1?} scan={:>9.1?} locate={:>9.1?} \
             fetch={:>9.1?} verified={} fetched={}KB\n",
            p.scan,
            p.locate,
            p.fetch,
            p.verified,
            p.fetched_bytes / 1024
        )
    }

    #[tokio::test]
    async fn first_query_cold_vs_warm_reference() {
        let path = std::env::temp_dir().join(format!("oce-ident-cold-{}.db", std::process::id()));
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
        let url = format!("sqlite+aiosqlite:///{}", path.display());
        let (pool, store) = open(&url).await;
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("应是 SQLite");
        };
        let seed = Instant::now();
        let n = format!(
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < {}) ",
            FILES - 1
        );
        let ts = "'2024-01-01T00:00:00Z'";
        let content = "'package com.demo.m' || (i % 50) || ';' || char(10) \
             || CASE WHEN i % 2000 = 7 THEN '@CestcIgnore' || char(10) ELSE '' END \
             || CASE WHEN i % 30 = 0 THEN 'import com.demo.EncryptDecryptData;' || char(10) ELSE '' END \
             || CASE WHEN i % 4 = 0 THEN 'private UserService userService;' || char(10) ELSE '' END \
             || 'public class Svc' || i || ' {' || char(10) || '  // ' \
             || hex(randomblob(1400 + (i % 3) * 1000)) || char(10) || '}'";
        for sql in [
            format!(
                "{n}INSERT INTO chunks (content_hash, content, content_size, created_at) \
                 SELECT printf('%064x', i), {content}, 3000, {ts} FROM n"
            ),
            format!(
                "{n}INSERT INTO blobs (blob_name, path, status, last_seen, created_at) \
                 SELECT printf('%064x', i + 268435456), 'src/m' || (i % 50) || '/Svc' || i || '.java', \
                 'ready', {ts}, {ts} FROM n"
            ),
            format!(
                "{n}INSERT INTO blob_chunks (blob_name, content_hash, start_line, end_line, chunk_index) \
                 SELECT printf('%064x', i + 268435456), printf('%064x', i), 1, 6, 0 FROM n"
            ),
        ] {
            sqlx::query(&sql).execute(sqlite).await.unwrap();
        }
        let scope: Vec<String> = sqlx::query_scalar("SELECT blob_name FROM blobs")
            .fetch_all(sqlite)
            .await
            .unwrap();
        let built = store.sync_now().await.unwrap();
        assert_eq!(built, usize::try_from(FILES).unwrap());
        let file_mb = std::fs::metadata(&path).map_or(0, |m| m.len()) / (1024 * 1024);
        let mut report = format!(
            "[ident 冷启动计时参考] {FILES} 个文件，库文件约 {file_mb} MB，建库 + 签名 {:?}\n",
            seed.elapsed()
        );
        drop(store);
        close(pool).await;

        let q1 = [
            IdentTerm::strong("CestcIgnore"),
            IdentTerm::strong("EncryptDecryptData"),
        ];
        let q2 = [IdentTerm::strong("UserService")];

        // A：冷启动（丢掉文件页缓存，新池新 store），启动同步后直接提问。
        let dropped = drop_page_cache(&path);
        report.push_str(&format!("  页缓存已丢弃: {dropped}\n"));
        let (pool, store) = open(&url).await;
        let t = Instant::now();
        store.sync_now().await.unwrap();
        report.push_str(&format!("  启动同步（水位未变）{:?}\n", t.elapsed()));
        let (cold_hits, total, fresh, p) = timed(&store, &q1, &scope).await;
        report.push_str(&line("A 冷启动首问 q1", total, fresh, &p));
        let (again, total, fresh, p) = timed(&store, &q1, &scope).await;
        report.push_str(&line("A 紧接第二问 q1（同题）", total, fresh, &p));
        assert_eq!(cold_hits, again);
        assert!(
            cold_hits.iter().any(|(path, _)| {
                ["/Svc7.java", "/Svc2007.java", "/Svc4007.java"]
                    .iter()
                    .any(|f| path.ends_with(f))
            }),
            "{cold_hits:?}"
        );
        let (common_cold, total, fresh, p) = timed(&store, &q2, &scope).await;
        report.push_str(&line("A 第三问 q2（常见词）", total, fresh, &p));
        drop(store);
        close(pool).await;

        // B：同样冷启动，但先做页预热再提问。
        let dropped = drop_page_cache(&path);
        let (pool, store) = open(&url).await;
        store.sync_now().await.unwrap();
        let warm = store.warm_pages(Duration::ZERO).await.unwrap();
        report.push_str(&format!(
            "  B 页预热（缓存已丢弃: {dropped}）{:?}：{} 张表、{} 条语句、{} 行、正文 {} KB\n",
            warm.elapsed,
            warm.tables,
            warm.statements,
            warm.rows,
            warm.content_bytes / 1024
        ));
        assert_eq!(warm.tables, 5);
        assert!(warm.skipped.is_none());
        assert!(warm.rows >= FILES * 3, "{warm:?}");
        let (warm_hits, total, fresh, p) = timed(&store, &q1, &scope).await;
        report.push_str(&line("B 预热后首问 q1", total, fresh, &p));
        let (common_warm, total, fresh, p) = timed(&store, &q2, &scope).await;
        report.push_str(&line("B 预热后 q2（常见词）", total, fresh, &p));
        assert_eq!(warm_hits, cold_hits);
        assert_eq!(common_warm, common_cold);
        drop(store);
        close(pool).await;
        let _ = std::io::stderr().write_all(report.as_bytes());
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }
}
