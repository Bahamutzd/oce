//! 跨层端口（trait）。对应 Python 的 Protocol：
//! `domain/repositories.py`、`domain/services/{search,path_search,embedder,reranker,llm/client,intent/port}.py`、
//! `application/{queue,uow}.py`。
//!
//! 约定：
//! - 方法名、参数名沿用 Python 原版（`get_many`、`find_pending_for_blobs`、`allowed_blob_names` …）。
//! - 所有 trait 都是 `Send + Sync`，以 `Arc<dyn Trait>` 方式注入，由 `oce-app` 的装配层统一组装。
//! - `allowed_blob_names`：`None` = 不过滤；`Some(&[])` = 没有可搜索内容（实现必须返回空，不得退化为全库）。

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::blob::{Blob, BlobStatus};
use crate::chain::{Chain, ChainSummary};
use crate::chunk::{Chunk, ChunkRef, EmbedKey, LocatedChunk};
use crate::errors::OceResult;
use crate::reports::{EmbedReuseStat, VectorStoreStat};
use crate::search::{IdentRecall, IdentTerm, PathSearchResult, SearchHit, SelectiveExact};
use crate::symbols::SymbolOccurrence;

// ---------------------------------------------------------------------------
// 关系库仓储（oce-store 实现）
// ---------------------------------------------------------------------------

/// 一个 blob 切块后需要落库的关联：blob_chunks 行与符号出现位置（批量写入用）。
#[derive(Debug, Clone)]
pub struct ChunkedBlobWrite {
    pub blob_name: String,
    /// 按 `chunk_index` 顺序；引用的 chunks 必须已由 `ChunkRepository::save_many` 写入。
    pub chunks: Vec<ChunkRef>,
    /// `(content_hash, occurrence)`。
    pub symbols: Vec<(String, SymbolOccurrence)>,
}

/// [`BlobRepository::delete_unreferenced`] 的结果：实际删除的 blob 与它们的 blob_chunks 关联行数
/// （每行对应向量库里一条片段向量，用来报告删掉了多少向量）。
#[derive(Debug, Clone, Default)]
pub struct DeletedBlobs {
    pub blob_names: Vec<String>,
    pub chunk_links: i64,
}

fn gc_unsupported<T>() -> OceResult<T> {
    Err(crate::errors::OceError::infra(
        "index gc is not supported by this repository",
    ))
}

#[async_trait]
pub trait BlobRepository: Send + Sync {
    async fn get(&self, blob_name: &str) -> OceResult<Option<Blob>>;
    async fn get_many(&self, blob_names: &[String]) -> OceResult<BTreeMap<String, Blob>>;
    async fn exists(&self, blob_name: &str) -> OceResult<bool>;
    async fn exists_many(&self, blob_names: &[String]) -> OceResult<BTreeMap<String, bool>>;
    async fn save(&self, blob: &Blob) -> OceResult<()>;
    async fn save_many(&self, blobs: &[Blob]) -> OceResult<()>;
    async fn delete(&self, blob_name: &str) -> OceResult<()>;
    async fn delete_many(&self, blob_names: &[String]) -> OceResult<()>;
    /// `None` = 全部 pending；`Some(names)` = 限定范围内的 pending。
    async fn find_pending(&self, blob_names: Option<&[String]>) -> OceResult<Vec<Blob>>;
    /// 全部 pending blob 的名字，只取标识，不组装聚合。
    async fn list_pending_names(&self) -> OceResult<Vec<String>>;
    async fn find_expired(&self, ttl_days: i64, batch_size: i64) -> OceResult<Vec<String>>;
    async fn touch_last_seen(&self, blob_names: &[String]) -> OceResult<()>;

    // blob_staging：worker 消费用的原文缓冲区
    async fn get_staging(&self, blob_name: &str) -> OceResult<Option<String>>;
    async fn save_staging(&self, blob_name: &str, content: &str) -> OceResult<()>;
    async fn delete_staging(&self, blob_name: &str) -> OceResult<()>;
    /// 有 staging 但长时间未处理的 pending blob（用于重新入队或清理）。
    async fn find_stale_with_staging(&self, stale_hours: i64, limit: i64)
    -> OceResult<Vec<String>>;

    /// 覆盖写入某 blob 的符号出现位置（先删后插）；`(content_hash, occurrence)`。
    /// Python 版在 save 内部隐式提取；这里由应用层在切块后显式调用一次。
    async fn save_symbols(
        &self,
        blob_name: &str,
        symbols: &[(String, SymbolOccurrence)],
    ) -> OceResult<()>;

    /// 条件状态更新：仅当 blob 当前状态仍为 `from` 时才改为 `to`（单条 UPDATE，原子）。
    /// `error_message` 同时写入（`None` 清空）。返回实际更新的行数。
    /// 用于并发收尾：避免较晚结束的任务用旧快照覆盖另一任务已提交的状态。
    async fn mark_status_if(
        &self,
        blob_names: &[String],
        from: BlobStatus,
        to: BlobStatus,
        error_message: Option<&str>,
    ) -> OceResult<u64>;

    /// 仅当 blob 仍为 pending 时 `retry_count += 1`；返回是否发生了更新。
    async fn increment_retry_if_pending(&self, blob_name: &str) -> OceResult<bool>;

    // ---- 以下为索引批量路径新增（Python 无对应方法）：把逐 blob 的多次往返合并成多行语句 ----

    /// 批量读 staging 原文；不存在的名字不出现在结果里。
    async fn get_staging_many(&self, blob_names: &[String]) -> OceResult<BTreeMap<String, String>> {
        let mut out = BTreeMap::new();
        for name in blob_names {
            if let Some(content) = self.get_staging(name).await? {
                out.insert(name.clone(), content);
            }
        }
        Ok(out)
    }

    /// 批量写 staging：`(blob_name, content)`，已存在的跳过。
    async fn save_staging_many(&self, items: &[(String, String)]) -> OceResult<()> {
        for (name, content) in items {
            self.save_staging(name, content).await?;
        }
        Ok(())
    }

    /// 批量读 `content_size`；不存在的名字不出现在结果里。只读，不构造完整 `Blob`（不加载 chunk 引用）。
    /// 默认实现退回 `get_many`，仓储实现可以覆盖成只查大小列。
    async fn content_sizes(&self, blob_names: &[String]) -> OceResult<BTreeMap<String, i64>> {
        Ok(self
            .get_many(blob_names)
            .await?
            .into_iter()
            .map(|(name, blob)| (name, blob.content_size))
            .collect())
    }

    async fn delete_staging_many(&self, blob_names: &[String]) -> OceResult<()> {
        for name in blob_names {
            self.delete_staging(name).await?;
        }
        Ok(())
    }

    /// 批量覆盖写入 blob_chunks 与符号（先删后插，均为多行语句）。**不触碰 blobs 行**，
    /// 因此不会用旧快照覆盖并发任务已提交的 status；状态只能经 `mark_status_if` 改变。
    async fn save_chunk_links(&self, _writes: &[ChunkedBlobWrite]) -> OceResult<()> {
        Err(crate::errors::OceError::infra(
            "save_chunk_links is not supported by this repository",
        ))
    }

    // ---- 以下为安全 GC 新增（Python 无对应方法）。默认实现报错而不是退化成不查引用的删除，
    // ---- 避免某个实现忘了覆盖时误删仍被存活链引用的 blob。

    /// GC 候选：`last_seen < seen_before`，且不被任何**存活链**引用的 blob 名，按名字升序分页
    /// （`after` 为上一页最后一个名字）。存活链 = `max(updated_at, last_used_at) >= cutoff` 的链，
    /// 与 [`ChainRepository::find_expired`] 的判定互补，所以 dry_run 时过期链尚未删除也能得到与实删一致的结果。
    /// `seen_before` 是 `cutoff` 与「本轮开始 − 宽限」中较早者：最近被上传、同步或查缺命中刷新过的 blob 不算候选。
    async fn find_unreferenced_expired(
        &self,
        _cutoff: DateTime<Utc>,
        _seen_before: DateTime<Utc>,
        _after: Option<&str>,
        _limit: i64,
    ) -> OceResult<Vec<String>> {
        gc_unsupported()
    }

    /// `blob_names` 里已登记、且除 `exclude_chains` 之外不被任何链引用的名字及其 `last_seen`（按链删除用；
    /// dry_run 时把将要删除的链当作已删除）。`exclude_chains` 不超过 100 个。
    async fn find_unreferenced(
        &self,
        _blob_names: &[String],
        _exclude_chains: &[String],
    ) -> OceResult<Vec<(String, DateTime<Utc>)>> {
        gc_unsupported()
    }

    /// 这些 blob 的 blob_chunks 关联行数（≈ 片段向量条数）。
    async fn count_chunk_links(&self, _blob_names: &[String]) -> OceResult<i64> {
        gc_unsupported()
    }

    /// 在当前写事务里复核并删除：只删仍不被任何链引用（不论链是否过期）、且（给了 `last_seen_before` 时）
    /// `last_seen` 仍早于它的 blob，连带 blob_chunks / 符号 / staging / 孤儿 chunk（同 `delete_many`）。
    /// 复核与删除在同一事务里，并发的 checkpoint 刚把它加进链、或同步刚刷新了 `last_seen` 时不会被删。
    /// PostgreSQL 先按名字顺序锁住候选行，再用新语句复核（读已提交下新语句看得到锁释放前提交的链成员）。
    /// 向量由调用方按返回的名字删除。
    async fn delete_unreferenced(
        &self,
        _blob_names: &[String],
        _last_seen_before: Option<DateTime<Utc>>,
    ) -> OceResult<DeletedBlobs> {
        gc_unsupported()
    }
}

#[async_trait]
pub trait ChainRepository: Send + Sync {
    async fn get(&self, chain_id: &str) -> OceResult<Option<Chain>>;
    async fn exists(&self, chain_id: &str) -> OceResult<bool>;
    async fn create(&self, members: &[String]) -> OceResult<Chain>;
    async fn get_members(&self, chain_id: &str) -> OceResult<BTreeSet<String>>;
    /// 链不存在返回 `None`；否则返回新版本号。
    async fn apply_checkpoint(
        &self,
        chain_id: &str,
        added: &[String],
        deleted: &[String],
    ) -> OceResult<Option<i32>>;
    async fn touch_members(&self, chain_id: &str) -> OceResult<()>;
    async fn delete(&self, chain_id: &str) -> OceResult<()>;
    /// 过期链：`max(updated_at, last_used_at) < now - ttl_days`（同步推进与检索使用都算使用）。
    async fn find_expired(&self, ttl_days: i64) -> OceResult<Vec<String>>;

    // ---- 以下为链使用时间与安全 GC 新增（Python 无对应方法）

    /// 记录链被检索使用（`last_used_at = now`）。默认不记录：不跟踪使用时间的实现只按 `updated_at` 判定过期。
    async fn touch_last_used(&self, _chain_id: &str) -> OceResult<()> {
        Ok(())
    }

    /// 全部链的摘要（不含成员），按创建时间升序。
    async fn list_summaries(&self) -> OceResult<Vec<ChainSummary>> {
        gc_unsupported()
    }

    /// 仅当链仍然过期（`max(updated_at, last_used_at) < cutoff`）时删除它及其成员，返回是否删除。
    /// 复核与删除在同一事务里：找出过期链之后、删除之前刚被同步或检索用过的链不会被删。
    async fn delete_if_expired(&self, _chain_id: &str, _cutoff: DateTime<Utc>) -> OceResult<bool> {
        gc_unsupported()
    }

    /// 按链删除：在当前写事务里先锁住链行、读出成员、再删除链与成员，返回删除时的成员（链不存在返回 `None`）。
    /// 读成员与删链在同一事务里，并发 checkpoint 推进出的新版本要么整个排在删除之前（成员是新名单），要么之后（链已不存在）。
    async fn delete_returning_members(&self, _chain_id: &str) -> OceResult<Option<Vec<String>>> {
        gc_unsupported()
    }

    /// 链里已登记的成员中，在 blobs 表里不存在、或状态不是 `ready`（`pending` / `error`）的名字
    /// （按名字升序，最多 `limit` 个）。checkpoint 提交时用：查缺之后、checkpoint 之前被清理掉（或被重新登记却没嵌入成功）
    /// 的 blob 会作为 `missing_blob_names` 返回给客户端补传并等就绪。
    /// 默认不检查（返回空）。
    async fn missing_members(&self, _chain_id: &str, _limit: i64) -> OceResult<Vec<String>> {
        Ok(Vec::new())
    }
}

#[async_trait]
pub trait ChunkRepository: Send + Sync {
    async fn get(&self, content_hash: &str) -> OceResult<Option<Chunk>>;
    async fn get_many(&self, content_hashes: &[String]) -> OceResult<BTreeMap<String, Chunk>>;
    async fn save(&self, chunk: &Chunk) -> OceResult<()>;
    async fn save_many(&self, chunks: &[Chunk]) -> OceResult<()>;
    async fn mark_embedded(&self, content_hashes: &[String]) -> OceResult<()>;
    async fn find_pending_for_blobs(
        &self,
        blob_names: &[String],
        limit: Option<i64>,
    ) -> OceResult<Vec<LocatedChunk>>;
}

/// 事务外的只读 chunk 查询（检索期使用，不占写事务）。
#[async_trait]
pub trait ChunkLookup: Send + Sync {
    /// 每个 blob 按 start_line 取第一个 chunk（路径召回补正文用）。
    async fn first_chunks(&self, blob_names: &[String]) -> OceResult<Vec<LocatedChunk>>;
    /// 检索工作集：checkpoint 链成员（链不存在返回 `None`）。
    async fn chain_members(&self, chain_id: &str) -> OceResult<Option<BTreeSet<String>>>;
    /// 同 `chain_members`，但返回已排序去重、可零拷贝共享的成员列表。
    /// 实现可按 `(chain_id, version)` 缓存；默认实现退化为每次从 `chain_members` 转换。
    async fn chain_members_shared(&self, chain_id: &str) -> OceResult<Option<Arc<[String]>>> {
        Ok(self
            .chain_members(chain_id)
            .await?
            .map(|members| members.into_iter().collect()))
    }
    /// `blob_names` 中仍处于 pending 的名字（只读）。
    /// 默认实现走 `blob_statuses`；SQL 实现只查 `status='pending'` 的行，避免对大工作集做分批 IN 查询。
    async fn pending_among(&self, blob_names: &[String]) -> OceResult<Vec<String>> {
        let statuses = self.blob_statuses(blob_names).await?;
        Ok(blob_names
            .iter()
            .filter(|name| statuses.get(*name) == Some(&BlobStatus::Pending))
            .cloned()
            .collect())
    }
    /// 已登记 blob 的状态；不存在的名字不出现在结果里。
    /// 检索/查询路径用它代替工作单元：SQLite 的工作单元以 `BEGIN IMMEDIATE` 开启，会和后台索引抢写锁。
    async fn blob_statuses(&self, blob_names: &[String])
    -> OceResult<BTreeMap<String, BlobStatus>>;
    /// `blob_names` 中已就绪（ready）且 `last_seen < before` 的名字（只读）。查缺命中刷新 `last_seen` 前先用它筛出
    /// 真正需要写的行，多数请求因此不必开写事务。默认返回空（不刷新）。
    async fn ready_seen_before(
        &self,
        _blob_names: &[String],
        _before: DateTime<Utc>,
    ) -> OceResult<Vec<String>> {
        Ok(Vec::new())
    }
}

/// 工作单元：一个事务内的三个仓储。`commit` 之前的写入对其它连接不可见；
/// 丢弃（drop）未提交的单元等同回滚。
#[async_trait]
pub trait UnitOfWork: Send {
    fn blobs(&self) -> &dyn BlobRepository;
    fn chunks(&self) -> &dyn ChunkRepository;
    fn chains(&self) -> &dyn ChainRepository;
    async fn commit(self: Box<Self>) -> OceResult<()>;
    async fn rollback(self: Box<Self>) -> OceResult<()>;
}

#[async_trait]
pub trait UnitOfWorkFactory: Send + Sync {
    async fn begin(&self) -> OceResult<Box<dyn UnitOfWork>>;

    /// 只读工作单元：同一事务内的多次读取看到一致快照，且不占写锁
    /// （SQLite 用延迟事务而非 `BEGIN IMMEDIATE`，PostgreSQL 用 `REPEATABLE READ READ ONLY`）。
    /// 只能调用读方法，写入的行为由实现决定（可能报错）。默认退回 `begin()`，其它实现者无需改动。
    async fn begin_read(&self) -> OceResult<Box<dyn UnitOfWork>> {
        self.begin().await
    }
}

// ---------------------------------------------------------------------------
// 向量与精确检索（oce-vector / oce-store 实现）
// ---------------------------------------------------------------------------

#[async_trait]
pub trait SearchStore: Send + Sync {
    /// 向量检索，返回按相似度降序的命中。
    async fn search(
        &self,
        query: &str,
        query_vector: &[f32],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
        vector_threshold: f64,
    ) -> OceResult<Vec<SearchHit>>;

    /// 同一工作集上的多条查询（子查询 / 改写变体）一次性检索，返回与 `queries` 一一对应的结果。
    /// 实现可以只扫一遍库同时计算多条查询的相似度；默认逐条调用 `search`。
    async fn search_batch(
        &self,
        queries: &[(String, Vec<f32>)],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
        vector_threshold: f64,
    ) -> OceResult<Vec<Vec<SearchHit>>> {
        let mut out = Vec::with_capacity(queries.len());
        for (query, vector) in queries {
            out.push(
                self.search(query, vector, allowed_blob_names, top_k, vector_threshold)
                    .await?,
            );
        }
        Ok(out)
    }
}

#[async_trait]
pub trait ExactSearchStore: Send + Sync {
    /// 按代码标识符精确召回已索引片段（symbol_occurrences）。
    async fn search_exact(
        &self,
        identifiers: &[String],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
    ) -> OceResult<Vec<SearchHit>>;

    /// 大检索范围下的「受限 exact」：只用 scope 内定义/端点片段数不超过 `max_definitions` 的高选择性标识符
    /// （标识符连同它的小写变体一起计数，与 `search_exact` 的匹配口径相同），合并后至多返回 `max_hits` 条。
    /// scope 的大小上限由调用方负责，实现不应再套用自己为完整模式设的上限；`allowed_blob_names` 为空时返回空。
    ///
    /// 默认实现逐个标识符调用 [`Self::search_exact`]、取 `max_definitions + 1` 条判断是否超限，
    /// 因而仍受 `search_exact` 自身的限制；符号表实现（`oce-store`）覆盖为不受完整模式上限约束、只给留下的命中取正文。
    async fn search_exact_selective(
        &self,
        identifiers: &[String],
        allowed_blob_names: &[String],
        max_definitions: usize,
        max_hits: usize,
    ) -> OceResult<SelectiveExact> {
        let mut out = SelectiveExact::default();
        if allowed_blob_names.is_empty() || max_hits == 0 {
            return Ok(out);
        }
        let mut seen = BTreeSet::new();
        let mut kept: Vec<SearchHit> = Vec::new();
        for identifier in identifiers {
            if identifier.is_empty() || !seen.insert(identifier.as_str()) {
                continue;
            }
            let probe = self
                .search_exact(
                    std::slice::from_ref(identifier),
                    Some(allowed_blob_names),
                    max_definitions.saturating_add(1),
                )
                .await?;
            if probe.len() > max_definitions {
                out.dropped_identifiers += 1;
            } else if !probe.is_empty() {
                out.used_identifiers += 1;
                kept.extend(probe);
            }
        }
        out.hits = SelectiveExact::merge_hits(kept, max_hits);
        Ok(out)
    }
}

/// 标识符「出现位置」召回（grep 式）：在 scope 内找出正文含这些标识符的 chunk（含引用，不只是定义）。
///
/// 与 [`ExactSearchStore`] 的区别：后者只查索引时写入的定义/端点符号表；本端口直接在 chunk 正文上做
/// 大小写不敏感的子串匹配，已建好索引的仓库无需重建即可生效，也没有 scope 大小上限。
/// 实现需要自带耗时/数量上限；后端做不到时应返回空而不是报错。
#[async_trait]
pub trait IdentSearchStore: Send + Sync {
    /// `terms` 里以 `@` 开头的是注解（`@CestcIgnore`），实现据此把「处理用法」
    /// （`@interface X`、`X.class`、`getAnnotation` …）排在只是贴了注解的业务代码前面。
    /// 命中最多 `top_k` 条、每个文件最多 `max_per_path` 条，`score` 归一到 (0, 1]。
    async fn search_ident(
        &self,
        terms: &[IdentTerm],
        allowed_blob_names: &[String],
        top_k: usize,
        max_per_path: usize,
    ) -> OceResult<IdentRecall>;
}

/// 写入向量库的一个 chunk 条目。
#[derive(Debug, Clone)]
pub struct VectorItem {
    pub chunk_id: String,
    pub content_hash: String,
    pub content: String,
    pub blob_name: String,
    pub path: String,
    pub start_line: u32,
    pub end_line: u32,
    pub dense_vector: Vec<f32>,
    /// 嵌入输入指纹（[`EmbedKey`]）：嵌入器给出了配置指纹时才有。后端可以存下它，供之后内容不变的
    /// 出现位置按指纹复用这条向量（[`VectorIndex::vectors_by_embed_keys`]）；不支持的后端忽略。
    pub embed_key: Option<EmbedKey>,
}

#[async_trait]
pub trait VectorIndex: Send + Sync {
    async fn upsert(&self, items: &[VectorItem]) -> OceResult<()>;
    async fn delete(&self, blob_names: &[String]) -> OceResult<()>;
    /// 存储报表用的统计；拿不到时返回 mode="unavailable"。
    async fn stats(&self) -> OceResult<VectorStoreStat> {
        Ok(VectorStoreStat {
            mode: "unavailable".to_owned(),
            ..Default::default()
        })
    }
    /// 按嵌入输入指纹取已存的原始向量（增量建索引复用：新 blob 里逐字未变的出现位置不再重新嵌入）。
    /// 返回命中的指纹 → 写入时的原始向量（逐位不变）；没有的指纹不出现。默认不支持：返回空，调用方照常嵌入。
    async fn vectors_by_embed_keys(
        &self,
        _keys: &[EmbedKey],
    ) -> OceResult<HashMap<EmbedKey, Vec<f32>>> {
        Ok(HashMap::new())
    }
    /// 记一笔增量复用的观测，累加进存储报表的 `vector.embed_reuse`。默认不记。
    fn record_embed_reuse(&self, _delta: &EmbedReuseStat) {}
}

/// 路径文档（文件名语义检索）。
#[derive(Debug, Clone)]
pub struct PathDoc {
    pub path_id: String,
    pub blob_name: String,
    pub path: String,
    pub path_document: String,
    pub path_vector: Vec<f32>,
    /// 路径文档的嵌入输入指纹（`embed_key(指纹, path_document)`），含义同 [`VectorItem::embed_key`]。
    pub embed_key: Option<EmbedKey>,
}

#[async_trait]
pub trait PathSearchStore: Send + Sync {
    async fn search_paths(
        &self,
        query_vector: &[f32],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
    ) -> OceResult<Vec<PathSearchResult>>;
    /// 返回插入条数。
    async fn insert(&self, path_docs: &[PathDoc]) -> OceResult<usize>;
    async fn delete_by_blob_names(&self, blob_names: &[String]) -> OceResult<()>;
    /// 按嵌入输入指纹取已存的原始路径向量（同 [`VectorIndex::vectors_by_embed_keys`]）。默认不支持。
    async fn path_vectors_by_embed_keys(
        &self,
        _keys: &[EmbedKey],
    ) -> OceResult<HashMap<EmbedKey, Vec<f32>>> {
        Ok(HashMap::new())
    }
}

// ---------------------------------------------------------------------------
// 模型调用（oce-providers 实现）
// ---------------------------------------------------------------------------

#[async_trait]
pub trait Embedder: Send + Sync {
    /// 批量文档向量化，返回与输入等长的向量列表。
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>>;
    /// 查询向量化（与文档同 model + 同维度）。
    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>>;
    /// 文档嵌入的配置指纹：决定结果的全部参数（模型、维度、文档侧 input_type、切段窗口与重叠），
    /// 同一指纹下逐字相同的输入可以互换结果（见 [`crate::chunk::EmbedKey`]）。
    /// `None` = 给不出（不参与增量复用）。默认 `None`。
    async fn document_fingerprint(&self) -> OceResult<Option<String>> {
        Ok(None)
    }
    /// 同 [`Self::embed_documents`]，并返回实际产出这批向量的那份配置的指纹（与向量取自同一个委托，
    /// 不会因为并发重载凭据而张冠李戴）。默认指纹为 `None`。
    async fn embed_documents_fingerprinted(
        &self,
        texts: &[String],
    ) -> OceResult<(Vec<Vec<f32>>, Option<String>)> {
        Ok((self.embed_documents(texts).await?, None))
    }
}

/// 一次重排的结果，以及分数是否来自重排模型。
#[derive(Debug, Clone, PartialEq)]
pub struct RerankOutcome {
    pub hits: Vec<SearchHit>,
    /// `true`：分数来自重排模型（候选全部被淘汰的空结果也算）；`false`：原样返回了候选
    /// （未启用、请求失败降级为检索原顺序），分数仍是召回分数，不能与重排分数放在一起比较。
    pub scored: bool,
}

#[async_trait]
pub trait Reranker: Send + Sync {
    /// 对召回结果精排，返回重排后的列表。
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>>;

    /// 同 [`Reranker::rerank`]，另报告分数是否来自重排模型。只凭「分数与输入相同」分不清降级与恰好同分
    /// （精确召回候选原分数 1.0，重排分数取整后也是 1.0），所以生产实现（`OpenAIReranker`、`NoopReranker`、
    /// 凭据委托）都显式报告；默认实现按「没有任何分数被替换」推断，只供不区分两者的简单实现使用。
    async fn rerank_checked(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<RerankOutcome> {
        let owned = |h: &SearchHit| {
            let (blob, path, start, end, discriminator) = h.key();
            (
                blob.to_owned(),
                path.to_owned(),
                start,
                end,
                discriminator.to_owned(),
            )
        };
        let input: HashMap<_, f64> = hits.iter().map(|h| (owned(h), h.score)).collect();
        let hits = self.rerank(query, hits).await?;
        let scored = hits.is_empty()
            || hits
                .iter()
                .any(|h| input.get(&owned(h)).is_none_or(|s| *s != h.score));
        Ok(RerankOutcome { hits, scored })
    }
}

/// 不重排（原样返回）。
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopReranker;

#[async_trait]
impl Reranker for NoopReranker {
    async fn rerank(&self, _query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        Ok(hits)
    }

    async fn rerank_checked(&self, _query: &str, hits: Vec<SearchHit>) -> OceResult<RerankOutcome> {
        Ok(RerankOutcome {
            hits,
            scored: false,
        })
    }
}

/// 统一的 LLM 聊天客户端：reranker / rewriter / intent 三个消费者共享。
/// 额外参数（model / temperature / max_tokens …）经 `options` 透传。
#[async_trait]
pub trait LLMClient: Send + Sync {
    async fn chat(&self, messages: &[ChatMessage], options: &Value) -> OceResult<String>;
}

#[derive(Debug, Clone)]
pub struct ChatMessage {
    pub role: String,
    pub content: String,
}

impl ChatMessage {
    pub fn user(content: impl Into<String>) -> Self {
        Self {
            role: "user".to_owned(),
            content: content.into(),
        }
    }

    pub fn system(content: impl Into<String>) -> Self {
        Self {
            role: "system".to_owned(),
            content: content.into(),
        }
    }
}

// ---------------------------------------------------------------------------
// 切块（oce-chunk 实现）
// ---------------------------------------------------------------------------

/// 同步 CPU 计算；应用层在 `spawn_blocking` 中调用，不阻塞 tokio 工作线程。
pub trait Chunker: Send + Sync {
    /// 空内容或纯空白返回空列表；返回的每个 chunk 文本必须等于其声明行区间的原文。
    fn chunk(&self, content: &str, path: &str) -> Vec<Chunk>;
}

// ---------------------------------------------------------------------------
// 队列（oce-queue 实现）
// ---------------------------------------------------------------------------

#[async_trait]
pub trait Queue: Send + Sync {
    /// 投递待处理 blob（幂等，去重防幽灵消息）。
    async fn enqueue(&self, blob_name: &str) -> OceResult<()>;
    /// 阻塞取一个 blob_name，超时返回 `None`。
    async fn dequeue(&self, timeout_secs: u64) -> OceResult<Option<String>>;
    /// 非阻塞地再取最多 `max` 个 blob_name（同样已移入处理中，需逐个 ack/fail），队列空时返回空。
    /// worker 微批用：先 `dequeue` 阻塞取一个，再用它补齐。默认实现不批量（返回空），旧实现者不受影响。
    async fn try_dequeue_many(&self, _max: usize) -> OceResult<Vec<String>> {
        Ok(Vec::new())
    }
    /// 确认完成：从处理中队列移除。
    async fn ack(&self, blob_name: &str) -> OceResult<()>;
    /// 失败：从处理中队列移除（重试逻辑由 DB 层处理）。
    async fn fail(&self, blob_name: &str) -> OceResult<()>;
    /// 主队列待处理条数。
    async fn size(&self) -> OceResult<usize>;
    /// 启动时恢复处理中队列残留，返回恢复条数。
    async fn recover_processing(&self) -> OceResult<usize>;
    /// 在飞 blob_name 集合（主队列 ∪ 处理中）。
    async fn inflight_set(&self) -> OceResult<BTreeSet<String>>;
    /// 清空队列全部状态，返回清除的在飞条数；调用方保证没有 worker 在消费。
    async fn purge(&self) -> OceResult<usize>;
    /// 只保留给定 blob_name，其余全部剔除，返回剔除条数。
    async fn retain(&self, blob_names: &BTreeSet<String>) -> OceResult<usize>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(path: &str, score: f64) -> SearchHit {
        SearchHit {
            blob_name: format!("blob:{path}"),
            path: path.to_owned(),
            content: String::new(),
            score,
            content_hash: format!("h-{path}"),
            start_line: 1,
            end_line: 2,
        }
    }

    /// 只实现 `rerank`：给第一个候选打 `score` 分，其余淘汰。
    struct FirstOnly(f64);

    #[async_trait]
    impl Reranker for FirstOnly {
        async fn rerank(&self, _query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
            Ok(hits
                .into_iter()
                .take(1)
                .map(|h| SearchHit { score: self.0, ..h })
                .collect())
        }
    }

    #[tokio::test]
    async fn default_rerank_checked_infers_from_replaced_scores() {
        let input = || vec![hit("a", 0.5), hit("b", 0.4)];
        // 分数被替换：已评分。
        let out = FirstOnly(0.9).rerank_checked("q", input()).await.unwrap();
        assert!(out.scored);
        assert_eq!(out.hits.len(), 1);
        // 分数与输入相同：默认实现只能推断为原样返回（生产实现显式报告，不走这里）。
        assert!(
            !FirstOnly(0.5)
                .rerank_checked("q", input())
                .await
                .unwrap()
                .scored
        );
        // 全部被淘汰的空结果算已评分。
        assert!(
            FirstOnly(0.9)
                .rerank_checked("q", vec![])
                .await
                .unwrap()
                .scored
        );
        // Noop 显式报告未评分。
        let out = NoopReranker.rerank_checked("q", input()).await.unwrap();
        assert!(!out.scored);
        assert_eq!(out.hits, input());
    }
}
