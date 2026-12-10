//! model_credentials 表的 SQL 实现：`CredentialAdminStore` 与 `CredentialResolver`。
//!
//! 对应 Python `infrastructure/persistence/credential_admin_store.py` 与
//! `infrastructure/embed/credential_embedder.py::_resolve_config` 的 SQL。
//! 双方言：SQLite 用 `?`，PG 用 `$n`；整数一律 i64，时间一律 `DateTime<Utc>`。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use oce_core::credentials::{
    ActiveCredential, ActiveGroup, CHANNEL_PURPOSES, CREDENTIAL_KINDS, CredentialAdminStore,
    CredentialCreate, CredentialPatch, CredentialRecord, CredentialResolver, GROUP_KINDS,
    ModelGroupAdminStore, ModelGroupCreate, ModelGroupPatch, ModelGroupRecord, api_key_last4,
    purpose_allows_index, purpose_allows_query,
};
use oce_core::{OceError, OceResult};
use oce_db::DbPool;
use sha2::{Digest, Sha256};
use sqlx::FromRow;
use sqlx::postgres::PgRow;
use sqlx::sqlite::SqliteRow;

const DEFAULT_STATUS: &str = "active";
const DEFAULT_PRIORITY: i64 = 100;
const DEFAULT_TIMEOUT_SECONDS: i64 = 30;
const DEFAULT_PURPOSE: &str = "all";
const GROUP_STATUS_ACTIVE: &str = "active";
const GROUP_STATUS_DISABLED: &str = "disabled";

/// 与 `model_credentials` 表列一一对应的行。
#[derive(Debug, Clone, FromRow)]
struct Row {
    id: i64,
    kind: String,
    provider: Option<String>,
    name: String,
    api_key: String,
    api_key_hash: String,
    endpoint: Option<String>,
    model: Option<String>,
    status: String,
    priority: i64,
    timeout_seconds: i64,
    rate_limit: Option<i64>,
    note: Option<String>,
    dimensions: Option<i64>,
    max_batch_size: Option<i64>,
    max_batch_chars: Option<i64>,
    max_input_chars: Option<i64>,
    input_overlap_chars: Option<i64>,
    top_n: Option<i64>,
    min_score: Option<f64>,
    tpm_limit: Option<i64>,
    max_candidates: Option<i64>,
    output_top_k: Option<i64>,
    snippet_chars: Option<i64>,
    num_rewrites: Option<i64>,
    last_used_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    group_id: Option<i64>,
    max_concurrency: Option<i64>,
    query_priority: Option<i64>,
    purpose: String,
}

/// 绑定参数的动态值，两种方言共用同一份列顺序。
enum Arg {
    Int(Option<i64>),
    Float(Option<f64>),
    Text(Option<String>),
    Time(DateTime<Utc>),
}

macro_rules! bind_all {
    ($q:expr, $args:expr) => {{
        let mut q = $q;
        for a in $args {
            q = match a {
                Arg::Int(v) => q.bind(v),
                Arg::Float(v) => q.bind(v),
                Arg::Text(v) => q.bind(v),
                Arg::Time(v) => q.bind(v),
            };
        }
        q
    }};
}

fn hash_key(api_key: &str) -> String {
    hex::encode(Sha256::digest(api_key.as_bytes()))
}

fn validate_kind(kind: &str) -> OceResult<()> {
    if CREDENTIAL_KINDS.contains(&kind) {
        Ok(())
    } else {
        Err(OceError::Validation {
            message: format!("kind must be one of {CREDENTIAL_KINDS:?}, got {kind:?}"),
            code: "VALIDATION_ERROR".into(),
            details: Default::default(),
        })
    }
}

/// 渠道用途必须是 `CHANNEL_PURPOSES` 之一（422，路径 `body.purpose`）。
fn validate_purpose(purpose: Option<&str>) -> OceResult<()> {
    match purpose {
        Some(p) if !CHANNEL_PURPOSES.contains(&p) => Err(group_field_invalid(
            "purpose",
            format!("purpose must be one of {CHANNEL_PURPOSES:?}, got {p:?}"),
        )),
        _ => Ok(()),
    }
}

/// `group_id` 校验失败（422）：字段路径与 FastAPI 风格一致，放进 details 的 `loc`。
fn group_id_invalid(message: String) -> OceError {
    group_field_invalid("group_id", message)
}

/// 请求体字段校验失败（422），`field` 为字段名，路径形如 `["body", field]`。
fn group_field_invalid(field: &str, message: String) -> OceError {
    OceError::Validation {
        message,
        code: "VALIDATION_ERROR".into(),
        details: [("loc".to_string(), serde_json::json!(["body", field]))].into(),
    }
}

fn validate_group_status(status: &str) -> OceResult<()> {
    if status == GROUP_STATUS_ACTIVE || status == GROUP_STATUS_DISABLED {
        Ok(())
    } else {
        Err(group_field_invalid(
            "status",
            format!("status must be 'active' or 'disabled', got {status:?}"),
        ))
    }
}

/// 分组行内数值的不变量校验：在写事务里对「套用补丁之后的行内实际值」执行，
/// 防止并发 PATCH 各自按旧快照校验通过、却合并出非法组合（如窗口 200、重叠 500）。
/// 只管行内两列都有值的情况；环境变量回落的组合由应用层校验。
fn validate_group_invariants(row: &GroupRow) -> OceResult<()> {
    if let Some(d) = row.dimensions.filter(|d| *d <= 0) {
        return Err(group_field_invalid(
            "dimensions",
            format!("dimensions must be > 0, got {d}"),
        ));
    }
    if let Some(m) = row.max_input_chars.filter(|m| *m <= 0) {
        return Err(group_field_invalid(
            "max_input_chars",
            format!("max_input_chars must be > 0, got {m}"),
        ));
    }
    if let Some(o) = row.input_overlap_chars.filter(|o| *o < 0) {
        return Err(group_field_invalid(
            "input_overlap_chars",
            format!("input_overlap_chars must be >= 0, got {o}"),
        ));
    }
    if let (Some(m), Some(o)) = (row.max_input_chars, row.input_overlap_chars)
        && o >= m
    {
        return Err(group_field_invalid(
            "input_overlap_chars",
            format!("input_overlap_chars ({o}) must be < max_input_chars ({m})"),
        ));
    }
    Ok(())
}

/// `model_groups` 行；`channel_count` / `active_channel_count` 由查询里的子查询给出。
#[derive(Debug, Clone, FromRow)]
struct GroupRow {
    id: i64,
    kind: String,
    name: String,
    model: String,
    status: String,
    dimensions: Option<i64>,
    max_input_chars: Option<i64>,
    input_overlap_chars: Option<i64>,
    query_instruction: Option<String>,
    top_n: Option<i64>,
    min_score: Option<f64>,
    note: Option<String>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    channel_count: i64,
    active_channel_count: i64,
}

/// 带渠道计数的分组查询前缀（SQLite 与 PG 通用）。
const GROUP_SELECT: &str = "SELECT g.*, \
    (SELECT COUNT(*) FROM model_credentials c WHERE c.group_id = g.id) AS channel_count, \
    (SELECT COUNT(*) FROM model_credentials c WHERE c.group_id = g.id AND c.status = 'active') \
    AS active_channel_count FROM model_groups g";

impl GroupRow {
    fn to_record(&self) -> ModelGroupRecord {
        ModelGroupRecord {
            id: self.id,
            kind: self.kind.clone(),
            name: self.name.clone(),
            model: self.model.clone(),
            status: self.status.clone(),
            dimensions: self.dimensions,
            max_input_chars: self.max_input_chars,
            input_overlap_chars: self.input_overlap_chars,
            query_instruction: self.query_instruction.clone(),
            top_n: self.top_n,
            min_score: self.min_score,
            note: self.note.clone(),
            channel_count: self.channel_count,
            active_channel_count: self.active_channel_count,
            created_at: Some(self.created_at),
            updated_at: Some(self.updated_at),
        }
    }

    fn to_active(&self, channels: Vec<ActiveCredential>) -> ActiveGroup {
        ActiveGroup {
            id: self.id,
            kind: self.kind.clone(),
            name: self.name.clone(),
            model: self.model.clone(),
            dimensions: self.dimensions,
            max_input_chars: self.max_input_chars,
            input_overlap_chars: self.input_overlap_chars,
            query_instruction: self.query_instruction.clone(),
            top_n: self.top_n,
            min_score: self.min_score,
            channels,
        }
    }
}

/// 只取 id 的行（INSERT ... RETURNING id、加锁查询）。
#[derive(Debug, Clone, FromRow)]
struct IdRow {
    id: i64,
}

/// 只取 kind 的行（校验凭据归属时读分组 kind）。
#[derive(Debug, Clone, FromRow)]
struct KindRow {
    kind: String,
}

/// 只取计数的行。
#[derive(Debug, Clone, FromRow)]
struct CountRow {
    n: i64,
}

/// 跨方言事务：分组的创建 / 启用 / 删除都要在一个事务里完成。
enum Tx {
    Sqlite(sqlx::Transaction<'static, sqlx::Sqlite>),
    Postgres(sqlx::Transaction<'static, sqlx::Postgres>),
}

impl Tx {
    async fn fetch<T>(&mut self, sql: &str, args: Vec<Arg>) -> Result<Vec<T>, sqlx::Error>
    where
        T: for<'r> FromRow<'r, SqliteRow> + for<'r> FromRow<'r, PgRow> + Send + Unpin,
    {
        match self {
            Tx::Sqlite(t) => {
                bind_all!(sqlx::query_as::<_, T>(sql), args)
                    .fetch_all(&mut **t)
                    .await
            }
            Tx::Postgres(t) => {
                bind_all!(sqlx::query_as::<_, T>(sql), args)
                    .fetch_all(&mut **t)
                    .await
            }
        }
    }

    async fn execute(&mut self, sql: &str, args: Vec<Arg>) -> Result<u64, sqlx::Error> {
        match self {
            Tx::Sqlite(t) => bind_all!(sqlx::query(sql), args)
                .execute(&mut **t)
                .await
                .map(|r| r.rows_affected()),
            Tx::Postgres(t) => bind_all!(sqlx::query(sql), args)
                .execute(&mut **t)
                .await
                .map(|r| r.rows_affected()),
        }
    }

    async fn commit(self) -> Result<(), sqlx::Error> {
        match self {
            Tx::Sqlite(t) => t.commit().await,
            Tx::Postgres(t) => t.commit().await,
        }
    }
}

impl Row {
    fn to_record(&self) -> CredentialRecord {
        CredentialRecord {
            id: self.id,
            kind: self.kind.clone(),
            provider: self.provider.clone(),
            name: self.name.clone(),
            status: self.status.clone(),
            priority: self.priority,
            query_priority: self.query_priority,
            purpose: self.purpose.clone(),
            endpoint: self.endpoint.clone(),
            model: self.model.clone(),
            timeout_seconds: self.timeout_seconds,
            rate_limit: self.rate_limit,
            note: self.note.clone(),
            group_id: self.group_id,
            max_concurrency: self.max_concurrency,
            dimensions: self.dimensions,
            max_batch_size: self.max_batch_size,
            max_batch_chars: self.max_batch_chars,
            max_input_chars: self.max_input_chars,
            input_overlap_chars: self.input_overlap_chars,
            top_n: self.top_n,
            min_score: self.min_score,
            tpm_limit: self.tpm_limit,
            max_candidates: self.max_candidates,
            output_top_k: self.output_top_k,
            snippet_chars: self.snippet_chars,
            num_rewrites: self.num_rewrites,
            api_key_last4: api_key_last4(&self.api_key),
            last_used_at: self.last_used_at,
            created_at: Some(self.created_at),
            updated_at: Some(self.updated_at),
        }
    }

    fn to_active(&self) -> ActiveCredential {
        ActiveCredential {
            id: self.id,
            kind: self.kind.clone(),
            provider: self.provider.clone(),
            name: self.name.clone(),
            api_key: self.api_key.clone(),
            endpoint: self.endpoint.clone(),
            model: self.model.clone(),
            priority: self.priority,
            query_priority: self.query_priority,
            purpose: self.purpose.clone(),
            timeout_seconds: self.timeout_seconds,
            rate_limit: self.rate_limit,
            max_concurrency: self.max_concurrency,
            group_id: self.group_id,
            dimensions: self.dimensions,
            max_batch_size: self.max_batch_size,
            max_batch_chars: self.max_batch_chars,
            max_input_chars: self.max_input_chars,
            input_overlap_chars: self.input_overlap_chars,
            top_n: self.top_n,
            min_score: self.min_score,
            tpm_limit: self.tpm_limit,
            max_candidates: self.max_candidates,
            output_top_k: self.output_top_k,
            snippet_chars: self.snippet_chars,
            num_rewrites: self.num_rewrites,
        }
    }

    fn from_create(data: CredentialCreate, now: DateTime<Utc>) -> Self {
        Self {
            id: 0,
            kind: data.kind,
            provider: data.provider,
            name: data.name,
            api_key_hash: hash_key(&data.api_key),
            api_key: data.api_key,
            endpoint: data.endpoint,
            model: data.model,
            status: data.status.unwrap_or_else(|| DEFAULT_STATUS.into()),
            priority: data.priority.unwrap_or(DEFAULT_PRIORITY),
            timeout_seconds: data.timeout_seconds.unwrap_or(DEFAULT_TIMEOUT_SECONDS),
            rate_limit: data.rate_limit,
            note: data.note,
            dimensions: data.dimensions,
            max_batch_size: data.max_batch_size,
            max_batch_chars: data.max_batch_chars,
            max_input_chars: data.max_input_chars,
            input_overlap_chars: data.input_overlap_chars,
            top_n: data.top_n,
            min_score: data.min_score,
            tpm_limit: data.tpm_limit,
            max_candidates: data.max_candidates,
            output_top_k: data.output_top_k,
            snippet_chars: data.snippet_chars,
            num_rewrites: data.num_rewrites,
            last_used_at: None,
            created_at: now,
            updated_at: now,
            // 创建时 0 / 缺省都视为未归组
            group_id: data.group_id.filter(|g| *g != 0),
            max_concurrency: data.max_concurrency,
            // 0 / 缺省 = 不单独设置（与 priority 相同）
            query_priority: data.query_priority.filter(|p| *p != 0),
            purpose: data.purpose.unwrap_or_else(|| DEFAULT_PURPOSE.into()),
        }
    }

    /// `None` 字段保持不变；`api_key` 非空时同步刷新 hash。
    fn apply_patch(&mut self, p: CredentialPatch) {
        macro_rules! set {
            ($($f:ident),*) => { $( if let Some(v) = p.$f { self.$f = v; } )* };
        }
        macro_rules! set_opt {
            ($($f:ident),*) => { $( if p.$f.is_some() { self.$f = p.$f; } )* };
        }
        set!(kind, name, status, priority, timeout_seconds, purpose);
        set_opt!(
            provider,
            endpoint,
            model,
            rate_limit,
            note,
            dimensions,
            max_batch_size,
            max_batch_chars,
            max_input_chars,
            input_overlap_chars,
            top_n,
            min_score,
            tpm_limit,
            max_candidates,
            output_top_k,
            snippet_chars,
            num_rewrites,
            max_concurrency
        );
        // group_id：Some(0) = 移出分组（置空）
        if let Some(g) = p.group_id {
            self.group_id = if g == 0 { None } else { Some(g) };
        }
        // query_priority：Some(0) = 清空（回到与 priority 相同）
        if let Some(q) = p.query_priority {
            self.query_priority = if q == 0 { None } else { Some(q) };
        }
        if let Some(key) = p.api_key.filter(|k| !k.is_empty()) {
            self.api_key_hash = hash_key(&key);
            self.api_key = key;
        }
    }

    /// 补丁实际要改的列名（与 `apply_patch` 的生效条件一致；`api_key` 连带 `api_key_hash`）。
    /// PATCH 只更新这些列，避免并发修改不同字段时用读到的旧快照互相覆盖。
    fn patched_columns(p: &CredentialPatch) -> Vec<&'static str> {
        let mut cols = Vec::new();
        macro_rules! touched {
            ($($f:ident),*) => { $( if p.$f.is_some() { cols.push(stringify!($f)); } )* };
        }
        touched!(
            kind,
            name,
            status,
            priority,
            timeout_seconds,
            provider,
            endpoint,
            model,
            rate_limit,
            note,
            dimensions,
            max_batch_size,
            max_batch_chars,
            max_input_chars,
            input_overlap_chars,
            top_n,
            min_score,
            tpm_limit,
            max_candidates,
            output_top_k,
            snippet_chars,
            num_rewrites,
            max_concurrency,
            group_id,
            query_priority,
            purpose
        );
        if p.api_key.as_deref().is_some_and(|k| !k.is_empty()) {
            cols.extend(["api_key", "api_key_hash"]);
        }
        cols
    }

    /// 可写列（不含 id / last_used_at）及其值，INSERT 与 UPDATE 共用。
    fn columns(&self) -> Vec<(&'static str, Arg)> {
        let t = |v: &String| Arg::Text(Some(v.clone()));
        let ot = |v: &Option<String>| Arg::Text(v.clone());
        vec![
            ("kind", t(&self.kind)),
            ("provider", ot(&self.provider)),
            ("name", t(&self.name)),
            ("api_key", t(&self.api_key)),
            ("api_key_hash", t(&self.api_key_hash)),
            ("endpoint", ot(&self.endpoint)),
            ("model", ot(&self.model)),
            ("status", t(&self.status)),
            ("priority", Arg::Int(Some(self.priority))),
            ("timeout_seconds", Arg::Int(Some(self.timeout_seconds))),
            ("rate_limit", Arg::Int(self.rate_limit)),
            ("note", ot(&self.note)),
            ("dimensions", Arg::Int(self.dimensions)),
            ("max_batch_size", Arg::Int(self.max_batch_size)),
            ("max_batch_chars", Arg::Int(self.max_batch_chars)),
            ("max_input_chars", Arg::Int(self.max_input_chars)),
            ("input_overlap_chars", Arg::Int(self.input_overlap_chars)),
            ("top_n", Arg::Int(self.top_n)),
            ("min_score", Arg::Float(self.min_score)),
            ("tpm_limit", Arg::Int(self.tpm_limit)),
            ("max_candidates", Arg::Int(self.max_candidates)),
            ("output_top_k", Arg::Int(self.output_top_k)),
            ("snippet_chars", Arg::Int(self.snippet_chars)),
            ("num_rewrites", Arg::Int(self.num_rewrites)),
            ("group_id", Arg::Int(self.group_id)),
            ("max_concurrency", Arg::Int(self.max_concurrency)),
            ("query_priority", Arg::Int(self.query_priority)),
            ("purpose", t(&self.purpose)),
            ("created_at", Arg::Time(self.created_at)),
            ("updated_at", Arg::Time(self.updated_at)),
        ]
    }
}

fn map_db(err: sqlx::Error) -> OceError {
    OceError::infra(format!("credential store: {err}"))
}

/// 唯一约束冲突 → `CredentialConflict`，其余为基础设施错误。
fn map_write(err: sqlx::Error) -> OceError {
    if err
        .as_database_error()
        .is_some_and(|e| e.is_unique_violation())
    {
        OceError::CredentialConflict("该 kind + model 下已存在相同 api_key 的凭据".into())
    } else {
        map_db(err)
    }
}

/// 分组写入：唯一约束（同名或并发启用撞部分唯一索引）与 PG 死锁 / 序列化失败都按冲突处理。
fn map_group_write(err: sqlx::Error) -> OceError {
    let conflict = err.as_database_error().is_some_and(|e| {
        e.is_unique_violation() || matches!(e.code().as_deref(), Some("40P01" | "40001"))
    });
    if conflict {
        OceError::CredentialConflict("分组名已存在，或同 kind 下已有其它启用的分组".into())
    } else {
        map_db(err)
    }
}

#[derive(Clone)]
pub struct SqlCredentialStore {
    pool: DbPool,
    /// 嵌入默认值 `(默认窗口 max_input_chars, 默认预算 max_batch_chars)`，由装配层按环境变量注入。
    /// 未注入时「渠道预算 ≥ 分组窗口」的交叉校验只在两边都有显式值时生效。
    embed_defaults: Option<(i64, i64)>,
    /// 向量库稠密向量维度（`MILVUS_DENSE_DIM`）。注入后，嵌入分组在事务结束时处于启用状态
    /// 就必须满足 `dimensions == dense_dim` 且至少有一个可用渠道；未注入则跳过这项校验。
    dense_dim: Option<i64>,
}

impl SqlCredentialStore {
    pub fn new(pool: DbPool) -> Self {
        Self {
            pool,
            embed_defaults: None,
            dense_dim: None,
        }
    }

    /// 注入向量库稠密维度：启用嵌入分组（`activate_group`、`update_group` 最终为启用、
    /// 以 `active` 创建）时，在持锁后的事务内复验分组维度等于它，且至少有一个可用渠道
    /// （active、endpoint 与 model 非空、有效预算 ≥ 有效窗口）；不满足返回 `Validation` 并回滚。
    pub fn with_dense_dim(mut self, dense_dim: i64) -> Self {
        self.dense_dim = Some(dense_dim);
        self
    }

    /// 注入嵌入默认值：分组有效窗口 = 分组 `max_input_chars`（>0）否则 `max_input_chars` 默认值；
    /// 渠道有效预算 = 渠道 `max_batch_chars`（>0）否则 `max_batch_chars` 默认值。
    /// 存储层在写事务内据此复验「嵌入分组内每个启用渠道：有效预算 ≥ 分组有效窗口」，
    /// 兜住应用层按旧快照校验的并发竞态。
    pub fn with_embed_defaults(mut self, max_input_chars: i64, max_batch_chars: i64) -> Self {
        self.embed_defaults = Some((max_input_chars, max_batch_chars));
        self
    }

    /// 方言占位符：SQLite `?`，PG `$n`（n 从 1 起）。
    fn ph(&self, n: usize) -> String {
        match self.pool {
            DbPool::Sqlite(_) => "?".to_string(),
            DbPool::Postgres(_) => format!("${n}"),
        }
    }

    async fn fetch_rows(&self, sql: &str, args: Vec<Arg>) -> OceResult<Vec<Row>> {
        match &self.pool {
            DbPool::Sqlite(p) => bind_all!(sqlx::query_as::<_, Row>(sql), args)
                .fetch_all(p)
                .await
                .map_err(map_db),
            DbPool::Postgres(p) => bind_all!(sqlx::query_as::<_, Row>(sql), args)
                .fetch_all(p)
                .await
                .map_err(map_db),
        }
    }

    #[cfg(test)]
    async fn get_row(&self, id: i64) -> OceResult<Option<Row>> {
        let sql = format!("SELECT * FROM model_credentials WHERE id = {}", self.ph(1));
        Ok(self
            .fetch_rows(&sql, vec![Arg::Int(Some(id))])
            .await?
            .into_iter()
            .next())
    }

    /// 事务内校验凭据归属：分组必须存在，且 kind 与凭据（更新后的）kind 一致。
    /// PG 用 `FOR SHARE` 锁住分组行，使「校验通过」到「提交」之间分组不会被并发删除；
    /// SQLite 先拿写锁，整个事务期间无其它写入者。校验与写入必须在同一事务里。
    async fn tx_check_group_for(&self, tx: &mut Tx, group_id: i64, kind: &str) -> OceResult<()> {
        self.tx_write_lock(tx, group_id).await?;
        let lock = if matches!(self.pool, DbPool::Postgres(_)) {
            " FOR SHARE"
        } else {
            ""
        };
        let sql = format!(
            "SELECT kind FROM model_groups WHERE id = {}{lock}",
            self.ph(1)
        );
        let rows = tx
            .fetch::<KindRow>(&sql, vec![Arg::Int(Some(group_id))])
            .await
            .map_err(map_db)?;
        match rows.first() {
            None => Err(group_id_invalid(format!("group {group_id} does not exist"))),
            Some(r) if r.kind != kind => Err(group_id_invalid(format!(
                "group {group_id} has kind {:?}, which does not match credential kind {kind:?}",
                r.kind
            ))),
            Some(_) => Ok(()),
        }
    }

    /// 事务内锁住凭据行并读出。统一加锁顺序「先分组、后凭据」，避免与分组写事务死锁：
    /// - PG：先无锁读出凭据当前所属分组，把它与 `new_group`（本次要归入的分组）按 id 升序 `FOR SHARE`，
    ///   再对凭据行 `FOR UPDATE` 重读；若期间归属被别人改了，按冲突返回让调用方重试。
    /// - SQLite：先做空写入拿写锁，其后整个事务独占。
    ///
    /// 读取、套用补丁、归属与预算校验、写入都在持锁期间完成，并发写入因此串行。
    async fn tx_get_row_locked(
        &self,
        tx: &mut Tx,
        id: i64,
        new_group: Option<i64>,
    ) -> OceResult<Option<Row>> {
        let select = format!("SELECT * FROM model_credentials WHERE id = {}", self.ph(1));
        if matches!(self.pool, DbPool::Sqlite(_)) {
            let sql = format!(
                "UPDATE model_credentials SET id = id WHERE id = {}",
                self.ph(1)
            );
            tx.execute(&sql, vec![Arg::Int(Some(id))])
                .await
                .map_err(map_db)?;
            return Ok(tx
                .fetch::<Row>(&select, vec![Arg::Int(Some(id))])
                .await
                .map_err(map_db)?
                .into_iter()
                .next());
        }
        let Some(pre) = tx
            .fetch::<Row>(&select, vec![Arg::Int(Some(id))])
            .await
            .map_err(map_db)?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        let mut groups: Vec<i64> = pre.group_id.into_iter().chain(new_group).collect();
        groups.sort_unstable();
        groups.dedup();
        let lock_group = format!(
            "SELECT id FROM model_groups WHERE id = {} FOR SHARE",
            self.ph(1)
        );
        for g in groups {
            tx.fetch::<IdRow>(&lock_group, vec![Arg::Int(Some(g))])
                .await
                .map_err(map_db)?;
        }
        let row = tx
            .fetch::<Row>(&format!("{select} FOR UPDATE"), vec![Arg::Int(Some(id))])
            .await
            .map_err(map_db)?
            .into_iter()
            .next();
        match row {
            Some(r) if r.group_id != pre.group_id => Err(OceError::CredentialConflict(
                "凭据归属被并发修改，请重试".into(),
            )),
            other => Ok(other),
        }
    }

    /// 嵌入预算交叉校验的纯函数：渠道有效预算（渠道 `max_batch_chars`>0，否则默认预算）
    /// 必须 ≥ 分组有效窗口（分组 `max_input_chars`>0，否则默认窗口）；任一侧取不到值则不校验。
    fn embed_budget_ok(&self, group_window: Option<i64>, channel_budget: Option<i64>) -> bool {
        let window = group_window
            .filter(|w| *w > 0)
            .or(self.embed_defaults.map(|d| d.0));
        let budget = channel_budget
            .filter(|b| *b > 0)
            .or(self.embed_defaults.map(|d| d.1));
        match (window, budget) {
            (Some(w), Some(b)) => b >= w,
            _ => true,
        }
    }

    /// 凭据写事务内（合并后的行值、提交前）校验：结果为 active 且属于嵌入分组时，
    /// 渠道有效预算 ≥ 分组有效窗口。调用方已持有该分组的 `FOR SHARE`（PG）或写锁（SQLite），
    /// 分组窗口在本事务提交前不会被并发改动。
    async fn tx_check_channel_budget(&self, tx: &mut Tx, row: &Row) -> OceResult<()> {
        let (Some(group_id), true) = (row.group_id, row.status == "active") else {
            return Ok(());
        };
        let Some(group) = self.tx_get_group(tx, group_id).await? else {
            return Ok(());
        };
        if group.kind != "embed" || self.embed_budget_ok(group.max_input_chars, row.max_batch_chars)
        {
            return Ok(());
        }
        Err(group_field_invalid(
            "max_batch_chars",
            format!(
                "channel max_batch_chars ({:?}) is smaller than the group's max_input_chars ({:?})",
                row.max_batch_chars, group.max_input_chars
            ),
        ))
    }

    /// 嵌入分组在事务结束时处于启用状态的复验（需已注入 `dense_dim`，否则跳过）：
    /// 维度必须等于向量库维度，且至少有一个可用渠道。基于事务内合并后的实际行值，
    /// 此时已持有同 kind 全部分组行锁（PG）/ 写锁（SQLite），并发的维度 PATCH 要么已提交且在本次读到，
    /// 要么被挡在后面并在它自己的复验里被拒，因此不会出现「启用 + 维度不符」。
    async fn tx_check_group_activatable(&self, tx: &mut Tx, group: &GroupRow) -> OceResult<()> {
        let Some(dense_dim) = self.dense_dim else {
            return Ok(());
        };
        if group.kind != "embed" {
            return Ok(());
        }
        if group.dimensions != Some(dense_dim) {
            return Err(group_field_invalid(
                "dimensions",
                format!(
                    "active embed group dimensions must equal the vector store dimension {dense_dim}, got {:?}",
                    group.dimensions
                ),
            ));
        }
        let sql = format!(
            "SELECT * FROM model_credentials WHERE group_id = {} AND status = 'active' \
             AND endpoint IS NOT NULL AND model IS NOT NULL",
            self.ph(1)
        );
        let channels = tx
            .fetch::<Row>(&sql, vec![Arg::Int(Some(group.id))])
            .await
            .map_err(map_db)?;
        let usable: Vec<&Row> = channels
            .iter()
            .filter(|c| self.embed_budget_ok(group.max_input_chars, c.max_batch_chars))
            .collect();
        if usable.is_empty() {
            return Err(group_field_invalid(
                "status",
                "an active embed group needs at least one usable channel (active, endpoint and model set, batch budget >= window)".into(),
            ));
        }
        // 检索与建索引各自至少要有一个可用渠道（渠道用途可以只选其一）。
        for (path, allowed) in [
            ("query", purpose_allows_query as fn(&str) -> bool),
            ("index", purpose_allows_index),
        ] {
            if !usable.iter().any(|c| allowed(&c.purpose)) {
                return Err(group_field_invalid(
                    "status",
                    format!(
                        "an active embed group needs at least one usable channel whose purpose includes {path}"
                    ),
                ));
            }
        }
        Ok(())
    }

    /// 分组写事务内（改窗口后、提交前）校验：嵌入分组内每个启用渠道的有效预算 ≥ 分组有效窗口。
    /// 凭据写事务都先持有分组 `FOR SHARE`，本事务的分组 UPDATE 持有排他锁，二者互斥，
    /// 所以这里读到的渠道值是稳定的。
    async fn tx_check_group_window(&self, tx: &mut Tx, group: &GroupRow) -> OceResult<()> {
        if group.kind != "embed" {
            return Ok(());
        }
        let sql = format!(
            "SELECT * FROM model_credentials WHERE group_id = {} AND status = 'active'",
            self.ph(1)
        );
        let channels = tx
            .fetch::<Row>(&sql, vec![Arg::Int(Some(group.id))])
            .await
            .map_err(map_db)?;
        match channels
            .iter()
            .find(|c| !self.embed_budget_ok(group.max_input_chars, c.max_batch_chars))
        {
            None => Ok(()),
            Some(c) => Err(group_field_invalid(
                "max_input_chars",
                format!(
                    "max_input_chars ({:?}) exceeds max_batch_chars ({:?}) of active channel {}",
                    group.max_input_chars, c.max_batch_chars, c.id
                ),
            )),
        }
    }

    async fn begin(&self) -> OceResult<Tx> {
        Ok(match &self.pool {
            DbPool::Sqlite(p) => Tx::Sqlite(p.begin().await.map_err(map_db)?),
            DbPool::Postgres(p) => Tx::Postgres(p.begin().await.map_err(map_db)?),
        })
    }

    async fn fetch_as<T>(&self, sql: &str, args: Vec<Arg>) -> OceResult<Vec<T>>
    where
        T: for<'r> FromRow<'r, SqliteRow> + for<'r> FromRow<'r, PgRow> + Send + Unpin,
    {
        match &self.pool {
            DbPool::Sqlite(p) => bind_all!(sqlx::query_as::<_, T>(sql), args)
                .fetch_all(p)
                .await
                .map_err(map_db),
            DbPool::Postgres(p) => bind_all!(sqlx::query_as::<_, T>(sql), args)
                .fetch_all(p)
                .await
                .map_err(map_db),
        }
    }

    /// SQLite：事务内先做一次空写入拿到写锁（等待 busy_timeout），再读后写。
    /// 否则「先读后写」的延迟事务在并发下会因快照过期直接报 SQLITE_BUSY_SNAPSHOT。PG 靠行锁，无需此步。
    async fn tx_write_lock(&self, tx: &mut Tx, group_id: i64) -> OceResult<()> {
        if matches!(self.pool, DbPool::Sqlite(_)) {
            let sql = format!("UPDATE model_groups SET id = id WHERE id = {}", self.ph(1));
            tx.execute(&sql, vec![Arg::Int(Some(group_id))])
                .await
                .map_err(map_db)?;
        }
        Ok(())
    }

    /// 事务内读取带渠道计数的分组；不存在返回 `None`。
    async fn tx_get_group(&self, tx: &mut Tx, group_id: i64) -> OceResult<Option<GroupRow>> {
        let sql = format!("{GROUP_SELECT} WHERE g.id = {}", self.ph(1));
        Ok(tx
            .fetch::<GroupRow>(&sql, vec![Arg::Int(Some(group_id))])
            .await
            .map_err(map_db)?
            .into_iter()
            .next())
    }

    /// 事务内：把同 kind 其它启用分组置为 disabled，返回目标分组 `keep_id` 是否仍存在。
    /// PG 先按 id 顺序锁住该 kind 的全部分组行（避免并发启用互相等待而死锁，锁住后串行，后到者胜出），
    /// 并在拿到锁之后重新确认目标仍在；目标已被并发删除时不做任何停用，调用方应回滚。
    /// SQLite 在事务开头已持写锁，目标存在性由此前的读取保证。
    async fn tx_disable_others(&self, tx: &mut Tx, kind: &str, keep_id: i64) -> OceResult<bool> {
        if matches!(self.pool, DbPool::Postgres(_)) {
            let sql = format!(
                "SELECT id FROM model_groups WHERE kind = {} ORDER BY id FOR UPDATE",
                self.ph(1)
            );
            let ids = tx
                .fetch::<IdRow>(&sql, vec![Arg::Text(Some(kind.to_string()))])
                .await
                .map_err(map_group_write)?;
            if !ids.iter().any(|r| r.id == keep_id) {
                return Ok(false);
            }
        }
        let sql = format!(
            "UPDATE model_groups SET status = 'disabled', updated_at = {} \
             WHERE kind = {} AND id <> {} AND status = 'active'",
            self.ph(1),
            self.ph(2),
            self.ph(3)
        );
        tx.execute(
            &sql,
            vec![
                Arg::Time(Utc::now()),
                Arg::Text(Some(kind.to_string())),
                Arg::Int(Some(keep_id)),
            ],
        )
        .await
        .map_err(map_group_write)?;
        Ok(true)
    }

    /// 事务内插入一行凭据并返回保存后的记录；唯一冲突映射为 `CredentialConflict`。
    async fn tx_insert_row(&self, tx: &mut Tx, row: &Row) -> OceResult<CredentialRecord> {
        let cols = row.columns();
        let names: Vec<&str> = cols.iter().map(|c| c.0).collect();
        let phs: Vec<String> = (1..=cols.len()).map(|i| self.ph(i)).collect();
        let sql = format!(
            "INSERT INTO model_credentials ({}) VALUES ({}) RETURNING *",
            names.join(", "),
            phs.join(", ")
        );
        let args = cols.into_iter().map(|c| c.1).collect();
        let saved = tx
            .fetch::<Row>(&sql, args)
            .await
            .map_err(map_write)?
            .into_iter()
            .next()
            .ok_or_else(|| OceError::infra("credential insert returned no row"))?;
        Ok(saved.to_record())
    }
}

#[async_trait]
impl CredentialAdminStore for SqlCredentialStore {
    async fn list(&self) -> OceResult<Vec<CredentialRecord>> {
        let rows = self
            .fetch_rows(
                "SELECT * FROM model_credentials ORDER BY kind, priority, id",
                vec![],
            )
            .await?;
        Ok(rows.iter().map(Row::to_record).collect())
    }

    async fn create(&self, data: CredentialCreate) -> OceResult<CredentialRecord> {
        validate_kind(&data.kind)?;
        validate_purpose(data.purpose.as_deref())?;
        let row = Row::from_create(data, Utc::now());
        let mut tx = self.begin().await?;
        if let Some(group_id) = row.group_id {
            self.tx_check_group_for(&mut tx, group_id, &row.kind)
                .await?;
        }
        self.tx_check_channel_budget(&mut tx, &row).await?;
        let record = self.tx_insert_row(&mut tx, &row).await?;
        tx.commit().await.map_err(map_write)?;
        Ok(record)
    }

    async fn update(
        &self,
        credential_id: i64,
        changes: CredentialPatch,
    ) -> OceResult<Option<CredentialRecord>> {
        if let Some(kind) = &changes.kind {
            validate_kind(kind)?;
        }
        validate_purpose(changes.purpose.as_deref())?;
        let mut tx = self.begin().await?;
        let new_group = changes.group_id.filter(|g| *g != 0);
        let Some(mut row) = self
            .tx_get_row_locked(&mut tx, credential_id, new_group)
            .await?
        else {
            return Ok(None);
        };
        let mut touched = Row::patched_columns(&changes);
        touched.push("updated_at");
        // 改 kind 或改归属时，用更新后的 kind 重新校验；其它补丁不碰历史数据。
        let regroup = changes.kind.is_some() || changes.group_id.is_some_and(|g| g != 0);
        // 只在补丁碰到预算相关字段时复验，避免历史上已不合规的渠道被无关修改卡住。
        let budget_touched = changes.max_batch_chars.is_some()
            || changes.status.is_some()
            || changes.group_id.is_some()
            || changes.kind.is_some();
        row.apply_patch(changes);
        if let (true, Some(group_id)) = (regroup, row.group_id) {
            self.tx_check_group_for(&mut tx, group_id, &row.kind)
                .await?;
        }
        if budget_touched {
            self.tx_check_channel_budget(&mut tx, &row).await?;
        }
        row.updated_at = Utc::now();

        // 只写补丁实际提供的列（外加 updated_at）；占位符序号按过滤后的列顺序编排。
        let cols: Vec<(&'static str, Arg)> = row
            .columns()
            .into_iter()
            .filter(|c| touched.contains(&c.0))
            .collect();
        let sets: Vec<String> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{} = {}", c.0, self.ph(i + 1)))
            .collect();
        let sql = format!(
            "UPDATE model_credentials SET {} WHERE id = {} RETURNING *",
            sets.join(", "),
            self.ph(cols.len() + 1)
        );
        let mut args: Vec<Arg> = cols.into_iter().map(|c| c.1).collect();
        args.push(Arg::Int(Some(credential_id)));
        let saved = tx
            .fetch::<Row>(&sql, args)
            .await
            .map_err(map_write)?
            .into_iter()
            .next();
        tx.commit().await.map_err(map_write)?;
        Ok(saved.map(|r| r.to_record()))
    }

    async fn delete(&self, credential_id: i64) -> OceResult<bool> {
        let sql = format!("DELETE FROM model_credentials WHERE id = {}", self.ph(1));
        let affected = match &self.pool {
            DbPool::Sqlite(p) => sqlx::query(&sql)
                .bind(credential_id)
                .execute(p)
                .await
                .map(|r| r.rows_affected()),
            DbPool::Postgres(p) => sqlx::query(&sql)
                .bind(credential_id)
                .execute(p)
                .await
                .map(|r| r.rows_affected()),
        }
        .map_err(map_db)?;
        Ok(affected > 0)
    }

    async fn duplicate(
        &self,
        credential_id: i64,
        changes: CredentialPatch,
    ) -> OceResult<Option<CredentialRecord>> {
        if let Some(kind) = &changes.kind {
            validate_kind(kind)?;
        }
        validate_purpose(changes.purpose.as_deref())?;
        let mut tx = self.begin().await?;
        let new_group = changes.group_id.filter(|g| *g != 0);
        let Some(mut row) = self
            .tx_get_row_locked(&mut tx, credential_id, new_group)
            .await?
        else {
            return Ok(None);
        };
        // 省略 api_key 即复用源 key：这正是「同一把 key 换用途」复制的关键。
        row.apply_patch(changes);
        if let Some(group_id) = row.group_id {
            self.tx_check_group_for(&mut tx, group_id, &row.kind)
                .await?;
        }
        self.tx_check_channel_budget(&mut tx, &row).await?;
        let now = Utc::now();
        row.created_at = now;
        row.updated_at = now;
        row.last_used_at = None;
        let record = self.tx_insert_row(&mut tx, &row).await?;
        tx.commit().await.map_err(map_write)?;
        Ok(Some(record))
    }
}

#[async_trait]
impl CredentialResolver for SqlCredentialStore {
    async fn resolve_active(
        &self,
        kind: &str,
        require_endpoint_and_model: bool,
    ) -> OceResult<Option<ActiveCredential>> {
        let extra = if require_endpoint_and_model {
            " AND endpoint IS NOT NULL AND model IS NOT NULL"
        } else {
            ""
        };
        let sql = format!(
            "SELECT * FROM model_credentials WHERE kind = {} AND status = 'active' AND group_id IS NULL{extra} \
             ORDER BY priority, id LIMIT 1",
            self.ph(1)
        );
        let rows = self
            .fetch_rows(&sql, vec![Arg::Text(Some(kind.to_string()))])
            .await?;
        Ok(rows.first().map(Row::to_active))
    }

    async fn resolve_active_group(&self, kind: &str) -> OceResult<Option<ActiveGroup>> {
        let sql = format!(
            "{GROUP_SELECT} WHERE g.kind = {} AND g.status = 'active' ORDER BY g.id LIMIT 1",
            self.ph(1)
        );
        let groups: Vec<GroupRow> = self
            .fetch_as(&sql, vec![Arg::Text(Some(kind.to_string()))])
            .await?;
        let Some(group) = groups.first() else {
            return Ok(None);
        };
        let sql = format!(
            "SELECT * FROM model_credentials WHERE group_id = {} AND kind = {} AND status = 'active' \
             AND endpoint IS NOT NULL AND model IS NOT NULL ORDER BY priority, id",
            self.ph(1),
            self.ph(2)
        );
        // 再按 kind 过滤作为纵深防御：即使有历史脏数据（凭据 kind 与分组不一致）也不会混进池里。
        let rows = self
            .fetch_rows(
                &sql,
                vec![
                    Arg::Int(Some(group.id)),
                    Arg::Text(Some(group.kind.clone())),
                ],
            )
            .await?;
        Ok(Some(
            group.to_active(rows.iter().map(Row::to_active).collect()),
        ))
    }
}

#[async_trait]
impl ModelGroupAdminStore for SqlCredentialStore {
    async fn list_groups(&self) -> OceResult<Vec<ModelGroupRecord>> {
        let sql = format!("{GROUP_SELECT} ORDER BY g.kind, g.id");
        let rows: Vec<GroupRow> = self.fetch_as(&sql, vec![]).await?;
        Ok(rows.iter().map(GroupRow::to_record).collect())
    }

    async fn create_group(&self, data: ModelGroupCreate) -> OceResult<ModelGroupRecord> {
        if !GROUP_KINDS.contains(&data.kind.as_str()) {
            return Err(group_field_invalid(
                "kind",
                format!("kind must be one of {GROUP_KINDS:?}, got {:?}", data.kind),
            ));
        }
        let want_active = match data.status.as_deref() {
            None => false,
            Some(s) => {
                validate_group_status(s)?;
                s == GROUP_STATUS_ACTIVE
            }
        };
        let now = Utc::now();
        let mut tx = self.begin().await?;
        // 一律先以 disabled 插入；要求 active 时在同一事务里走启用流程。
        let cols: Vec<(&str, Arg)> = vec![
            ("kind", Arg::Text(Some(data.kind.clone()))),
            ("name", Arg::Text(Some(data.name))),
            ("model", Arg::Text(Some(data.model))),
            ("status", Arg::Text(Some(GROUP_STATUS_DISABLED.into()))),
            ("dimensions", Arg::Int(data.dimensions)),
            ("max_input_chars", Arg::Int(data.max_input_chars)),
            ("input_overlap_chars", Arg::Int(data.input_overlap_chars)),
            ("query_instruction", Arg::Text(data.query_instruction)),
            ("top_n", Arg::Int(data.top_n)),
            ("min_score", Arg::Float(data.min_score)),
            ("note", Arg::Text(data.note)),
            ("created_at", Arg::Time(now)),
            ("updated_at", Arg::Time(now)),
        ];
        let names: Vec<&str> = cols.iter().map(|c| c.0).collect();
        let phs: Vec<String> = (1..=cols.len()).map(|i| self.ph(i)).collect();
        let sql = format!(
            "INSERT INTO model_groups ({}) VALUES ({}) RETURNING id",
            names.join(", "),
            phs.join(", ")
        );
        let id = tx
            .fetch::<IdRow>(&sql, cols.into_iter().map(|c| c.1).collect())
            .await
            .map_err(map_group_write)?
            .first()
            .map(|r| r.id)
            .ok_or_else(|| OceError::infra("model group insert returned no row"))?;
        if want_active {
            if !self.tx_disable_others(&mut tx, &data.kind, id).await? {
                return Err(OceError::infra("model group vanished during activation"));
            }
            let sql = format!(
                "UPDATE model_groups SET status = 'active', updated_at = {} WHERE id = {}",
                self.ph(1),
                self.ph(2)
            );
            tx.execute(&sql, vec![Arg::Time(Utc::now()), Arg::Int(Some(id))])
                .await
                .map_err(map_group_write)?;
        }
        let row = self
            .tx_get_group(&mut tx, id)
            .await?
            .ok_or_else(|| OceError::infra("model group vanished after insert"))?;
        // 校验失败直接返回，事务随 drop 回滚（含已做的启用）。
        validate_group_invariants(&row)?;
        if want_active {
            self.tx_check_group_activatable(&mut tx, &row).await?;
        }
        tx.commit().await.map_err(map_group_write)?;
        Ok(row.to_record())
    }

    async fn update_group(
        &self,
        group_id: i64,
        changes: ModelGroupPatch,
    ) -> OceResult<Option<ModelGroupRecord>> {
        if let Some(status) = changes.status.as_deref() {
            validate_group_status(status)?;
        }
        let mut tx = self.begin().await?;
        self.tx_write_lock(&mut tx, group_id).await?;
        let Some(current) = self.tx_get_group(&mut tx, group_id).await? else {
            return Ok(None);
        };
        // 只写补丁给出的列（外加 updated_at），避免并发修改不同字段时互相覆盖。
        let mut cols: Vec<(&str, Arg)> = Vec::new();
        macro_rules! text {
            ($($f:ident),*) => {
                $( if let Some(v) = changes.$f.clone() { cols.push((stringify!($f), Arg::Text(Some(v)))); } )*
            };
        }
        macro_rules! int {
            ($($f:ident),*) => {
                $( if changes.$f.is_some() { cols.push((stringify!($f), Arg::Int(changes.$f))); } )*
            };
        }
        text!(name, model, status, query_instruction, note);
        int!(dimensions, max_input_chars, input_overlap_chars, top_n);
        if changes.min_score.is_some() {
            cols.push(("min_score", Arg::Float(changes.min_score)));
        }
        cols.push(("updated_at", Arg::Time(Utc::now())));
        if changes.status.as_deref() == Some(GROUP_STATUS_ACTIVE)
            && !self
                .tx_disable_others(&mut tx, &current.kind, group_id)
                .await?
        {
            // 目标在拿到分组锁前已被并发删除：回滚（drop），不能留下「其它分组已停用」的副作用。
            return Ok(None);
        }
        let sets: Vec<String> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{} = {}", c.0, self.ph(i + 1)))
            .collect();
        let sql = format!(
            "UPDATE model_groups SET {} WHERE id = {}",
            sets.join(", "),
            self.ph(cols.len() + 1)
        );
        let mut args: Vec<Arg> = cols.into_iter().map(|c| c.1).collect();
        args.push(Arg::Int(Some(group_id)));
        let affected = tx.execute(&sql, args).await.map_err(map_group_write)?;
        let row = if affected == 0 {
            None
        } else {
            self.tx_get_group(&mut tx, group_id).await?
        };
        let Some(row) = row else {
            // 目标不存在：不提交（连同可能已做的停用一并回滚）。
            return Ok(None);
        };
        // 对事务内合并后的实际行值校验；失败则不提交（回滚含启用在内的全部改动）。
        validate_group_invariants(&row)?;
        if changes.max_input_chars.is_some() {
            self.tx_check_group_window(&mut tx, &row).await?;
        }
        // 事务结束时该分组为启用：启用本身或改维度都要复验（只改备注等不碰历史数据）。
        if row.status == GROUP_STATUS_ACTIVE
            && (changes.status.is_some() || changes.dimensions.is_some())
        {
            self.tx_check_group_activatable(&mut tx, &row).await?;
        }
        tx.commit().await.map_err(map_group_write)?;
        Ok(Some(row.to_record()))
    }

    async fn delete_group(&self, group_id: i64) -> OceResult<bool> {
        let mut tx = self.begin().await?;
        self.tx_write_lock(&mut tx, group_id).await?;
        let sql = format!(
            "SELECT COUNT(*) AS n FROM model_credentials WHERE group_id = {}",
            self.ph(1)
        );
        let n = tx
            .fetch::<CountRow>(&sql, vec![Arg::Int(Some(group_id))])
            .await
            .map_err(map_db)?
            .first()
            .map_or(0, |r| r.n);
        if n > 0 {
            return Err(OceError::CredentialConflict(format!(
                "分组 {group_id} 下还有 {n} 个渠道，请先移出或删除这些凭据"
            )));
        }
        let sql = format!("DELETE FROM model_groups WHERE id = {}", self.ph(1));
        let affected = tx
            .execute(&sql, vec![Arg::Int(Some(group_id))])
            .await
            // 并发地有凭据刚被归入本组时，外键会拒绝删除，同样按冲突处理。
            .map_err(|e| {
                if e.as_database_error()
                    .is_some_and(|d| d.is_foreign_key_violation())
                {
                    OceError::CredentialConflict(format!("分组 {group_id} 下还有渠道"))
                } else {
                    map_db(e)
                }
            })?;
        tx.commit().await.map_err(map_db)?;
        Ok(affected > 0)
    }

    async fn activate_group(&self, group_id: i64) -> OceResult<Option<ModelGroupRecord>> {
        self.update_group(
            group_id,
            ModelGroupPatch {
                status: Some(GROUP_STATUS_ACTIVE.into()),
                ..Default::default()
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn store() -> SqlCredentialStore {
        let pool = oce_db::connect_and_migrate("sqlite+aiosqlite:///:memory:", 1, 0)
            .await
            .expect("sqlite memory db");
        SqlCredentialStore::new(pool)
    }

    fn create(kind: &str, name: &str, key: &str, model: Option<&str>) -> CredentialCreate {
        CredentialCreate {
            kind: kind.into(),
            name: name.into(),
            api_key: key.into(),
            model: model.map(String::from),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn create_defaults_and_hash() {
        let s = store().await;
        let rec = s
            .create(create("embed", "e1", "sk-abcdef1234", Some("m")))
            .await
            .unwrap();
        assert_eq!(rec.status, "active");
        assert_eq!(rec.priority, 100);
        assert_eq!(rec.timeout_seconds, 30);
        assert_eq!(rec.api_key_last4, "1234");
        assert!(rec.created_at.is_some() && rec.created_at == rec.updated_at);
        let row = s.get_row(rec.id).await.unwrap().unwrap();
        assert_eq!(row.api_key_hash, hash_key("sk-abcdef1234"));
        assert_eq!(row.api_key_hash.len(), 64);
    }

    #[tokio::test]
    async fn invalid_kind_rejected() {
        let s = store().await;
        let err = s.create(create("bogus", "x", "k", None)).await.unwrap_err();
        assert!(matches!(err, OceError::Validation { .. }));
    }

    #[tokio::test]
    async fn unique_conflict() {
        let s = store().await;
        s.create(create("embed", "a", "key1", Some("m")))
            .await
            .unwrap();
        let err = s
            .create(create("embed", "b", "key1", Some("m")))
            .await
            .unwrap_err();
        assert!(matches!(err, OceError::CredentialConflict(_)));
        // 不同 model 或不同 key 都不冲突
        s.create(create("embed", "c", "key1", Some("m2")))
            .await
            .unwrap();
        s.create(create("embed", "d", "key2", Some("m")))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn update_partial_and_rehash() {
        let s = store().await;
        let rec = s
            .create(create("rerank", "r", "oldkey0001", Some("m")))
            .await
            .unwrap();
        let upd = s
            .update(
                rec.id,
                CredentialPatch {
                    name: Some("renamed".into()),
                    api_key: Some("newkey9999".into()),
                    top_n: Some(5),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upd.name, "renamed");
        assert_eq!(upd.top_n, Some(5));
        assert_eq!(upd.api_key_last4, "9999");
        assert_eq!(upd.model.as_deref(), Some("m")); // 未提供的字段不变
        assert_eq!(upd.created_at, rec.created_at);
        assert!(upd.updated_at >= rec.updated_at);
        let row = s.get_row(rec.id).await.unwrap().unwrap();
        assert_eq!(row.api_key_hash, hash_key("newkey9999"));

        // 空 api_key 不改 key
        let upd = s
            .update(
                rec.id,
                CredentialPatch {
                    api_key: Some(String::new()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upd.api_key_last4, "9999");
        assert!(
            s.update(9999, CredentialPatch::default())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn update_conflict() {
        let s = store().await;
        s.create(create("llm_rerank", "a", "k1", Some("m")))
            .await
            .unwrap();
        let b = s
            .create(create("llm_rerank", "b", "k2", Some("m")))
            .await
            .unwrap();
        let err = s
            .update(
                b.id,
                CredentialPatch {
                    api_key: Some("k1".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, OceError::CredentialConflict(_)));
    }

    #[tokio::test]
    async fn duplicate_reuses_key_and_overrides() {
        let s = store().await;
        let src = s
            .create(CredentialCreate {
                endpoint: Some("http://x/v1/embeddings".into()),
                dimensions: Some(1024),
                ..create("embed", "src", "samekey0000", Some("m1"))
            })
            .await
            .unwrap();
        // 同 kind、同 key 但换 model：不冲突
        let dup = s
            .duplicate(
                src.id,
                CredentialPatch {
                    name: Some("copy".into()),
                    model: Some("m2".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_ne!(dup.id, src.id);
        assert_eq!(dup.name, "copy");
        assert_eq!(dup.model.as_deref(), Some("m2"));
        assert_eq!(dup.dimensions, Some(1024));
        assert_eq!(dup.api_key_last4, "0000");
        // 什么都不改就复制 = 与源同 (kind, model, key) → 冲突
        let err = s
            .duplicate(src.id, CredentialPatch::default())
            .await
            .unwrap_err();
        assert!(matches!(err, OceError::CredentialConflict(_)));
        assert!(
            s.duplicate(9999, CredentialPatch::default())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn list_ordering_and_delete() {
        let s = store().await;
        let mk = |kind: &str, name: &str, prio: i64| CredentialCreate {
            priority: Some(prio),
            ..create(kind, name, name, Some(name))
        };
        let c = s.create(mk("rerank", "c", 1)).await.unwrap();
        s.create(mk("embed", "b", 50)).await.unwrap();
        s.create(mk("embed", "a", 10)).await.unwrap();
        s.create(mk("embed", "d", 10)).await.unwrap();
        let names: Vec<String> = s
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.name)
            .collect();
        assert_eq!(names, ["a", "d", "b", "c"]);
        assert!(s.delete(c.id).await.unwrap());
        assert!(!s.delete(c.id).await.unwrap());
        assert_eq!(s.list().await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn resolve_active_picks_lowest_priority() {
        let s = store().await;
        assert!(s.resolve_active("embed", true).await.unwrap().is_none());
        let mk = |name: &str, prio: i64, status: &str, endpoint: Option<&str>| CredentialCreate {
            priority: Some(prio),
            status: Some(status.into()),
            endpoint: endpoint.map(String::from),
            ..create("embed", name, name, Some(name))
        };
        s.create(mk("disabled", 1, "disabled", Some("http://a")))
            .await
            .unwrap();
        s.create(mk("no-endpoint", 2, "active", None))
            .await
            .unwrap();
        let low = s
            .create(mk("low", 20, "active", Some("http://b")))
            .await
            .unwrap();
        s.create(mk("high-same", 20, "active", Some("http://c")))
            .await
            .unwrap();

        let got = s.resolve_active("embed", true).await.unwrap().unwrap();
        assert_eq!(got.id, low.id); // priority 相同取 id 最小
        assert_eq!(got.api_key, "low");
        assert_eq!(got.endpoint.as_deref(), Some("http://b"));
        // 不要求 endpoint：no-endpoint 行（priority 2）胜出
        let got = s.resolve_active("embed", false).await.unwrap().unwrap();
        assert_eq!(got.model.as_deref(), Some("no-endpoint"));
        assert!(s.resolve_active("intent", false).await.unwrap().is_none());
    }

    /// 仅设置 `OCE_TEST_PG_URL` 时运行：验证 `$n` 占位符与 BIGINT/TIMESTAMPTZ 往返。
    #[tokio::test]
    async fn postgres_roundtrip() {
        let Ok(url) = std::env::var("OCE_TEST_PG_URL") else {
            return;
        };
        let pool = oce_db::connect_and_migrate(&url, 2, 0).await.expect("pg");
        let s = SqlCredentialStore::new(pool);
        let key = format!("pg-key-{}", Utc::now().timestamp_nanos_opt().unwrap_or(0));
        let rec = s
            .create(CredentialCreate {
                min_score: Some(0.25),
                priority: Some(7),
                ..create("rerank", "pg", &key, Some("pg-model"))
            })
            .await
            .unwrap();
        assert_eq!(rec.min_score, Some(0.25));
        let upd = s
            .update(
                rec.id,
                CredentialPatch {
                    top_n: Some(3),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upd.top_n, Some(3));
        let dup = s
            .duplicate(
                rec.id,
                CredentialPatch {
                    model: Some("pg-model-2".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert!(s.resolve_active("rerank", true).await.is_ok());
        assert!(s.delete(dup.id).await.unwrap());
        assert!(s.delete(rec.id).await.unwrap());
    }
    /// 并发 PATCH 不同字段：各自只写自己提供的列，互不覆盖。
    #[tokio::test]
    async fn concurrent_patches_of_different_fields_do_not_overwrite() {
        let path = std::env::temp_dir().join(format!("oce-cred-patch-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let pool =
            oce_db::connect_and_migrate(&format!("sqlite+aiosqlite:///{}", path.display()), 4, 0)
                .await
                .unwrap();
        let s = std::sync::Arc::new(SqlCredentialStore::new(pool));
        for round in 0..10 {
            let rec = s
                .create(create("rerank", "r", &format!("key-{round:04}"), Some("m")))
                .await
                .unwrap();
            let patches = vec![
                CredentialPatch {
                    name: Some("n2".into()),
                    ..Default::default()
                },
                CredentialPatch {
                    note: Some("hello".into()),
                    ..Default::default()
                },
                CredentialPatch {
                    priority: Some(7),
                    ..Default::default()
                },
                CredentialPatch {
                    top_n: Some(9),
                    ..Default::default()
                },
                CredentialPatch {
                    endpoint: Some("http://e".into()),
                    ..Default::default()
                },
                CredentialPatch {
                    api_key: Some(format!("newkey-{round:04}")),
                    ..Default::default()
                },
            ];
            let mut tasks = Vec::new();
            for patch in patches {
                let s = s.clone();
                tasks.push(tokio::spawn(async move { s.update(rec.id, patch).await }));
            }
            for t in tasks {
                t.await.unwrap().unwrap().unwrap();
            }
            let row = s.get_row(rec.id).await.unwrap().unwrap();
            assert_eq!(row.name, "n2");
            assert_eq!(row.note.as_deref(), Some("hello"));
            assert_eq!(row.priority, 7);
            assert_eq!(row.top_n, Some(9));
            assert_eq!(row.endpoint.as_deref(), Some("http://e"));
            assert_eq!(row.api_key, format!("newkey-{round:04}"));
            assert_eq!(row.api_key_hash, hash_key(&row.api_key));
            assert_eq!(row.model.as_deref(), Some("m"));
        }
        let _ = std::fs::remove_file(path);
    }

    // ---------------------------------------------------------------- 模型分组

    fn group(kind: &str, name: &str) -> ModelGroupCreate {
        ModelGroupCreate {
            kind: kind.into(),
            name: name.into(),
            model: format!("{name}-model"),
            ..Default::default()
        }
    }

    /// 创建一个带 endpoint 的渠道凭据；`group_id` 为 0 / None 表示未归组。
    fn channel(kind: &str, name: &str, group_id: Option<i64>, prio: i64) -> CredentialCreate {
        CredentialCreate {
            endpoint: Some(format!("http://{name}/v1")),
            priority: Some(prio),
            group_id,
            ..create(kind, name, name, Some(&format!("m-{name}")))
        }
    }

    fn is_group_id_validation(err: &OceError) -> bool {
        matches!(err, OceError::Validation { details, .. }
            if details.get("loc") == Some(&serde_json::json!(["body", "group_id"])))
    }

    #[tokio::test]
    async fn create_group_defaults_and_validation() {
        let s = store().await;
        let g = s
            .create_group(ModelGroupCreate {
                dimensions: Some(1024),
                query_instruction: Some("inst".into()),
                min_score: Some(0.5),
                ..group("embed", "g1")
            })
            .await
            .unwrap();
        assert_eq!(g.status, "disabled");
        assert_eq!(g.dimensions, Some(1024));
        assert_eq!(g.query_instruction.as_deref(), Some("inst"));
        assert_eq!(g.min_score, Some(0.5));
        assert_eq!((g.channel_count, g.active_channel_count), (0, 0));
        assert!(g.created_at.is_some() && g.created_at == g.updated_at);

        for bad in [group("llm_rerank", "x"), group("bogus", "x")] {
            let err = s.create_group(bad).await.unwrap_err();
            assert!(matches!(err, OceError::Validation { .. }), "{err:?}");
        }
        let err = s
            .create_group(ModelGroupCreate {
                status: Some("paused".into()),
                ..group("embed", "x")
            })
            .await
            .unwrap_err();
        assert!(matches!(err, OceError::Validation { .. }));
        // 同 (kind, name) 冲突；不同 kind 同名不冲突
        let err = s.create_group(group("embed", "g1")).await.unwrap_err();
        assert!(matches!(err, OceError::CredentialConflict(_)));
        s.create_group(group("rerank", "g1")).await.unwrap();
        assert_eq!(s.list_groups().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn create_group_active_switches_in_one_transaction() {
        let s = store().await;
        let a = s
            .create_group(ModelGroupCreate {
                status: Some("active".into()),
                ..group("embed", "a")
            })
            .await
            .unwrap();
        assert_eq!(a.status, "active");
        let b = s
            .create_group(ModelGroupCreate {
                status: Some("active".into()),
                ..group("embed", "b")
            })
            .await
            .unwrap();
        assert_eq!(b.status, "active");
        // 另一个 kind 的启用分组不受影响
        let r = s
            .create_group(ModelGroupCreate {
                status: Some("active".into()),
                ..group("rerank", "r")
            })
            .await
            .unwrap();
        let by_name: std::collections::HashMap<String, String> = s
            .list_groups()
            .await
            .unwrap()
            .into_iter()
            .map(|g| (g.name, g.status))
            .collect();
        assert_eq!(by_name["a"], "disabled");
        assert_eq!(by_name["b"], "active");
        assert_eq!(by_name["r"], r.status);
    }

    #[tokio::test]
    async fn activate_and_update_group_semantics() {
        let s = store().await;
        let a = s.create_group(group("embed", "a")).await.unwrap();
        let b = s.create_group(group("embed", "b")).await.unwrap();
        let act = s.activate_group(a.id).await.unwrap().unwrap();
        assert_eq!(act.status, "active");
        // update_group 改 status=active 与 activate_group 等价
        let upd = s
            .update_group(
                b.id,
                ModelGroupPatch {
                    status: Some("active".into()),
                    note: Some("n".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (upd.status.as_str(), upd.note.as_deref()),
            ("active", Some("n"))
        );
        let groups = s.list_groups().await.unwrap();
        assert_eq!(groups[0].status, "disabled");
        assert_eq!(groups[1].status, "active");

        // 只更新给出的列；kind 不在补丁里无法修改
        let upd = s
            .update_group(
                b.id,
                ModelGroupPatch {
                    dimensions: Some(768),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upd.dimensions, Some(768));
        assert_eq!(upd.note.as_deref(), Some("n"));
        assert_eq!(upd.name, "b");
        assert_eq!(upd.kind, "embed");
        assert!(upd.updated_at >= b.updated_at);

        // 非法 status、不存在的分组、改名撞名
        let err = s
            .update_group(
                b.id,
                ModelGroupPatch {
                    status: Some("x".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, OceError::Validation { .. }));
        assert!(s.activate_group(999).await.unwrap().is_none());
        assert!(
            s.update_group(999, ModelGroupPatch::default())
                .await
                .unwrap()
                .is_none()
        );
        let err = s
            .update_group(
                b.id,
                ModelGroupPatch {
                    name: Some("a".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, OceError::CredentialConflict(_)));
        // 手动停用
        let off = s
            .update_group(
                b.id,
                ModelGroupPatch {
                    status: Some("disabled".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(off.status, "disabled");
        assert!(s.resolve_active_group("embed").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn concurrent_activation_keeps_single_active() {
        let path = std::env::temp_dir().join(format!("oce-cred-act-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let pool =
            oce_db::connect_and_migrate(&format!("sqlite+aiosqlite:///{}", path.display()), 4, 0)
                .await
                .unwrap();
        let s = std::sync::Arc::new(SqlCredentialStore::new(pool));
        let mut ids = Vec::new();
        for i in 0..4 {
            ids.push(
                s.create_group(group("embed", &format!("g{i}")))
                    .await
                    .unwrap()
                    .id,
            );
        }
        for _ in 0..5 {
            let tasks: Vec<_> = ids
                .iter()
                .map(|id| {
                    let (s, id) = (s.clone(), *id);
                    tokio::spawn(async move { s.activate_group(id).await })
                })
                .collect();
            for t in tasks {
                // 成功或冲突都可以；不允许出现其它错误
                match t.await.unwrap() {
                    Ok(_) | Err(OceError::CredentialConflict(_)) => {}
                    Err(e) => panic!("unexpected: {e:?}"),
                }
            }
            let active = s
                .list_groups()
                .await
                .unwrap()
                .into_iter()
                .filter(|g| g.status == "active")
                .count();
            assert_eq!(active, 1);
        }
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn partial_unique_index_backstops_double_active() {
        // 绕过应用层事务直接写，验证 map_group_write 把索引冲突映射成 CredentialConflict
        let s = store().await;
        let a = s.create_group(group("rerank", "a")).await.unwrap();
        let b = s.create_group(group("rerank", "b")).await.unwrap();
        s.activate_group(a.id).await.unwrap();
        let DbPool::Sqlite(p) = &s.pool else {
            unreachable!()
        };
        let err = sqlx::query("UPDATE model_groups SET status = 'active' WHERE id = ?")
            .bind(b.id)
            .execute(p)
            .await
            .unwrap_err();
        assert!(matches!(
            map_group_write(err),
            OceError::CredentialConflict(_)
        ));
    }

    #[tokio::test]
    async fn delete_group_rejected_while_channels_exist() {
        let s = store().await;
        let g = s.create_group(group("embed", "g")).await.unwrap();
        let c = s
            .create(channel("embed", "c1", Some(g.id), 1))
            .await
            .unwrap();
        let err = s.delete_group(g.id).await.unwrap_err();
        assert!(matches!(err, OceError::CredentialConflict(_)));
        // 不级联、不解绑
        assert_eq!(s.list().await.unwrap()[0].group_id, Some(g.id));
        assert!(s.delete(c.id).await.unwrap());
        assert!(s.delete_group(g.id).await.unwrap());
        assert!(!s.delete_group(g.id).await.unwrap());
    }

    #[tokio::test]
    async fn channel_counts_in_list_groups() {
        let s = store().await;
        let g1 = s.create_group(group("embed", "g1")).await.unwrap();
        let g2 = s.create_group(group("rerank", "g2")).await.unwrap();
        s.create(channel("embed", "a", Some(g1.id), 1))
            .await
            .unwrap();
        s.create(CredentialCreate {
            status: Some("disabled".into()),
            ..channel("embed", "b", Some(g1.id), 2)
        })
        .await
        .unwrap();
        s.create(channel("embed", "loose", None, 3)).await.unwrap();
        let groups = s.list_groups().await.unwrap();
        assert_eq!(groups[0].id, g1.id); // kind、id 排序：embed 在 rerank 前
        assert_eq!(groups[1].id, g2.id);
        assert_eq!(
            (groups[0].channel_count, groups[0].active_channel_count),
            (2, 1)
        );
        assert_eq!(
            (groups[1].channel_count, groups[1].active_channel_count),
            (0, 0)
        );
    }

    #[tokio::test]
    async fn query_priority_write_clear_duplicate_and_resolve() {
        let s = store().await;
        let eg = s.create_group(group("embed", "eg")).await.unwrap();
        // 创建：0 视为不设置
        let zero = s
            .create(CredentialCreate {
                query_priority: Some(0),
                ..channel("embed", "zero", Some(eg.id), 1)
            })
            .await
            .unwrap();
        assert_eq!(zero.query_priority, None);
        let c = s
            .create(CredentialCreate {
                query_priority: Some(5),
                ..channel("embed", "c", Some(eg.id), 200)
            })
            .await
            .unwrap();
        assert_eq!((c.priority, c.query_priority), (200, Some(5)));
        // PATCH 不带 query_priority 不改
        let upd = s
            .update(
                c.id,
                CredentialPatch {
                    note: Some("n".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upd.query_priority, Some(5));
        // 解析生效分组时带出检索优先级（渠道仍按 priority、id 排序）
        let got = s.resolve_active_group("embed").await.unwrap();
        assert!(got.is_none(), "分组未启用");
        s.activate_group(eg.id).await.unwrap();
        let got = s.resolve_active_group("embed").await.unwrap().unwrap();
        let pairs: Vec<(i64, Option<i64>)> = got
            .channels
            .iter()
            .map(|ch| (ch.id, ch.query_priority))
            .collect();
        assert_eq!(pairs, [(zero.id, None), (c.id, Some(5))]);
        // 复制继承源行的检索优先级
        let dup = s
            .duplicate(
                c.id,
                CredentialPatch {
                    name: Some("c-copy".into()),
                    api_key: Some("other-key".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dup.query_priority, Some(5));
        // PATCH 0 = 清空
        let upd = s
            .update(
                c.id,
                CredentialPatch {
                    query_priority: Some(0),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upd.query_priority, None);
        let listed = s.list().await.unwrap();
        assert_eq!(
            listed.iter().find(|r| r.id == c.id).unwrap().query_priority,
            None
        );
    }

    #[tokio::test]
    async fn credential_group_id_write_clear_and_kind_validation() {
        let s = store().await;
        let eg = s.create_group(group("embed", "eg")).await.unwrap();
        let rg = s.create_group(group("rerank", "rg")).await.unwrap();

        // 创建：归入同 kind 分组并写 max_concurrency
        let c = s
            .create(CredentialCreate {
                max_concurrency: Some(4),
                ..channel("embed", "c", Some(eg.id), 1)
            })
            .await
            .unwrap();
        assert_eq!((c.group_id, c.max_concurrency), (Some(eg.id), Some(4)));
        // 创建：分组不存在 / kind 不符 → 422（路径 body.group_id）
        let err = s
            .create(channel("embed", "x", Some(999), 1))
            .await
            .unwrap_err();
        assert!(is_group_id_validation(&err), "{err:?}");
        let err = s
            .create(channel("embed", "y", Some(rg.id), 1))
            .await
            .unwrap_err();
        assert!(is_group_id_validation(&err), "{err:?}");

        // PATCH：不带 group_id 不动归属；改 max_concurrency
        let upd = s
            .update(
                c.id,
                CredentialPatch {
                    max_concurrency: Some(8),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!((upd.group_id, upd.max_concurrency), (Some(eg.id), Some(8)));
        // 改 kind 而仍留在分组里 → 校验失败，且不落库
        let err = s
            .update(
                c.id,
                CredentialPatch {
                    kind: Some("rerank".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(is_group_id_validation(&err), "{err:?}");
        assert_eq!(s.list().await.unwrap()[0].kind, "embed");
        // 改 kind 同时移出分组 / 换到新 kind 的分组都可以
        let upd = s
            .update(
                c.id,
                CredentialPatch {
                    kind: Some("rerank".into()),
                    group_id: Some(rg.id),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!((upd.kind.as_str(), upd.group_id), ("rerank", Some(rg.id)));
        // 归入 kind 不符的分组被拒
        let err = s
            .update(
                c.id,
                CredentialPatch {
                    group_id: Some(eg.id),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(is_group_id_validation(&err), "{err:?}");
        // Some(0) 置空
        let upd = s
            .update(
                c.id,
                CredentialPatch {
                    group_id: Some(0),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upd.group_id, None);
        // 复制：继承源分组，换 kind 但仍在旧组 → 拒绝；覆盖 group_id=0 → 未归组
        let src = s
            .create(channel("embed", "src", Some(eg.id), 1))
            .await
            .unwrap();
        let dup = s
            .duplicate(
                src.id,
                CredentialPatch {
                    name: Some("dup".into()),
                    model: Some("other".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dup.group_id, Some(eg.id));
        let err = s
            .duplicate(
                src.id,
                CredentialPatch {
                    kind: Some("rerank".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(is_group_id_validation(&err), "{err:?}");
        let dup = s
            .duplicate(
                src.id,
                CredentialPatch {
                    model: Some("other2".into()),
                    group_id: Some(0),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dup.group_id, None);
    }

    #[tokio::test]
    async fn resolve_active_ignores_grouped_credentials() {
        let s = store().await;
        let g = s.create_group(group("embed", "g")).await.unwrap();
        s.create(channel("embed", "grouped", Some(g.id), 1))
            .await
            .unwrap();
        assert!(s.resolve_active("embed", true).await.unwrap().is_none());
        let loose = s.create(channel("embed", "loose", None, 50)).await.unwrap();
        let got = s.resolve_active("embed", true).await.unwrap().unwrap();
        assert_eq!(got.id, loose.id);
        assert_eq!(got.group_id, None);
    }

    #[tokio::test]
    async fn resolve_active_group_filters_and_orders_channels() {
        let s = store().await;
        assert!(s.resolve_active_group("embed").await.unwrap().is_none());
        let g = s
            .create_group(ModelGroupCreate {
                dimensions: Some(1024),
                ..group("embed", "g")
            })
            .await
            .unwrap();
        // 分组未启用 → None
        assert!(s.resolve_active_group("embed").await.unwrap().is_none());
        s.activate_group(g.id).await.unwrap();
        // 启用但无可用渠道 → Some + 空 channels
        let got = s.resolve_active_group("embed").await.unwrap().unwrap();
        assert!(got.channels.is_empty());
        assert_eq!((got.id, got.dimensions), (g.id, Some(1024)));

        let other = s.create_group(group("embed", "other")).await.unwrap();
        let mk = |name: &str, prio: i64| channel("embed", name, Some(g.id), prio);
        let c20b = s
            .create(CredentialCreate {
                rate_limit: Some(60),
                max_concurrency: Some(3),
                ..mk("c20b", 20)
            })
            .await
            .unwrap();
        let c10 = s.create(mk("c10", 10)).await.unwrap();
        let c20a = s.create(mk("c20a", 20)).await.unwrap();
        s.create(CredentialCreate {
            status: Some("disabled".into()),
            ..mk("off", 1)
        })
        .await
        .unwrap();
        s.create(CredentialCreate {
            endpoint: None,
            ..mk("no-endpoint", 2)
        })
        .await
        .unwrap();
        s.create(CredentialCreate {
            model: None,
            ..mk("no-model", 3)
        })
        .await
        .unwrap();
        s.create(channel("embed", "elsewhere", Some(other.id), 1))
            .await
            .unwrap();
        s.create(channel("embed", "loose", None, 1)).await.unwrap();

        let got = s.resolve_active_group("embed").await.unwrap().unwrap();
        let ids: Vec<i64> = got.channels.iter().map(|c| c.id).collect();
        assert_eq!(ids, [c10.id, c20b.id, c20a.id]); // priority，同 priority 按 id
        let ch = &got.channels[1];
        assert_eq!(
            (
                ch.name.as_str(),
                ch.priority,
                ch.rate_limit,
                ch.max_concurrency
            ),
            ("c20b", 20, Some(60), Some(3))
        );
        assert_eq!(ch.group_id, Some(g.id));
        assert_eq!(ch.api_key, "c20b");
        assert_eq!(ch.endpoint.as_deref(), Some("http://c20b/v1"));
        assert!(s.resolve_active_group("rerank").await.unwrap().is_none());
    }

    /// 仅设置 `OCE_TEST_PG_URL` 时运行：分组全流程（占位符、BIGINT/TIMESTAMPTZ、部分唯一索引、FOR UPDATE）。
    #[tokio::test]
    async fn postgres_model_groups() {
        let Ok(url) = std::env::var("OCE_TEST_PG_URL") else {
            return;
        };
        let pool = oce_db::connect_and_migrate(&url, 4, 0).await.expect("pg");
        let s = std::sync::Arc::new(SqlCredentialStore::new(pool.clone()));
        // 与同一库里的其它 PG 测试并行：名字带随机后缀，不做全表清理。
        let sfx = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let nm = |n: &str| format!("{n}-{sfx}");

        let a = s
            .create_group(ModelGroupCreate {
                status: Some("active".into()),
                dimensions: Some(1024),
                min_score: Some(0.25),
                ..group("embed", &nm("a"))
            })
            .await
            .unwrap();
        let b = s.create_group(group("embed", &nm("b"))).await.unwrap();
        assert_eq!((a.status.as_str(), a.min_score), ("active", Some(0.25)));
        assert!(a.created_at.is_some());
        assert!(matches!(
            s.create_group(group("embed", &nm("a"))).await.unwrap_err(),
            OceError::CredentialConflict(_)
        ));

        let c2 = s
            .create(CredentialCreate {
                purpose: Some("query".into()),
                ..channel("embed", &nm("c2"), Some(a.id), 2)
            })
            .await
            .unwrap();
        assert_eq!(c2.purpose, "query");
        let c1 = s
            .create(CredentialCreate {
                max_concurrency: Some(2),
                query_priority: Some(9),
                ..channel("embed", &nm("c1"), Some(a.id), 1)
            })
            .await
            .unwrap();
        let rg = s.create_group(group("rerank", &nm("rg"))).await.unwrap();
        let err = s
            .create(channel("embed", &nm("bad"), Some(rg.id), 1))
            .await
            .unwrap_err();
        assert!(is_group_id_validation(&err), "{err:?}");
        let loose = s
            .create(channel("embed", &nm("loose"), None, 0))
            .await
            .unwrap();
        assert_eq!(
            s.resolve_active("embed", true)
                .await
                .unwrap()
                .unwrap()
                .group_id,
            None
        );

        let got = s.resolve_active_group("embed").await.unwrap().unwrap();
        let ids: Vec<i64> = got.channels.iter().map(|c| c.id).collect();
        assert_eq!(ids, [c1.id, c2.id]);
        assert_eq!(got.channels[0].max_concurrency, Some(2));
        assert_eq!(
            (
                got.channels[0].query_priority,
                got.channels[1].query_priority
            ),
            (Some(9), None)
        );
        assert_eq!(
            (
                got.channels[0].purpose.as_str(),
                got.channels[1].purpose.as_str()
            ),
            ("all", "query")
        );
        let groups = s.list_groups().await.unwrap();
        let ga = groups.iter().find(|g| g.id == a.id).unwrap();
        assert_eq!((ga.channel_count, ga.active_channel_count), (2, 2));

        // 置空与删除保护
        assert!(matches!(
            s.delete_group(a.id).await.unwrap_err(),
            OceError::CredentialConflict(_)
        ));
        let upd = s
            .update(
                c2.id,
                CredentialPatch {
                    group_id: Some(0),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upd.group_id, None);

        // 并发启用：不死锁，最终恰好一个 active
        for _ in 0..5 {
            let tasks: Vec<_> = [a.id, b.id]
                .into_iter()
                .map(|id| {
                    let s = s.clone();
                    tokio::spawn(async move { s.activate_group(id).await })
                })
                .collect();
            for t in tasks {
                match t.await.unwrap() {
                    Ok(Some(_)) | Err(OceError::CredentialConflict(_)) => {}
                    other => panic!("unexpected: {other:?}"),
                }
            }
            let n = s
                .list_groups()
                .await
                .unwrap()
                .iter()
                .filter(|g| g.kind == "embed" && g.status == "active")
                .count();
            assert_eq!(n, 1);
        }

        assert!(s.delete(c1.id).await.unwrap());
        assert!(s.delete(c2.id).await.unwrap());
        assert!(s.delete(loose.id).await.unwrap());
        assert!(s.delete_group(a.id).await.unwrap());
        assert!(s.delete_group(b.id).await.unwrap());
        assert!(s.delete_group(rg.id).await.unwrap());

        // 并发一致性：校验与写入同事务、启用与删除互斥
        let sfx = sfx.to_string();
        race_kind_change_vs_group_join(&s, &sfx).await;
        race_group_write_vs_delete(&s, &sfx).await;
        race_activate_vs_delete(&s, "rerank", &sfx).await;
        race_group_param_patches(&s, &sfx).await;
        race_window_vs_budget(&s, &sfx).await;
        let strict = std::sync::Arc::new(SqlCredentialStore::new(s.pool.clone()).with_dense_dim(8));
        race_dimensions_vs_activation(&strict, &sfx).await;
    }

    // ------------------------------------------------ 并发一致性（SQLite 与 PG 共用）

    /// 并发：A 把未归组凭据改成 rerank，B 把它加入 embed 分组。
    /// 不变量：最终若有 group_id，凭据 kind 必须与分组 kind 一致；失败只能是 422。
    async fn race_kind_change_vs_group_join(s: &std::sync::Arc<SqlCredentialStore>, sfx: &str) {
        let g = s
            .create_group(group("embed", &format!("race-join-{sfx}")))
            .await
            .unwrap();
        for round in 0..8 {
            let c = s
                .create(channel(
                    "embed",
                    &format!("race-join-{sfx}-{round}"),
                    None,
                    1,
                ))
                .await
                .unwrap();
            let (s1, s2) = (s.clone(), s.clone());
            let a = tokio::spawn(async move {
                s1.update(
                    c.id,
                    CredentialPatch {
                        kind: Some("rerank".into()),
                        ..Default::default()
                    },
                )
                .await
            });
            let b = tokio::spawn(async move {
                s2.update(
                    c.id,
                    CredentialPatch {
                        group_id: Some(g.id),
                        ..Default::default()
                    },
                )
                .await
            });
            for r in [a.await.unwrap(), b.await.unwrap()] {
                match r {
                    Ok(_) => {}
                    // 归属被并发修改时 PG 返回冲突让调用方重试，也是合法结果
                    Err(OceError::CredentialConflict(_)) => {}
                    Err(e) => assert!(is_group_id_validation(&e), "{e:?}"),
                }
            }
            let row = s.get_row(c.id).await.unwrap().unwrap();
            if let Some(gid) = row.group_id {
                assert_eq!(
                    (gid, row.kind.as_str()),
                    (g.id, "embed"),
                    "kind 与分组不一致"
                );
            }
            assert!(s.delete(c.id).await.unwrap());
        }
        assert!(s.delete_group(g.id).await.unwrap());
    }

    /// 并发：create / duplicate 归入分组 vs 删除该分组。
    /// 不变量：要么凭据创建成功且删分组被拒（冲突），要么创建被 422 拒绝且分组已删；绝不出现外键 / 基础设施错误。
    async fn race_group_write_vs_delete(s: &std::sync::Arc<SqlCredentialStore>, sfx: &str) {
        for round in 0..8 {
            let g = s
                .create_group(group("embed", &format!("race-del-{sfx}-{round}")))
                .await
                .unwrap();
            let name = format!("race-del-{sfx}-{round}");
            let (s1, s2) = (s.clone(), s.clone());
            let gid = g.id;
            let create_task =
                tokio::spawn(async move { s1.create(channel("embed", &name, Some(gid), 1)).await });
            let delete_task = tokio::spawn(async move { s2.delete_group(gid).await });
            let created = create_task.await.unwrap();
            let deleted = delete_task.await.unwrap();
            match (created, deleted) {
                (Ok(c), Err(OceError::CredentialConflict(_))) => {
                    assert!(s.delete(c.id).await.unwrap());
                    assert!(s.delete_group(gid).await.unwrap());
                }
                (Ok(c), Ok(true)) => {
                    // 先创建后删除不可能成功（组内有渠道）；允许的唯一情形是删除先于创建的提交 ——
                    // 此时创建必须被拒，所以到这里说明不变量被破坏。
                    panic!("分组已删除但渠道 {} 仍创建成功", c.id);
                }
                (Err(e), Ok(true)) => assert!(is_group_id_validation(&e), "{e:?}"),
                (c, d) => panic!("unexpected: {c:?} / {d:?}"),
            }
        }
    }

    /// 并发：启用分组 b vs 删除 b。若启用因目标已删而返回 None，原启用分组 a 必须保持 active（不留半截停用）。
    async fn race_activate_vs_delete(
        s: &std::sync::Arc<SqlCredentialStore>,
        kind: &str,
        sfx: &str,
    ) {
        for round in 0..8 {
            let a = s
                .create_group(ModelGroupCreate {
                    status: Some("active".into()),
                    ..group(kind, &format!("race-act-a-{sfx}-{round}"))
                })
                .await
                .unwrap();
            let b = s
                .create_group(group(kind, &format!("race-act-b-{sfx}-{round}")))
                .await
                .unwrap();
            let (s1, s2) = (s.clone(), s.clone());
            let bid = b.id;
            let act = tokio::spawn(async move { s1.activate_group(bid).await });
            let del = tokio::spawn(async move { s2.delete_group(bid).await });
            let activated = act.await.unwrap().unwrap();
            assert!(del.await.unwrap().unwrap());
            let groups = s.list_groups().await.unwrap();
            let a_now = groups.iter().find(|g| g.id == a.id).unwrap();
            if activated.is_none() {
                assert_eq!(a_now.status, "active", "启用返回 None 却停用了原分组");
            }
            assert!(groups.iter().all(|g| g.id != bid));
            assert!(s.delete_group(a.id).await.unwrap());
        }
    }

    /// 并发 PATCH：一个改窗口、一个改重叠，各自单独合法、合并后非法。
    /// 不变量：最终行满足 overlap < max；被拒的一方返回 422（loc 指向对应字段）。
    async fn race_group_param_patches(s: &std::sync::Arc<SqlCredentialStore>, sfx: &str) {
        for round in 0..8 {
            let g = s
                .create_group(ModelGroupCreate {
                    max_input_chars: Some(1000),
                    input_overlap_chars: Some(100),
                    ..group("embed", &format!("race-param-{sfx}-{round}"))
                })
                .await
                .unwrap();
            let (s1, s2) = (s.clone(), s.clone());
            let gid = g.id;
            let a = tokio::spawn(async move {
                s1.update_group(
                    gid,
                    ModelGroupPatch {
                        max_input_chars: Some(200),
                        ..Default::default()
                    },
                )
                .await
            });
            let b = tokio::spawn(async move {
                s2.update_group(
                    gid,
                    ModelGroupPatch {
                        input_overlap_chars: Some(500),
                        ..Default::default()
                    },
                )
                .await
            });
            let (ra, rb) = (a.await.unwrap(), b.await.unwrap());
            for r in [&ra, &rb] {
                if let Err(e) = r {
                    assert!(
                        matches!(e, OceError::Validation { details, .. }
                            if details.contains_key("loc")),
                        "{e:?}"
                    );
                }
            }
            let now = s
                .list_groups()
                .await
                .unwrap()
                .into_iter()
                .find(|x| x.id == gid)
                .unwrap();
            let (m, o) = (
                now.max_input_chars.unwrap(),
                now.input_overlap_chars.unwrap(),
            );
            assert!(o < m, "行内值违反不变量: max={m} overlap={o}");
            // 两个补丁不可能都成功
            assert!(ra.is_err() || rb.is_err());
            assert!(s.delete_group(gid).await.unwrap());
        }
    }

    #[tokio::test]
    async fn group_row_invariants_enforced_and_rolled_back() {
        let s = store().await;
        let g = s
            .create_group(ModelGroupCreate {
                max_input_chars: Some(1000),
                input_overlap_chars: Some(100),
                dimensions: Some(8),
                ..group("embed", "g")
            })
            .await
            .unwrap();
        let loc_of = |e: &OceError| match e {
            OceError::Validation { details, .. } => details["loc"].clone(),
            other => panic!("unexpected: {other:?}"),
        };
        for (patch, field) in [
            (
                ModelGroupPatch {
                    input_overlap_chars: Some(1000),
                    ..Default::default()
                },
                "input_overlap_chars",
            ),
            (
                ModelGroupPatch {
                    max_input_chars: Some(50),
                    ..Default::default()
                },
                "input_overlap_chars",
            ),
            (
                ModelGroupPatch {
                    max_input_chars: Some(0),
                    ..Default::default()
                },
                "max_input_chars",
            ),
            (
                ModelGroupPatch {
                    input_overlap_chars: Some(-1),
                    ..Default::default()
                },
                "input_overlap_chars",
            ),
            (
                ModelGroupPatch {
                    dimensions: Some(0),
                    ..Default::default()
                },
                "dimensions",
            ),
        ] {
            let err = s.update_group(g.id, patch).await.unwrap_err();
            assert_eq!(loc_of(&err), serde_json::json!(["body", field]));
        }
        // 失败的更新整体回滚：值不变
        let now = &s.list_groups().await.unwrap()[0];
        assert_eq!(
            (now.max_input_chars, now.input_overlap_chars, now.dimensions),
            (Some(1000), Some(100), Some(8))
        );
        // 失败的「启用 + 非法参数」不能留下启用副作用
        let err = s
            .update_group(
                g.id,
                ModelGroupPatch {
                    status: Some("active".into()),
                    input_overlap_chars: Some(2000),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, OceError::Validation { .. }));
        assert_eq!(s.list_groups().await.unwrap()[0].status, "disabled");
        // 只有一列有值时不校验组合；创建时同样校验且不留行
        s.create_group(ModelGroupCreate {
            input_overlap_chars: Some(5000),
            ..group("embed", "only-overlap")
        })
        .await
        .unwrap();
        let err = s
            .create_group(ModelGroupCreate {
                max_input_chars: Some(10),
                input_overlap_chars: Some(10),
                ..group("embed", "bad")
            })
            .await
            .unwrap_err();
        assert!(matches!(err, OceError::Validation { .. }));
        assert_eq!(s.list_groups().await.unwrap().len(), 2);
    }

    /// 嵌入分组窗口 vs 渠道预算：A 改窗口，B 改渠道预算，各自单独合法、合并非法。
    /// 不变量：最终（窗口、预算）满足 预算 >= 窗口；被拒的一方返回 422 或 409。
    async fn race_window_vs_budget(s: &std::sync::Arc<SqlCredentialStore>, sfx: &str) {
        for round in 0..8 {
            let g = s
                .create_group(ModelGroupCreate {
                    max_input_chars: Some(1000),
                    ..group("embed", &format!("race-budget-{sfx}-{round}"))
                })
                .await
                .unwrap();
            let c = s
                .create(CredentialCreate {
                    max_batch_chars: Some(4000),
                    ..channel(
                        "embed",
                        &format!("race-budget-{sfx}-{round}"),
                        Some(g.id),
                        1,
                    )
                })
                .await
                .unwrap();
            let (s1, s2) = (s.clone(), s.clone());
            let (gid, cid) = (g.id, c.id);
            let a = tokio::spawn(async move {
                s1.update_group(
                    gid,
                    ModelGroupPatch {
                        max_input_chars: Some(3000),
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
            });
            let b = tokio::spawn(async move {
                s2.update(
                    cid,
                    CredentialPatch {
                        max_batch_chars: Some(2000),
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
            });
            let (ra, rb) = (a.await.unwrap(), b.await.unwrap());
            for r in [&ra, &rb] {
                if let Err(e) = r {
                    assert!(
                        matches!(
                            e,
                            OceError::Validation { .. } | OceError::CredentialConflict(_)
                        ),
                        "{e:?}"
                    );
                }
            }
            assert!(ra.is_err() || rb.is_err(), "两个写入不应同时成功");
            let window = s
                .list_groups()
                .await
                .unwrap()
                .into_iter()
                .find(|x| x.id == gid)
                .unwrap()
                .max_input_chars
                .unwrap();
            let budget = s
                .list()
                .await
                .unwrap()
                .into_iter()
                .find(|x| x.id == cid)
                .unwrap()
                .max_batch_chars
                .unwrap();
            assert!(budget >= window, "预算 {budget} < 窗口 {window}");
            assert!(s.delete(cid).await.unwrap());
            assert!(s.delete_group(gid).await.unwrap());
        }
    }

    #[tokio::test]
    async fn embed_budget_cross_check_single_threaded() {
        let s = std::sync::Arc::new(store().await.with_embed_defaults(8000, 16000));
        let g = s
            .create_group(ModelGroupCreate {
                max_input_chars: Some(1000),
                ..group("embed", "g")
            })
            .await
            .unwrap();
        let loc_is = |e: &OceError, f: &str| {
            matches!(e, OceError::Validation { details, .. }
                if details.get("loc") == Some(&serde_json::json!(["body", f])))
        };
        // 渠道预算 < 分组窗口：创建被拒
        let err = s
            .create(CredentialCreate {
                max_batch_chars: Some(500),
                ..channel("embed", "low", Some(g.id), 1)
            })
            .await
            .unwrap_err();
        assert!(loc_is(&err, "max_batch_chars"), "{err:?}");
        // 未设预算 → 回落默认预算 16000，合法
        let ok = s
            .create(channel("embed", "dflt", Some(g.id), 1))
            .await
            .unwrap();
        // 改窗口超过默认预算被拒（loc 指向 max_input_chars），且不落库
        let err = s
            .update_group(
                g.id,
                ModelGroupPatch {
                    max_input_chars: Some(20000),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(loc_is(&err, "max_input_chars"), "{err:?}");
        assert_eq!(
            s.list_groups().await.unwrap()[0].max_input_chars,
            Some(1000)
        );
        // 停用的渠道不参与校验；重新启用时复验
        let off = s
            .create(CredentialCreate {
                status: Some("disabled".into()),
                max_batch_chars: Some(10),
                ..channel("embed", "off", Some(g.id), 2)
            })
            .await
            .unwrap();
        let err = s
            .update(
                off.id,
                CredentialPatch {
                    status: Some("active".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(loc_is(&err, "max_batch_chars"), "{err:?}");
        // 复制出预算过小的渠道被拒；无关字段的修改不被历史问题卡住
        let err = s
            .duplicate(
                ok.id,
                CredentialPatch {
                    model: Some("m2".into()),
                    max_batch_chars: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(loc_is(&err, "max_batch_chars"), "{err:?}");
        s.update(
            off.id,
            CredentialPatch {
                note: Some("n".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        // 未注入默认值：只有两边都显式才校验
        let bare = store().await;
        let g2 = bare
            .create_group(ModelGroupCreate {
                max_input_chars: Some(1000),
                ..group("embed", "g")
            })
            .await
            .unwrap();
        bare.create(channel("embed", "implicit", Some(g2.id), 1))
            .await
            .unwrap();
        bare.update_group(
            g2.id,
            ModelGroupPatch {
                max_input_chars: Some(99999),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    /// 改维度 vs 启用：停用分组 b（维度 8 = dense_dim）上，A 把维度改成 16，B 启用它。
    /// 不变量：不会出现「启用且维度 != dense_dim」；启用被拒时原启用分组 a 保持启用。
    async fn race_dimensions_vs_activation(s: &std::sync::Arc<SqlCredentialStore>, sfx: &str) {
        let mk = |name: String, dims: i64| ModelGroupCreate {
            dimensions: Some(dims),
            ..group("embed", &name)
        };
        for round in 0..8 {
            let a = s
                .create_group(mk(format!("race-dim-a-{sfx}-{round}"), 8))
                .await
                .unwrap();
            let ca = s
                .create(channel(
                    "embed",
                    &format!("race-dim-a-{sfx}-{round}"),
                    Some(a.id),
                    1,
                ))
                .await
                .unwrap();
            s.activate_group(a.id).await.unwrap().unwrap();
            let b = s
                .create_group(mk(format!("race-dim-b-{sfx}-{round}"), 8))
                .await
                .unwrap();
            let cb = s
                .create(channel(
                    "embed",
                    &format!("race-dim-b-{sfx}-{round}"),
                    Some(b.id),
                    1,
                ))
                .await
                .unwrap();
            let (s1, s2) = (s.clone(), s.clone());
            let bid = b.id;
            let patch = tokio::spawn(async move {
                s1.update_group(
                    bid,
                    ModelGroupPatch {
                        dimensions: Some(16),
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
            });
            let act = tokio::spawn(async move { s2.activate_group(bid).await.map(|_| ()) });
            let (rp, ra) = (patch.await.unwrap(), act.await.unwrap());
            for r in [&rp, &ra] {
                if let Err(e) = r {
                    assert!(
                        matches!(
                            e,
                            OceError::Validation { .. } | OceError::CredentialConflict(_)
                        ),
                        "{e:?}"
                    );
                }
            }
            let groups = s.list_groups().await.unwrap();
            for g in groups
                .iter()
                .filter(|g| g.status == "active" && g.kind == "embed")
            {
                assert_eq!(g.dimensions, Some(8), "启用分组 {} 的维度不符", g.name);
            }
            let a_now = groups.iter().find(|g| g.id == a.id).unwrap();
            let b_now = groups.iter().find(|g| g.id == bid).unwrap();
            if b_now.status != "active" {
                assert_eq!(a_now.status, "active", "启用被拒却停用了原分组");
            }
            assert!(rp.is_err() || ra.is_err() || b_now.dimensions == Some(8));
            assert!(s.delete(ca.id).await.unwrap());
            assert!(s.delete(cb.id).await.unwrap());
            assert!(s.delete_group(a.id).await.unwrap());
            assert!(s.delete_group(bid).await.unwrap());
        }
    }

    #[tokio::test]
    async fn purpose_write_validate_duplicate_and_resolve() {
        let s = store().await;
        let eg = s.create_group(group("embed", "eg")).await.unwrap();
        let loc_purpose = |e: &OceError| {
            matches!(e, OceError::Validation { details, .. }
                if details.get("loc") == Some(&serde_json::json!(["body", "purpose"])))
        };
        // 默认 all
        let c = s
            .create(channel("embed", "c", Some(eg.id), 1))
            .await
            .unwrap();
        assert_eq!(c.purpose, "all");
        // 非法取值 → 422（创建 / 更新 / 复制），且不落库
        let err = s
            .create(CredentialCreate {
                purpose: Some("both".into()),
                ..channel("embed", "bad", Some(eg.id), 1)
            })
            .await
            .unwrap_err();
        assert!(loc_purpose(&err), "{err:?}");
        let bad = CredentialPatch {
            purpose: Some("".into()),
            ..Default::default()
        };
        assert!(loc_purpose(&s.update(c.id, bad.clone()).await.unwrap_err()));
        assert!(loc_purpose(&s.duplicate(c.id, bad).await.unwrap_err()));
        // PATCH 改用途；不带 purpose 不改
        let upd = s
            .update(
                c.id,
                CredentialPatch {
                    purpose: Some("index".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upd.purpose, "index");
        let upd = s
            .update(
                c.id,
                CredentialPatch {
                    note: Some("n".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upd.purpose, "index");
        // 复制继承
        let dup = s
            .duplicate(
                c.id,
                CredentialPatch {
                    name: Some("c-copy".into()),
                    api_key: Some("k2".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dup.purpose, "index");
        let q = s
            .create(CredentialCreate {
                purpose: Some("query".into()),
                ..channel("embed", "q", Some(eg.id), 2)
            })
            .await
            .unwrap();
        s.activate_group(eg.id).await.unwrap();
        let got = s.resolve_active_group("embed").await.unwrap().unwrap();
        let pairs: Vec<(i64, String)> = got
            .channels
            .iter()
            .map(|ch| (ch.id, ch.purpose.clone()))
            .collect();
        assert_eq!(
            pairs,
            [
                (c.id, "index".to_owned()),
                (dup.id, "index".to_owned()),
                (q.id, "query".to_owned())
            ]
        );
    }

    #[tokio::test]
    async fn activation_needs_a_usable_channel_for_each_path() {
        let s = store().await.with_dense_dim(8);
        let g = s
            .create_group(ModelGroupCreate {
                dimensions: Some(8),
                ..group("embed", "g")
            })
            .await
            .unwrap();
        s.create(CredentialCreate {
            purpose: Some("index".into()),
            ..channel("embed", "i", Some(g.id), 1)
        })
        .await
        .unwrap();
        // 只有建索引渠道：检索没有可用渠道
        let err = s.activate_group(g.id).await.unwrap_err();
        assert!(err.to_string().contains("query"), "{err:?}");
        // 停用的「仅检索」渠道不算
        let q = s
            .create(CredentialCreate {
                purpose: Some("query".into()),
                status: Some("disabled".into()),
                ..channel("embed", "q", Some(g.id), 2)
            })
            .await
            .unwrap();
        assert!(s.activate_group(g.id).await.is_err());
        s.update(
            q.id,
            CredentialPatch {
                status: Some("active".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            s.activate_group(g.id).await.unwrap().unwrap().status,
            "active"
        );
    }

    #[tokio::test]
    async fn dense_dim_activation_checks() {
        let s = store().await.with_dense_dim(8);
        let mk = |name: &str, dims: Option<i64>| ModelGroupCreate {
            dimensions: dims,
            ..group("embed", name)
        };
        let loc_is = |e: &OceError, f: &str| {
            matches!(e, OceError::Validation { details, .. }
                if details.get("loc") == Some(&serde_json::json!(["body", f])))
        };
        let g = s.create_group(mk("g", Some(16))).await.unwrap();
        s.create(channel("embed", "c", Some(g.id), 1))
            .await
            .unwrap();
        // 维度不符
        let err = s.activate_group(g.id).await.unwrap_err();
        assert!(loc_is(&err, "dimensions"), "{err:?}");
        // 维度符合但无渠道 / 渠道不可用
        let g2 = s.create_group(mk("g2", Some(8))).await.unwrap();
        let err = s.activate_group(g2.id).await.unwrap_err();
        assert!(loc_is(&err, "status"), "{err:?}");
        s.create(CredentialCreate {
            endpoint: None,
            ..channel("embed", "noep", Some(g2.id), 1)
        })
        .await
        .unwrap();
        assert!(s.activate_group(g2.id).await.is_err());
        let ok = s
            .create(channel("embed", "ok", Some(g2.id), 2))
            .await
            .unwrap();
        assert_eq!(
            s.activate_group(g2.id).await.unwrap().unwrap().status,
            "active"
        );
        // 启用分组改维度被拒且不落库；改备注不受影响
        let err = s
            .update_group(
                g2.id,
                ModelGroupPatch {
                    dimensions: Some(16),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(loc_is(&err, "dimensions"), "{err:?}");
        s.update_group(
            g2.id,
            ModelGroupPatch {
                note: Some("n".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        // 启用另一个失败时，不能停用 g2
        assert!(s.activate_group(g.id).await.is_err());
        let by_name: std::collections::HashMap<_, _> = s
            .list_groups()
            .await
            .unwrap()
            .into_iter()
            .map(|g| (g.name, (g.status, g.dimensions)))
            .collect();
        assert_eq!(by_name["g2"], ("active".into(), Some(8)));
        assert_eq!(by_name["g"].0, "disabled");
        // 以 active 创建：无渠道必然失败，且不留行
        let n = s.list_groups().await.unwrap().len();
        let err = s
            .create_group(ModelGroupCreate {
                status: Some("active".into()),
                ..mk("born", Some(8))
            })
            .await
            .unwrap_err();
        assert!(matches!(err, OceError::Validation { .. }));
        assert_eq!(s.list_groups().await.unwrap().len(), n);
        // rerank 分组不受影响
        let r = s
            .create_group(ModelGroupCreate {
                status: Some("active".into()),
                ..group("rerank", "r")
            })
            .await
            .unwrap();
        assert_eq!(r.status, "active");
        assert!(s.delete(ok.id).await.unwrap());
    }

    #[tokio::test]
    async fn sqlite_concurrent_consistency() {
        let path = std::env::temp_dir().join(format!("oce-cred-race-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let pool =
            oce_db::connect_and_migrate(&format!("sqlite+aiosqlite:///{}", path.display()), 4, 0)
                .await
                .unwrap();
        let s = std::sync::Arc::new(SqlCredentialStore::new(pool).with_embed_defaults(8000, 16000));
        race_kind_change_vs_group_join(&s, "s").await;
        race_window_vs_budget(&s, "s").await;
        race_group_write_vs_delete(&s, "s").await;
        race_activate_vs_delete(&s, "embed", "s").await;
        race_group_param_patches(&s, "s").await;
        let strict = std::sync::Arc::new(SqlCredentialStore::new(s.pool.clone()).with_dense_dim(8));
        race_dimensions_vs_activation(&strict, "s").await;
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn activate_and_update_nonexistent_group_leave_active_untouched() {
        let s = store().await;
        let a = s
            .create_group(ModelGroupCreate {
                status: Some("active".into()),
                ..group("embed", "a")
            })
            .await
            .unwrap();
        assert!(s.activate_group(12345).await.unwrap().is_none());
        assert!(
            s.update_group(
                12345,
                ModelGroupPatch {
                    status: Some("active".into()),
                    ..Default::default()
                }
            )
            .await
            .unwrap()
            .is_none()
        );
        assert_eq!(s.list_groups().await.unwrap()[0].id, a.id);
        assert_eq!(s.list_groups().await.unwrap()[0].status, "active");
    }

    #[tokio::test]
    async fn resolve_active_group_filters_dirty_kind_rows() {
        let s = store().await;
        let g = s
            .create_group(ModelGroupCreate {
                status: Some("active".into()),
                ..group("embed", "g")
            })
            .await
            .unwrap();
        let ok = s
            .create(channel("embed", "ok", Some(g.id), 1))
            .await
            .unwrap();
        let dirty = s.create(channel("rerank", "dirty", None, 2)).await.unwrap();
        // 绕过应用层校验直接写入历史脏数据：rerank 凭据挂在 embed 分组下
        let DbPool::Sqlite(p) = &s.pool else {
            unreachable!()
        };
        sqlx::query("UPDATE model_credentials SET group_id = ? WHERE id = ?")
            .bind(g.id)
            .bind(dirty.id)
            .execute(p)
            .await
            .unwrap();
        let got = s.resolve_active_group("embed").await.unwrap().unwrap();
        let ids: Vec<i64> = got.channels.iter().map(|c| c.id).collect();
        assert_eq!(ids, [ok.id]);
    }
}
