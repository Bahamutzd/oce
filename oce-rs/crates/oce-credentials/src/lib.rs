//! model_credentials 表的 SQL 实现：`CredentialAdminStore` 与 `CredentialResolver`。
//!
//! 对应 Python `infrastructure/persistence/credential_admin_store.py` 与
//! `infrastructure/embed/credential_embedder.py::_resolve_config` 的 SQL。
//! 双方言：SQLite 用 `?`，PG 用 `$n`；整数一律 i64，时间一律 `DateTime<Utc>`。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use oce_core::credentials::{
    ActiveCredential, ActiveGroup, CREDENTIAL_KINDS, CredentialAdminStore, CredentialCreate,
    CredentialPatch, CredentialRecord, CredentialResolver, GROUP_KINDS, ModelGroupAdminStore,
    ModelGroupCreate, ModelGroupPatch, ModelGroupRecord, api_key_last4,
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
        set!(kind, name, status, priority, timeout_seconds);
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
            group_id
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
}

impl SqlCredentialStore {
    pub fn new(pool: DbPool) -> Self {
        Self { pool }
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

    /// 写入类语句（带 RETURNING *）：唯一冲突映射为 `CredentialConflict`。
    async fn write_returning(&self, sql: &str, args: Vec<Arg>) -> OceResult<Option<Row>> {
        match &self.pool {
            DbPool::Sqlite(p) => bind_all!(sqlx::query_as::<_, Row>(sql), args)
                .fetch_optional(p)
                .await
                .map_err(map_write),
            DbPool::Postgres(p) => bind_all!(sqlx::query_as::<_, Row>(sql), args)
                .fetch_optional(p)
                .await
                .map_err(map_write),
        }
    }

    async fn get_row(&self, id: i64) -> OceResult<Option<Row>> {
        let sql = format!("SELECT * FROM model_credentials WHERE id = {}", self.ph(1));
        Ok(self
            .fetch_rows(&sql, vec![Arg::Int(Some(id))])
            .await?
            .into_iter()
            .next())
    }

    /// 校验凭据归属：分组必须存在，且 kind 与凭据（更新后的）kind 一致。
    async fn check_group_for(&self, group_id: i64, kind: &str) -> OceResult<()> {
        let sql = format!("SELECT kind FROM model_groups WHERE id = {}", self.ph(1));
        let rows: Vec<(String,)> = match &self.pool {
            DbPool::Sqlite(p) => sqlx::query_as(&sql).bind(group_id).fetch_all(p).await,
            DbPool::Postgres(p) => sqlx::query_as(&sql).bind(group_id).fetch_all(p).await,
        }
        .map_err(map_db)?;
        match rows.first() {
            None => Err(group_id_invalid(format!("group {group_id} does not exist"))),
            Some((group_kind,)) if group_kind != kind => Err(group_id_invalid(format!(
                "group {group_id} has kind {group_kind:?}, which does not match credential kind {kind:?}"
            ))),
            Some(_) => Ok(()),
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

    /// 事务内：把同 kind 其它启用分组置为 disabled。PG 先按 id 顺序锁住该 kind 的全部分组行，
    /// 避免两个并发启用互相等待对方持有的行而死锁（锁住后串行执行，后到者胜出）。
    async fn tx_disable_others(&self, tx: &mut Tx, kind: &str, keep_id: i64) -> OceResult<()> {
        if matches!(self.pool, DbPool::Postgres(_)) {
            let sql = format!(
                "SELECT id FROM model_groups WHERE kind = {} ORDER BY id FOR UPDATE",
                self.ph(1)
            );
            tx.fetch::<IdRow>(&sql, vec![Arg::Text(Some(kind.to_string()))])
                .await
                .map_err(map_group_write)?;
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
        Ok(())
    }

    async fn insert_row(&self, row: &Row) -> OceResult<CredentialRecord> {
        let cols = row.columns();
        let names: Vec<&str> = cols.iter().map(|c| c.0).collect();
        let phs: Vec<String> = (1..=cols.len()).map(|i| self.ph(i)).collect();
        let sql = format!(
            "INSERT INTO model_credentials ({}) VALUES ({}) RETURNING *",
            names.join(", "),
            phs.join(", ")
        );
        let args = cols.into_iter().map(|c| c.1).collect();
        let saved = self
            .write_returning(&sql, args)
            .await?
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
        let row = Row::from_create(data, Utc::now());
        if let Some(group_id) = row.group_id {
            self.check_group_for(group_id, &row.kind).await?;
        }
        self.insert_row(&row).await
    }

    async fn update(
        &self,
        credential_id: i64,
        changes: CredentialPatch,
    ) -> OceResult<Option<CredentialRecord>> {
        if let Some(kind) = &changes.kind {
            validate_kind(kind)?;
        }
        let Some(mut row) = self.get_row(credential_id).await? else {
            return Ok(None);
        };
        let mut touched = Row::patched_columns(&changes);
        touched.push("updated_at");
        // 改 kind 或改归属时，用更新后的 kind 重新校验；其它补丁不碰历史数据。
        let regroup = changes.kind.is_some() || changes.group_id.is_some_and(|g| g != 0);
        row.apply_patch(changes);
        if let (true, Some(group_id)) = (regroup, row.group_id) {
            self.check_group_for(group_id, &row.kind).await?;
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
        Ok(self
            .write_returning(&sql, args)
            .await?
            .map(|r| r.to_record()))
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
        let Some(mut row) = self.get_row(credential_id).await? else {
            return Ok(None);
        };
        // 省略 api_key 即复用源 key：这正是「同一把 key 换用途」复制的关键。
        row.apply_patch(changes);
        if let Some(group_id) = row.group_id {
            self.check_group_for(group_id, &row.kind).await?;
        }
        let now = Utc::now();
        row.created_at = now;
        row.updated_at = now;
        row.last_used_at = None;
        Ok(Some(self.insert_row(&row).await?))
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
            "SELECT * FROM model_credentials WHERE group_id = {} AND status = 'active' \
             AND endpoint IS NOT NULL AND model IS NOT NULL ORDER BY priority, id",
            self.ph(1)
        );
        let rows = self
            .fetch_rows(&sql, vec![Arg::Int(Some(group.id))])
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
            self.tx_disable_others(&mut tx, &data.kind, id).await?;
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
        if changes.status.as_deref() == Some(GROUP_STATUS_ACTIVE) {
            self.tx_disable_others(&mut tx, &current.kind, group_id)
                .await?;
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
        tx.execute(&sql, args).await.map_err(map_group_write)?;
        let row = self.tx_get_group(&mut tx, group_id).await?;
        tx.commit().await.map_err(map_group_write)?;
        Ok(row.map(|r| r.to_record()))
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
            .create(channel("embed", &nm("c2"), Some(a.id), 2))
            .await
            .unwrap();
        let c1 = s
            .create(CredentialCreate {
                max_concurrency: Some(2),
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
    }
}
