//! model_credentials 表的 SQL 实现：`CredentialAdminStore` 与 `CredentialResolver`。
//!
//! 对应 Python `infrastructure/persistence/credential_admin_store.py` 与
//! `infrastructure/embed/credential_embedder.py::_resolve_config` 的 SQL。
//! 双方言：SQLite 用 `?`，PG 用 `$n`；整数一律 i64，时间一律 `DateTime<Utc>`。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use oce_core::credentials::{
    ActiveCredential, CREDENTIAL_KINDS, CredentialAdminStore, CredentialCreate, CredentialPatch,
    CredentialRecord, CredentialResolver, api_key_last4,
};
use oce_core::{OceError, OceResult};
use oce_db::DbPool;
use sha2::{Digest, Sha256};
use sqlx::FromRow;

const DEFAULT_STATUS: &str = "active";
const DEFAULT_PRIORITY: i64 = 100;
const DEFAULT_TIMEOUT_SECONDS: i64 = 30;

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
            group_id: data.group_id,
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
            num_rewrites
        );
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
            num_rewrites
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
            ("created_at", Arg::Time(self.created_at)),
            ("updated_at", Arg::Time(self.updated_at)),
        ]
    }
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
        self.insert_row(&Row::from_create(data, Utc::now())).await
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
        row.apply_patch(changes);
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
            "SELECT * FROM model_credentials WHERE kind = {} AND status = 'active'{extra} \
             ORDER BY priority, id LIMIT 1",
            self.ph(1)
        );
        let rows = self
            .fetch_rows(&sql, vec![Arg::Text(Some(kind.to_string()))])
            .await?;
        Ok(rows.first().map(Row::to_active))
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
}
