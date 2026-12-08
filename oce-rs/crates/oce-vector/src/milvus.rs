//! Milvus REST v2 实现（服务模式）。对应 Python `milvus3/{client,schema,search_store,path_index}.py`。

use std::time::Duration;

use async_trait::async_trait;
use oce_config::MilvusSettings;
use oce_core::ports::{PathDoc, PathSearchStore, SearchStore, VectorIndex, VectorItem};
use oce_core::reports::{VectorCollectionStat, VectorStoreStat};
use oce_core::search::{PathSearchResult, SearchHit};
use oce_core::{OceError, OceResult};
use serde_json::{Value, json};
use tokio::sync::OnceCell;

const MAX_CONTENT_BYTES: usize = 65_535;
const MAX_PATH_BYTES: usize = 512;
const MAX_PATH_DOCUMENT_BYTES: usize = 2048;
/// 单次请求体受 Milvus 消息体上限约束，写入与删除都分批。
const UPSERT_BATCH: usize = 1000;
/// 删除按 blob 过滤；blob 名走表达式模板参数（`exprParams`），请求体很小，批可以放大。
const DELETE_BATCH: usize = 1000;

fn infra(context: &str, e: impl std::fmt::Display) -> OceError {
    OceError::Infrastructure(format!("{context}: {e}"))
}

/// blob_name 会被拼进过滤表达式，必须是 64 位 hex，防表达式注入。
fn validate_blob_name(blob_name: &str) -> OceResult<&str> {
    if blob_name.len() != 64 || !blob_name.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(OceError::Domain(
            "Milvus blob filters require a SHA256 blob_name".into(),
        ));
    }
    Ok(blob_name)
}

/// 构造 `blob_name in {blob_names}` 过滤表达式及其模板参数（REST v2 的 `exprParams`）；任一 blob_name 非法即报错。
///
/// 为什么不把名字拼进表达式字面量：真实 Milvus 3.0 实测 2 万个名字（字面量 1.3MB）能解析，但比模板参数慢约
/// 40%-60%，且字面量规模随 scope 线性放大请求体与解析开销（10 万名字 6.6MB，约 3.3-5.8s；模板参数约 3.0s）。
/// 模板参数在 1 万至 20 万个名字下都可用；按批拆分查询再合并 top-k 反而更慢（20 批 x 1000 共约 1.2s，
/// 单次约 0.7s），还要自己处理合并后的 top-k 语义，所以只用单次模板参数查询。
/// 名字去重（保持首次出现顺序），避免重复项放大解析代价。
fn blob_scope(blob_names: &[String]) -> OceResult<(&'static str, Value)> {
    let mut seen = std::collections::HashSet::with_capacity(blob_names.len());
    let mut names = Vec::with_capacity(blob_names.len());
    for b in blob_names {
        let b = validate_blob_name(b)?;
        if seen.insert(b) {
            names.push(b);
        }
    }
    Ok(("blob_name in {blob_names}", json!({"blob_names": names})))
}

/// REST 对 JSON 字段返回的是 JSON 字符串（而不是对象），这里统一还原成 `Value`。
fn json_field(row: &Value, key: &str) -> Value {
    match row.get(key) {
        Some(Value::String(s)) => serde_json::from_str(s).unwrap_or(Value::Null),
        Some(v) => v.clone(),
        None => Value::Null,
    }
}

/// 按 UTF-8 字符边界截断到 `max_bytes`，返回 (文本, 是否被截断)。
fn fit_field(text: &str, max_bytes: usize) -> (&str, bool) {
    if text.len() <= max_bytes {
        return (text, false);
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    (&text[..end], true)
}

pub struct MilvusRestStore {
    http: reqwest::Client,
    base: String,
    settings: MilvusSettings,
    ready: OnceCell<()>,
}

impl MilvusRestStore {
    pub fn new(settings: &MilvusSettings) -> OceResult<Self> {
        let mut headers = reqwest::header::HeaderMap::new();
        if let Some(token) = settings.token.as_deref().filter(|t| !t.is_empty()) {
            let mut v = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|e| infra("Milvus token 非法", e))?;
            v.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, v);
        }
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| infra("创建 Milvus HTTP 客户端失败", e))?;
        Ok(Self {
            http,
            base: settings.endpoint.trim_end_matches('/').to_owned(),
            settings: settings.clone(),
            ready: OnceCell::new(),
        })
    }

    /// 调用 REST 接口，返回响应里的 `data`；HTTP 非 2xx 或 `code != 0` 都视为失败。
    async fn call(&self, path: &str, body: Value) -> OceResult<Value> {
        let resp = self
            .http
            .post(format!("{}{path}", self.base))
            .json(&body)
            .send()
            .await
            .map_err(|e| infra(&format!("Milvus 请求失败 {path}"), e))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| infra("读取 Milvus 响应失败", e))?;
        if !status.is_success() {
            return Err(infra(&format!("Milvus {path} HTTP {status}"), text));
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| infra("解析 Milvus 响应失败", e))?;
        let code = v.get("code").and_then(Value::as_i64).unwrap_or(0);
        if code != 0 {
            let msg = v.get("message").and_then(Value::as_str).unwrap_or("");
            return Err(infra(&format!("Milvus {path} 返回 code={code}"), msg));
        }
        Ok(v.get("data").cloned().unwrap_or(Value::Null))
    }

    fn index_params(&self, field: &str, hnsw_m: u32) -> Value {
        json!([{
            "fieldName": field,
            "indexName": field,
            "indexType": self.settings.dense_index_type,
            "metricType": self.settings.dense_metric_type,
            "params": {"M": hnsw_m, "efConstruction": self.settings.hnsw_ef_construction},
        }])
    }

    fn chunk_fields(&self) -> Value {
        let dim = self.settings.dense_dim;
        json!([
            {"fieldName": "chunk_id", "dataType": "VarChar", "isPrimary": true,
             "elementTypeParams": {"max_length": "64"}},
            {"fieldName": "content_hash", "dataType": "VarChar",
             "elementTypeParams": {"max_length": "64"}},
            {"fieldName": "content", "dataType": "VarChar",
             "elementTypeParams": {"max_length": MAX_CONTENT_BYTES.to_string()}},
            {"fieldName": "blob_name", "dataType": "VarChar",
             "elementTypeParams": {"max_length": "64"}},
            {"fieldName": "metadata", "dataType": "JSON"},
            {"fieldName": "dense_vector", "dataType": "FloatVector",
             "elementTypeParams": {"dim": dim.to_string()}},
        ])
    }

    fn path_fields(&self) -> Value {
        let dim = self.settings.dense_dim;
        json!([
            {"fieldName": "path_id", "dataType": "VarChar", "isPrimary": true,
             "elementTypeParams": {"max_length": "512"}},
            {"fieldName": "blob_name", "dataType": "VarChar",
             "elementTypeParams": {"max_length": "64"}},
            {"fieldName": "path", "dataType": "VarChar",
             "elementTypeParams": {"max_length": MAX_PATH_BYTES.to_string()}},
            {"fieldName": "path_document", "dataType": "VarChar",
             "elementTypeParams": {"max_length": MAX_PATH_DOCUMENT_BYTES.to_string()}},
            {"fieldName": "path_vector", "dataType": "FloatVector",
             "elementTypeParams": {"dim": dim.to_string()}},
        ])
    }

    async fn ensure_collection(
        &self,
        name: &str,
        fields: Value,
        vector_field: &str,
        m: u32,
    ) -> OceResult<()> {
        let has = self
            .call(
                "/v2/vectordb/collections/has",
                json!({"collectionName": name}),
            )
            .await?;
        if !has.get("has").and_then(Value::as_bool).unwrap_or(false) {
            self.call(
                "/v2/vectordb/collections/create",
                // Strong 一致性：REST 默认 Bounded，写后（含删除后）立即读可能看不到最新数据。
                json!({"collectionName": name,
                       "params": {"consistencyLevel": "Strong"},
                       "schema": {"autoId": false, "enableDynamicField": false, "fields": fields}}),
            )
            .await?;
            self.call(
                "/v2/vectordb/indexes/create",
                json!({"collectionName": name, "indexParams": self.index_params(vector_field, m)}),
            )
            .await
            .map_err(|e| infra(&format!("创建 Milvus 索引失败 {name}"), e))?;
        }
        // load 幂等；已存在的集合重启后可能处于 released 状态。
        self.call(
            "/v2/vectordb/collections/load",
            json!({"collectionName": name}),
        )
        .await?;
        Ok(())
    }

    /// 确保两个集合存在、建好 HNSW 索引并已 load。
    pub async fn ensure_collections(&self) -> OceResult<()> {
        self.ready
            .get_or_try_init(|| async {
                self.ensure_collection(
                    &self.settings.collection_name,
                    self.chunk_fields(),
                    "dense_vector",
                    self.settings.hnsw_m,
                )
                .await?;
                // 路径索引沿用 Python 的轻量参数 M=16。
                self.ensure_collection(
                    &self.settings.path_collection_name,
                    self.path_fields(),
                    "path_vector",
                    16,
                )
                .await
            })
            .await
            .map(|_| ())
    }

    async fn search_raw(&self, req: SearchRequest<'_>) -> OceResult<Vec<Value>> {
        let SearchRequest {
            collection,
            anns_field,
            vector,
            allowed,
            top_k,
            ef,
            output_fields,
        } = req;
        if matches!(allowed, Some([])) || top_k == 0 {
            return Ok(Vec::new());
        }
        self.ensure_collections().await?;
        let mut body = json!({
            "collectionName": collection,
            "data": [vector],
            "annsField": anns_field,
            "limit": top_k,
            "outputFields": output_fields,
            "searchParams": {
                "metricType": self.settings.dense_metric_type,
                "params": {"ef": ef},
            },
        });
        if let Some(blobs) = allowed {
            let (filter, params) = blob_scope(blobs)?;
            body["filter"] = Value::String(filter.to_owned());
            body["exprParams"] = params;
        }
        match self.call("/v2/vectordb/entities/search", body).await? {
            Value::Array(rows) => Ok(rows),
            _ => Ok(Vec::new()),
        }
    }

    async fn delete_by_blobs(&self, collection: &str, blob_names: &[String]) -> OceResult<()> {
        if blob_names.is_empty() {
            return Ok(());
        }
        self.ensure_collections().await?;
        for batch in blob_names.chunks(DELETE_BATCH) {
            let (filter, params) = blob_scope(batch)?;
            self.call(
                "/v2/vectordb/entities/delete",
                json!({"collectionName": collection, "filter": filter, "exprParams": params}),
            )
            .await?;
        }
        Ok(())
    }

    async fn row_count(&self, name: &str) -> OceResult<Option<i64>> {
        let has = self
            .call(
                "/v2/vectordb/collections/has",
                json!({"collectionName": name}),
            )
            .await?;
        if !has.get("has").and_then(Value::as_bool).unwrap_or(false) {
            return Ok(None);
        }
        // get_stats 的 rowCount 只统计已 flush 的 segment，刚写入的数据读到 0；
        // count(*) 查询在 Strong 一致性下立即反映写入与删除，失败时才退回 get_stats。
        if let Ok(Value::Array(rows)) = self
            .call(
                "/v2/vectordb/entities/query",
                json!({"collectionName": name, "filter": "", "outputFields": ["count(*)"]}),
            )
            .await
            && let Some(n) = rows
                .first()
                .and_then(|r| r.get("count(*)"))
                .and_then(Value::as_i64)
        {
            return Ok(Some(n));
        }
        let stats = self
            .call(
                "/v2/vectordb/collections/get_stats",
                json!({"collectionName": name}),
            )
            .await?;
        // rowCount 可能是数字也可能是字符串。
        Ok(Some(match stats.get("rowCount") {
            Some(Value::Number(n)) => n.as_i64().unwrap_or(0),
            Some(Value::String(s)) => s.parse().unwrap_or(0),
            _ => 0,
        }))
    }
}

/// `search_raw` 的参数集合（chunks 与 paths 两个集合共用同一搜索流程）。
struct SearchRequest<'a> {
    collection: &'a str,
    anns_field: &'a str,
    vector: &'a [f32],
    allowed: Option<&'a [String]>,
    top_k: usize,
    ef: u32,
    output_fields: &'a [&'a str],
}

fn str_field(v: &Value, key: &str) -> String {
    v.get(key).and_then(Value::as_str).unwrap_or("").to_owned()
}

#[async_trait]
impl SearchStore for MilvusRestStore {
    async fn search(
        &self,
        _query: &str,
        query_vector: &[f32],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
        vector_threshold: f64,
    ) -> OceResult<Vec<SearchHit>> {
        let ef = self
            .settings
            .hnsw_ef_search
            .max((top_k * 2).min(u32::MAX as usize) as u32);
        let rows = self
            .search_raw(SearchRequest {
                collection: &self.settings.collection_name,
                anns_field: "dense_vector",
                vector: query_vector,
                allowed: allowed_blob_names,
                top_k,
                ef,
                output_fields: &[
                    "chunk_id",
                    "content_hash",
                    "content",
                    "blob_name",
                    "metadata",
                ],
            })
            .await?;
        let mut hits = Vec::with_capacity(rows.len());
        for row in rows {
            let score = row
                .get("distance")
                .or_else(|| row.get("score"))
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            if score < vector_threshold {
                continue;
            }
            let meta = json_field(&row, "metadata");
            let blob_name = str_field(&row, "blob_name");
            let line = |k: &str| meta.get(k).and_then(Value::as_u64).unwrap_or(1) as u32;
            hits.push(SearchHit {
                path: meta
                    .get("path")
                    .and_then(Value::as_str)
                    .map_or_else(|| blob_name.clone(), str::to_owned),
                blob_name,
                content: str_field(&row, "content"),
                score,
                content_hash: str_field(&row, "content_hash"),
                start_line: line("start_line"),
                end_line: line("end_line"),
            });
        }
        Ok(hits)
    }

    /// Milvus REST 的 search 一次只接受一条查询向量：并发发出，结果顺序与 `queries` 一致，任一失败即整体失败。
    async fn search_batch(
        &self,
        queries: &[(String, Vec<f32>)],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
        vector_threshold: f64,
    ) -> OceResult<Vec<Vec<SearchHit>>> {
        futures::future::try_join_all(
            queries
                .iter()
                .map(|(q, v)| self.search(q, v, allowed_blob_names, top_k, vector_threshold)),
        )
        .await
    }
}

#[async_trait]
impl VectorIndex for MilvusRestStore {
    async fn upsert(&self, items: &[VectorItem]) -> OceResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        self.ensure_collections().await?;
        for batch in items.chunks(UPSERT_BATCH) {
            let data: Vec<Value> = batch
                .iter()
                .map(|it| {
                    let (content, truncated) = fit_field(&it.content, MAX_CONTENT_BYTES);
                    let mut metadata = json!({
                        "path": it.path, "start_line": it.start_line, "end_line": it.end_line,
                    });
                    if truncated {
                        metadata["content_truncated"] = Value::Bool(true);
                        metadata["content_bytes"] = json!(it.content.len());
                    }
                    json!({
                        "chunk_id": it.chunk_id,
                        "content_hash": it.content_hash,
                        "content": content,
                        "blob_name": it.blob_name,
                        "metadata": metadata,
                        "dense_vector": it.dense_vector,
                    })
                })
                .collect();
            self.call(
                "/v2/vectordb/entities/upsert",
                json!({"collectionName": self.settings.collection_name, "data": data}),
            )
            .await?;
        }
        Ok(())
    }

    async fn delete(&self, blob_names: &[String]) -> OceResult<()> {
        self.delete_by_blobs(&self.settings.collection_name, blob_names)
            .await
    }

    async fn stats(&self) -> OceResult<VectorStoreStat> {
        let mut collections = Vec::new();
        let mut error = None;
        for name in [
            &self.settings.collection_name,
            &self.settings.path_collection_name,
        ] {
            // 只读统计：单个集合失败只记录，不让报表旁路抛错。
            match self.row_count(name).await {
                Ok(Some(rows)) => collections.push(VectorCollectionStat {
                    name: name.clone(),
                    rows,
                    est_bytes: rows * (self.settings.dense_dim as i64 * 4),
                }),
                Ok(None) => {}
                Err(e) => error = Some(e.to_string()),
            }
        }
        Ok(VectorStoreStat {
            mode: "remote".to_owned(),
            collections,
            file_bytes: 0,
            error,
        })
    }
}

#[async_trait]
impl PathSearchStore for MilvusRestStore {
    async fn search_paths(
        &self,
        query_vector: &[f32],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
    ) -> OceResult<Vec<PathSearchResult>> {
        let ef = 64u32.max((top_k * 2).min(u32::MAX as usize) as u32);
        let rows = self
            .search_raw(SearchRequest {
                collection: &self.settings.path_collection_name,
                anns_field: "path_vector",
                vector: query_vector,
                allowed: allowed_blob_names,
                top_k,
                ef,
                output_fields: &["blob_name", "path"],
            })
            .await?;
        Ok(rows
            .iter()
            .map(|r| PathSearchResult {
                path: str_field(r, "path"),
                blob_name: str_field(r, "blob_name"),
                score: r
                    .get("distance")
                    .or_else(|| r.get("score"))
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0),
            })
            .collect())
    }

    async fn insert(&self, path_docs: &[PathDoc]) -> OceResult<usize> {
        if path_docs.is_empty() {
            return Ok(0);
        }
        self.ensure_collections().await?;
        for batch in path_docs.chunks(UPSERT_BATCH) {
            let data: Vec<Value> = batch
                .iter()
                .map(|d| {
                    json!({
                        "path_id": d.path_id,
                        "blob_name": d.blob_name,
                        "path": fit_field(&d.path, MAX_PATH_BYTES).0,
                        "path_document": fit_field(&d.path_document, MAX_PATH_DOCUMENT_BYTES).0,
                        "path_vector": d.path_vector,
                    })
                })
                .collect();
            self.call(
                "/v2/vectordb/entities/upsert",
                json!({"collectionName": self.settings.path_collection_name, "data": data}),
            )
            .await?;
        }
        Ok(path_docs.len())
    }

    async fn delete_by_blob_names(&self, blob_names: &[String]) -> OceResult<()> {
        self.delete_by_blobs(&self.settings.path_collection_name, blob_names)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::State;
    use axum::http::HeaderMap;
    use axum::routing::post;
    use axum::{Json, Router};
    use std::sync::{Arc, Mutex};

    type Log = Arc<Mutex<Vec<(String, Option<String>, Value)>>>;

    #[derive(Clone)]
    struct Mock {
        log: Log,
        has: bool,
    }

    async fn handle(
        State(m): State<Mock>,
        uri: axum::http::Uri,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> Json<Value> {
        let path = uri.path().to_owned();
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        m.log.lock().unwrap().push((path.clone(), auth, body));
        let data = match path.as_str() {
            "/v2/vectordb/collections/has" => json!({"has": m.has}),
            "/v2/vectordb/collections/get_stats" => json!({"rowCount": "7"}),
            "/v2/vectordb/entities/search" => json!([
                {"distance": 0.9, "chunk_id": "c1", "content_hash": "h1", "content": "hello",
                 "blob_name": "a".repeat(64),
                 "metadata": "{\"path\":\"src/a.rs\",\"start_line\":4,\"end_line\":8}"},
                {"distance": 0.05, "chunk_id": "c2", "content_hash": "h2", "content": "low",
                 "blob_name": "b".repeat(64), "metadata": {"path": "x", "start_line": 1, "end_line": 1}},
            ]),
            _ => json!({}),
        };
        Json(json!({"code": 0, "data": data}))
    }

    async fn start(has: bool) -> (MilvusRestStore, Log) {
        let log: Log = Arc::default();
        let app = Router::new().fallback(post(handle)).with_state(Mock {
            log: log.clone(),
            has,
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let settings = MilvusSettings {
            endpoint: format!("http://{addr}"),
            token: Some("tok".into()),
            dense_dim: 4,
            ..Default::default()
        };
        (MilvusRestStore::new(&settings).unwrap(), log)
    }

    fn paths(log: &Log) -> Vec<String> {
        log.lock().unwrap().iter().map(|r| r.0.clone()).collect()
    }

    #[tokio::test]
    async fn ensure_creates_collections_indexes_and_loads() {
        let (s, log) = start(false).await;
        s.ensure_collections().await.unwrap();
        let p = paths(&log);
        assert_eq!(
            p.iter()
                .filter(|x| x.ends_with("collections/create"))
                .count(),
            2
        );
        assert_eq!(
            p.iter().filter(|x| x.ends_with("indexes/create")).count(),
            2
        );
        assert_eq!(
            p.iter().filter(|x| x.ends_with("collections/load")).count(),
            2
        );
        let l = log.lock().unwrap();
        assert_eq!(l[0].1.as_deref(), Some("Bearer tok"));
        let create = l
            .iter()
            .find(|r| r.0.ends_with("collections/create"))
            .unwrap();
        assert_eq!(create.2["collectionName"], "oce_chunks");
        let fields = create.2["schema"]["fields"].as_array().unwrap();
        assert_eq!(fields.len(), 6);
        assert_eq!(fields[5]["elementTypeParams"]["dim"], "4");
        let idx = l.iter().find(|r| r.0.ends_with("indexes/create")).unwrap();
        assert_eq!(idx.2["indexParams"][0]["metricType"], "COSINE");
        assert_eq!(idx.2["indexParams"][0]["params"]["M"], 32);
    }

    #[tokio::test]
    async fn existing_collection_only_loads() {
        let (s, log) = start(true).await;
        s.ensure_collections().await.unwrap();
        assert!(!paths(&log).iter().any(|x| x.ends_with("create")));
    }

    #[tokio::test]
    async fn search_builds_filter_and_parses_hits() {
        let (s, log) = start(true).await;
        let blob = "a".repeat(64);
        let hits = s
            .search(
                "q",
                &[1.0, 0.0, 0.0, 0.0],
                Some(std::slice::from_ref(&blob)),
                10,
                0.1,
            )
            .await
            .unwrap();
        assert_eq!(hits.len(), 1, "低于阈值的命中应被过滤");
        assert_eq!(hits[0].path, "src/a.rs");
        assert_eq!((hits[0].start_line, hits[0].end_line), (4, 8));
        let l = log.lock().unwrap();
        let req = &l
            .iter()
            .find(|r| r.0.ends_with("entities/search"))
            .unwrap()
            .2;
        assert_eq!(req["filter"], "blob_name in {blob_names}");
        assert_eq!(req["exprParams"]["blob_names"], json!([blob]));
        assert_eq!(req["limit"], 10);
        assert_eq!(req["searchParams"]["params"]["ef"], 512);
        assert_eq!(req["annsField"], "dense_vector");
    }

    #[tokio::test]
    async fn empty_scope_sends_no_request_and_bad_blob_rejected() {
        let (s, log) = start(true).await;
        assert!(
            s.search("q", &[1.0; 4], Some(&[]), 5, 0.0)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            s.search_paths(&[1.0; 4], Some(&[]), 5)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(log.lock().unwrap().is_empty());
        let evil = vec!["x\"] or 1==1 or blob_name in [\"".to_owned()];
        assert!(s.search("q", &[1.0; 4], Some(&evil), 5, 0.0).await.is_err());
        assert!(s.delete(&evil).await.is_err());
    }

    #[tokio::test]
    async fn upsert_truncates_content_on_char_boundary() {
        let (s, log) = start(true).await;
        let content = "汉".repeat(30_000); // 90000 字节
        s.upsert(&[VectorItem {
            chunk_id: "c".into(),
            content_hash: "h".into(),
            content: content.clone(),
            blob_name: "a".repeat(64),
            path: "p".into(),
            start_line: 1,
            end_line: 2,
            dense_vector: vec![0.0; 4],
        }])
        .await
        .unwrap();
        let l = log.lock().unwrap();
        let req = &l
            .iter()
            .find(|r| r.0.ends_with("entities/upsert"))
            .unwrap()
            .2;
        let sent = req["data"][0]["content"].as_str().unwrap();
        assert!(sent.len() <= MAX_CONTENT_BYTES && sent.len() > MAX_CONTENT_BYTES - 3);
        assert_eq!(req["data"][0]["metadata"]["content_truncated"], true);
        assert_eq!(req["data"][0]["metadata"]["content_bytes"], content.len());
    }

    #[tokio::test]
    async fn delete_is_batched_and_stats_parse() {
        let (s, log) = start(true).await;
        let blobs: Vec<String> = (0..2500).map(|i| format!("{i:064x}")).collect();
        s.delete(&blobs).await.unwrap();
        let n = paths(&log)
            .iter()
            .filter(|x| x.ends_with("entities/delete"))
            .count();
        assert_eq!(n, 3);
        let st = s.stats().await.unwrap();
        assert_eq!(st.mode, "remote");
        assert_eq!(st.collections.len(), 2);
        assert_eq!(st.collections[0].rows, 7);
    }

    #[test]
    fn fit_field_boundaries() {
        assert_eq!(fit_field("abc", 10), ("abc", false));
        assert_eq!(fit_field("汉字", 4), ("汉", true));
    }
}
