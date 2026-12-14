//! Milvus REST v2 实现（服务模式）。对应 Python `milvus3/{client,schema,search_store,path_index}.py`。

use std::time::Duration;

use async_trait::async_trait;
use oce_config::MilvusSettings;
use oce_core::ports::{PathDoc, PathSearchStore, SearchStore, VectorIndex, VectorItem};
use oce_core::reports::{VectorCollectionStat, VectorStoreStat};
use oce_core::search::{PathSearchResult, SearchHit};
use oce_core::{OceError, OceResult};
use serde::Serialize;
use serde::ser::{SerializeSeq, Serializer};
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
fn blob_scope(blob_names: &[String]) -> OceResult<(&'static str, BlobScopeParams<'_>)> {
    let mut seen = std::collections::HashSet::with_capacity(blob_names.len());
    let mut names = Vec::with_capacity(blob_names.len());
    for b in blob_names {
        let b = validate_blob_name(b)?;
        if seen.insert(b) {
            names.push(b);
        }
    }
    Ok((
        "blob_name in {blob_names}",
        BlobScopeParams { blob_names: names },
    ))
}

/// `exprParams`：借用型，名字不再复制进 `Value`。
#[derive(Serialize)]
struct BlobScopeParams<'a> {
    blob_names: Vec<&'a str>,
}

/// 把 `f32` 向量按 `f64` 写进 JSON：与旧实现 `json!(Vec<f32>)`（先转 `Value::Number`，
/// 即 `f32 as f64`）逐字节一致，例如 0.1f32 写成 `0.10000000149011612`；
/// 直接序列化 `f32` 会得到最短表示 `0.1`，请求内容就变了。
struct F32AsF64<'a>(&'a [f32]);

impl Serialize for F32AsF64<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for v in self.0 {
            seq.serialize_element(&f64::from(*v))?;
        }
        seq.end()
    }
}

// 下面的请求体结构体字段按字母序声明：`json!` 的对象默认按键排序输出，
// 保持相同顺序才能让新旧请求体序列化后逐字节一致（测试里有对比）。

#[derive(Serialize)]
struct UpsertBody<'a, R: Serialize> {
    #[serde(rename = "collectionName")]
    collection_name: &'a str,
    data: Vec<R>,
}

#[derive(Serialize)]
struct ChunkMetadata<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    content_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_truncated: Option<bool>,
    end_line: u32,
    path: &'a str,
    start_line: u32,
}

#[derive(Serialize)]
struct ChunkRow<'a> {
    blob_name: &'a str,
    chunk_id: &'a str,
    content: &'a str,
    content_hash: &'a str,
    dense_vector: F32AsF64<'a>,
    metadata: ChunkMetadata<'a>,
}

#[derive(Serialize)]
struct PathRow<'a> {
    blob_name: &'a str,
    path: &'a str,
    path_document: &'a str,
    path_id: &'a str,
    path_vector: F32AsF64<'a>,
}

#[derive(Serialize)]
struct SearchParams<'a> {
    #[serde(rename = "metricType")]
    metric_type: &'a str,
    params: EfParams,
}

#[derive(Serialize)]
struct EfParams {
    ef: u32,
}

#[derive(Serialize)]
struct SearchBody<'a> {
    #[serde(rename = "annsField")]
    anns_field: &'a str,
    #[serde(rename = "collectionName")]
    collection_name: &'a str,
    data: [F32AsF64<'a>; 1],
    #[serde(rename = "exprParams", skip_serializing_if = "Option::is_none")]
    expr_params: Option<BlobScopeParams<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    filter: Option<&'static str>,
    limit: usize,
    #[serde(rename = "outputFields")]
    output_fields: &'a [&'a str],
    #[serde(rename = "searchParams")]
    search_params: SearchParams<'a>,
}

fn chunk_row(it: &VectorItem) -> ChunkRow<'_> {
    let (content, truncated) = fit_field(&it.content, MAX_CONTENT_BYTES);
    ChunkRow {
        blob_name: &it.blob_name,
        chunk_id: &it.chunk_id,
        content,
        content_hash: &it.content_hash,
        dense_vector: F32AsF64(&it.dense_vector),
        metadata: ChunkMetadata {
            content_bytes: truncated.then_some(it.content.len()),
            content_truncated: truncated.then_some(true),
            end_line: it.end_line,
            path: &it.path,
            start_line: it.start_line,
        },
    }
}

fn path_row(d: &PathDoc) -> PathRow<'_> {
    PathRow {
        blob_name: &d.blob_name,
        path: fit_field(&d.path, MAX_PATH_BYTES).0,
        path_document: fit_field(&d.path_document, MAX_PATH_DOCUMENT_BYTES).0,
        path_id: &d.path_id,
        path_vector: F32AsF64(&d.path_vector),
    }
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
            // 工作区开启了 reqwest 的 http2 特性（给模型 client 的 `OCE_HTTP2` 用）：这里显式只用 HTTP/1.1，
            // https 的 Milvus 端点保持原有的 ALPN 与协议，不随特性开启而改协商 h2。
            .http1_only()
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
    async fn call(&self, path: &str, body: impl Serialize) -> OceResult<Value> {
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
        let mut v: Value =
            serde_json::from_str(&text).map_err(|e| infra("解析 Milvus 响应失败", e))?;
        let code = v.get("code").and_then(Value::as_i64).unwrap_or(0);
        if code != 0 {
            let msg = v.get("message").and_then(Value::as_str).unwrap_or("");
            return Err(infra(&format!("Milvus {path} 返回 code={code}"), msg));
        }
        // 直接取走 data（可能是上千行的搜索结果），不再克隆一份。
        Ok(v.get_mut("data").map(Value::take).unwrap_or(Value::Null))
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
        let (filter, expr_params) = match allowed {
            Some(blobs) => {
                let (filter, params) = blob_scope(blobs)?;
                (Some(filter), Some(params))
            }
            None => (None, None),
        };
        let body = SearchBody {
            anns_field,
            collection_name: collection,
            data: [F32AsF64(vector)],
            expr_params,
            filter,
            limit: top_k,
            output_fields,
            search_params: SearchParams {
                metric_type: &self.settings.dense_metric_type,
                params: EfParams { ef },
            },
        };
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
            let body = UpsertBody {
                collection_name: &self.settings.collection_name,
                data: batch.iter().map(chunk_row).collect(),
            };
            self.call("/v2/vectordb/entities/upsert", body).await?;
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
                    // 向量在 Milvus 进程里，本进程不持有，没有内存分项。
                    memory: None,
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
            let body = UpsertBody {
                collection_name: &self.settings.path_collection_name,
                data: batch.iter().map(path_row).collect(),
            };
            self.call("/v2/vectordb/entities/upsert", body).await?;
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

    // ---- 请求体：借用型结构体必须与旧的 `json!` 构造逐字节一致 ----

    fn old_chunk_row(it: &VectorItem) -> Value {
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
    }

    fn item(content: String, vector: Vec<f32>) -> VectorItem {
        VectorItem {
            chunk_id: "c\"1".into(),
            content_hash: "h".into(),
            content,
            blob_name: "b".repeat(64),
            path: "src/\u{6c49}.rs".into(),
            start_line: 3,
            end_line: 9,
            dense_vector: vector,
        }
    }

    #[test]
    fn upsert_body_bytes_match_old_json_construction() {
        let vector = vec![
            0.1f32,
            -0.2,
            1e-7,
            3.4e38,
            16_777_217.0,
            0.0,
            -0.0,
            f32::NAN,
        ];
        let items = [
            item("short".into(), vector.clone()),
            item("\u{6c49}".repeat(30_000), vector.clone()), // 触发截断
        ];
        let old = json!({
            "collectionName": "coll",
            "data": items.iter().map(old_chunk_row).collect::<Vec<_>>(),
        });
        let new = UpsertBody {
            collection_name: "coll",
            data: items.iter().map(chunk_row).collect(),
        };
        assert_eq!(
            serde_json::to_string(&new).unwrap(),
            serde_json::to_string(&old).unwrap()
        );
    }

    #[test]
    fn path_body_bytes_match_old_json_construction() {
        let doc = PathDoc {
            path_id: "p1".into(),
            blob_name: "b".repeat(64),
            path: "x".repeat(MAX_PATH_BYTES + 50),
            path_document: "\u{6c49}".repeat(900),
            path_vector: vec![0.3f32, 0.7, -1.5, 123_456.79],
        };
        let old = json!({"collectionName": "pc", "data": [json!({
            "path_id": doc.path_id,
            "blob_name": doc.blob_name,
            "path": fit_field(&doc.path, MAX_PATH_BYTES).0,
            "path_document": fit_field(&doc.path_document, MAX_PATH_DOCUMENT_BYTES).0,
            "path_vector": doc.path_vector,
        })]});
        let new = UpsertBody {
            collection_name: "pc",
            data: vec![path_row(&doc)],
        };
        assert_eq!(
            serde_json::to_string(&new).unwrap(),
            serde_json::to_string(&old).unwrap()
        );
    }

    #[tokio::test]
    async fn search_body_matches_old_construction_with_and_without_scope() {
        let (s, log) = start(true).await;
        let vector = [0.1f32, 0.25, -3.3, 1e-6];
        let blob = "a".repeat(64);
        let scope = vec![blob.clone(), blob.clone(), "b".repeat(64)];
        s.search("q", &vector, Some(&scope), 5, 0.0).await.unwrap();
        s.search("q", &vector, None, 5, 0.0).await.unwrap();
        let l = log.lock().unwrap();
        let bodies: Vec<&Value> = l
            .iter()
            .filter(|r| r.0.ends_with("entities/search"))
            .map(|r| &r.2)
            .collect();
        let ef = s.settings.hnsw_ef_search.max(10);
        let mut old = json!({
            "collectionName": s.settings.collection_name,
            "data": [vector],
            "annsField": "dense_vector",
            "limit": 5,
            "outputFields": ["chunk_id", "content_hash", "content", "blob_name", "metadata"],
            "searchParams": {
                "metricType": s.settings.dense_metric_type,
                "params": {"ef": ef},
            },
        });
        assert_eq!(bodies[1], &old);
        old["filter"] = Value::String("blob_name in {blob_names}".into());
        old["exprParams"] = json!({"blob_names": [blob, "b".repeat(64)]});
        assert_eq!(bodies[0], &old);
    }

    #[test]
    fn f32_vectors_keep_f64_widened_text() {
        // 旧实现经 `Value::Number(f32 as f64)`，文本是放宽后的 f64 表示。
        let v = [0.1f32];
        assert_eq!(
            serde_json::to_string(&F32AsF64(&v)).unwrap(),
            serde_json::to_string(&json!(v)).unwrap()
        );
        assert_eq!(
            serde_json::to_string(&F32AsF64(&v)).unwrap(),
            "[0.10000000149011612]"
        );
    }
}
