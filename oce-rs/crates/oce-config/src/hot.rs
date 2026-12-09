//! L0 检索参数热改（对应 Python `application/commands/reconfigure.py` 的校验与快照部分）。
//!
//! 这里只负责「校验 + 产出新的 Settings 快照」：纯函数、全有或全无，失败时不产生任何副作用。
//! 重建检索栈、重载 reranker、generation 计数与串行锁属于 app 装配层。

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};
use thiserror::Error;

use crate::loader::set_group_field;
use crate::settings::{LLMSettings, MilvusSettings, RerankSettings, RetrievalSettings, Settings};

/// 显式白名单：新增 settings 字段不会自动变成可热改，必须评审后手动加入。
pub const HOT_RETRIEVAL_FIELDS: &[&str] = &[
    "default_top_k",
    "vector_threshold",
    "final_select_k",
    "rrf_k",
    "confidence_floor",
    "per_query_top_k",
    "query_facet_weight",
    "path_boost_weight",
    "exact_max_scope_blobs",
    "exact_timeout_seconds",
    "query_decomposition_enabled",
    "query_max_queries",
    "query_min_facet_chars",
    "max_chunks_per_path",
    "max_context_chars",
    "overlap_threshold",
    "query_rewrite_enabled",
    "query_rewrite_model",
    "query_rewrite_num",
    "path_index_enabled",
    "intent_classification_enabled",
    "intent_provider_enabled",
    "intent_provider_base_url",
    "intent_provider_model",
    "intent_provider_timeout_seconds",
    "intent_provider_min_confidence",
    "intent_provider_cache_size",
];

/// 跨组开关：(flag 名, 目标组, 目标字段)。
pub const HOT_FLAG_FIELDS: &[(&str, &str, &str)] = &[
    ("rerank_enabled", "rerank", "enabled"),
    ("llm_rerank_enabled", "llm", "rerank_enabled"),
];

/// 仅 `hnsw_ef_search` 是查询期读取的热参数；hnsw_m 等是建库期参数，不可热改。
pub const HOT_MILVUS_FIELDS: &[&str] = &["hnsw_ef_search"];

/// endpoint/model/api_key 属凭据范畴（走 /admin/credentials），不在此。
pub const HOT_RERANK_FIELDS: &[&str] = &["top_n", "min_score", "min_keep"];

/// 热改请求非法：未知字段或越界。
#[derive(Debug, Clone, Error)]
#[error("{message}")]
pub struct HotConfigError {
    pub message: String,
    pub code: String,
    pub details: BTreeMap<String, Value>,
}

impl HotConfigError {
    fn new(message: impl Into<String>, code: &str, details: BTreeMap<String, Value>) -> Self {
        Self {
            message: message.into(),
            code: code.to_string(),
            details,
        }
    }

    fn unknown(group: &str, unknown: Vec<String>, allowed: Vec<String>) -> Self {
        let message = format!("unknown {group} field(s): {}", unknown.join(", "));
        let details = BTreeMap::from([
            ("group".to_string(), json!(group)),
            ("unknown".to_string(), json!(unknown)),
            ("allowed".to_string(), json!(allowed)),
        ]);
        Self::new(message, "HOT_CONFIG_UNKNOWN_FIELD", details)
    }

    fn out_of_range(group: &str, errors: Vec<Value>) -> Self {
        let details = BTreeMap::from([
            ("group".to_string(), json!(group)),
            ("errors".to_string(), Value::Array(errors)),
        ]);
        Self::new(
            format!("{group} patch failed validation"),
            "HOT_CONFIG_OUT_OF_RANGE",
            details,
        )
    }
}

impl From<HotConfigError> for oce_core::OceError {
    fn from(err: HotConfigError) -> Self {
        oce_core::OceError::Validation {
            message: err.message,
            code: err.code,
            details: err.details,
        }
    }
}

/// JSON 值转成与环境变量同口径的字符串，这样 "30"→30、"false"→false 与直接给数字走同一校验。
fn raw_of(value: &Value) -> Result<String, String> {
    match value {
        Value::String(s) => Ok(s.clone()),
        Value::Number(n) => Ok(n.to_string()),
        Value::Bool(b) => Ok(b.to_string()),
        _ => Err("Input should be a string, number or boolean".to_string()),
    }
}

fn err_item(field: &str, msg: &str) -> Value {
    json!({ "loc": [field], "msg": msg })
}

fn expect_object<'a>(
    patch: &'a Map<String, Value>,
    group: &str,
) -> Result<Option<&'a Map<String, Value>>, HotConfigError> {
    match patch.get(group) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(m)) => Ok(Some(m)),
        Some(_) => Err(HotConfigError::out_of_range(
            group,
            vec![json!({ "loc": [group], "msg": "Input should be a valid dictionary" })],
        )),
    }
}

fn check_keys(
    patch: &Map<String, Value>,
    allowed: &[&str],
    group: &str,
) -> Result<(), HotConfigError> {
    let mut unknown: Vec<String> = patch
        .keys()
        .filter(|k| !allowed.contains(&k.as_str()))
        .cloned()
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    unknown.sort();
    let mut allowed: Vec<String> = allowed.iter().map(|s| s.to_string()).collect();
    allowed.sort();
    Err(HotConfigError::unknown(group, unknown, allowed))
}

/// 把 `patch`（已通过白名单）逐字段套到 `target` 上；收集全部错误而非遇错即停，与 pydantic 一致。
fn apply_group<G: crate::loader::Group>(
    target: &mut G,
    patch: &Map<String, Value>,
    group: &str,
) -> Result<(), HotConfigError> {
    let mut errors = Vec::new();
    for (name, value) in patch {
        match raw_of(value) {
            Err(msg) => errors.push(err_item(name, &msg)),
            Ok(raw) => {
                if let Some(Err(msg)) = set_group_field(target, name, &raw) {
                    errors.push(err_item(name, &msg));
                }
            }
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(HotConfigError::out_of_range(group, errors))
    }
}

/// 校验并应用热改 patch，返回新的 Settings；任一组失败则整体失败（全有或全无）。
///
/// patch 结构：`{"retrieval":{...},"flags":{...},"milvus":{...},"rerank":{...}}`。
pub fn apply_hot_patch(
    live: &Settings,
    patch: &Map<String, Value>,
) -> Result<Settings, HotConfigError> {
    const GROUPS: [&str; 4] = ["retrieval", "flags", "milvus", "rerank"];
    check_keys(patch, &GROUPS, "patch")?;

    let retrieval_patch = expect_object(patch, "retrieval")?;
    let flags = expect_object(patch, "flags")?;
    let milvus_patch = expect_object(patch, "milvus")?;
    let rerank_patch = expect_object(patch, "rerank")?;

    // 先查全部 key：未知字段优先于范围错误，与 Python 的校验顺序一致。
    if let Some(p) = retrieval_patch {
        check_keys(p, HOT_RETRIEVAL_FIELDS, "retrieval")?;
    }
    if let Some(p) = milvus_patch {
        check_keys(p, HOT_MILVUS_FIELDS, "milvus")?;
    }
    if let Some(p) = rerank_patch {
        check_keys(p, HOT_RERANK_FIELDS, "rerank")?;
    }
    let flag_names: Vec<&str> = HOT_FLAG_FIELDS.iter().map(|f| f.0).collect();
    if let Some(p) = flags {
        check_keys(p, &flag_names, "flags")?;
    }

    let mut next = live.clone();
    if let Some(p) = retrieval_patch {
        apply_group::<RetrievalSettings>(&mut next.retrieval, p, "retrieval")?;
    }
    if let Some(p) = milvus_patch {
        apply_group::<MilvusSettings>(&mut next.milvus, p, "milvus")?;
    }
    if let Some(p) = rerank_patch {
        apply_group::<RerankSettings>(&mut next.rerank, p, "rerank")?;
    }
    if let Some(p) = flags {
        // 开关归入各自目标组的字段校验，但错误的 group 报 "flags"，loc 用开关名。
        let mut errors = Vec::new();
        for (name, value) in p {
            let Some(&(_, group, field)) = HOT_FLAG_FIELDS.iter().find(|f| f.0 == name) else {
                continue;
            };
            let result = raw_of(value).and_then(|raw| {
                match group {
                    "rerank" => set_group_field(&mut next.rerank, field, &raw),
                    _ => set_group_field::<LLMSettings>(&mut next.llm, field, &raw),
                }
                .unwrap_or(Ok(()))
            });
            if let Err(msg) = result {
                errors.push(err_item(name, &msg));
            }
        }
        if !errors.is_empty() {
            return Err(HotConfigError::out_of_range("flags", errors));
        }
    }
    Ok(next)
}

/// 当前生效的热参数快照（不含任何密钥）；GET 端点与 apply 返回值共用，二者不会漂移。
pub fn effective_snapshot(settings: &Settings) -> Value {
    let retrieval = serde_json::to_value(&settings.retrieval).unwrap_or(Value::Null);
    let mut retrieval_out = Map::new();
    let mut names: Vec<&str> = HOT_RETRIEVAL_FIELDS.to_vec();
    names.sort_unstable();
    for name in names {
        if let Some(v) = retrieval.get(name) {
            retrieval_out.insert(name.to_string(), v.clone());
        }
    }
    json!({
        "retrieval": Value::Object(retrieval_out),
        "flags": {
            "rerank_enabled": settings.rerank.enabled,
            "llm_rerank_enabled": settings.llm.rerank_enabled,
        },
        "milvus": { "hnsw_ef_search": settings.milvus.hnsw_ef_search },
        "rerank": {
            "min_score": settings.rerank.min_score,
            "top_n": settings.rerank.top_n,
            "min_keep": settings.rerank.min_keep,
        },
    })
}

#[cfg(test)]
fn retrieval_field_names() -> &'static [&'static str] {
    crate::loader::group_fields::<RetrievalSettings>()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn patch(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap()
    }

    #[test]
    fn whitelist_is_27_and_real_fields() {
        assert_eq!(HOT_RETRIEVAL_FIELDS.len(), 27);
        for f in HOT_RETRIEVAL_FIELDS {
            assert!(retrieval_field_names().contains(f), "{f}");
        }
    }

    #[test]
    fn coerces_strings_and_numbers() {
        let live = Settings::defaults();
        let next = apply_hot_patch(
            &live,
            &patch(json!({
                "retrieval": {"default_top_k": "50", "query_decomposition_enabled": "false", "rrf_k": 30, "path_boost_weight": "1.5"},
                "flags": {"rerank_enabled": "false", "llm_rerank_enabled": true},
                "milvus": {"hnsw_ef_search": "128"},
                "rerank": {"top_n": 5, "min_score": "0.2"},
            })),
        )
        .unwrap();
        assert_eq!(next.retrieval.default_top_k, 50);
        assert!(!next.retrieval.query_decomposition_enabled);
        assert_eq!(next.retrieval.rrf_k, 30);
        assert_eq!(next.retrieval.path_boost_weight, 1.5);
        assert!(!next.rerank.enabled);
        assert!(next.llm.rerank_enabled);
        assert_eq!(next.milvus.hnsw_ef_search, 128);
        assert_eq!(next.rerank.top_n, 5);
        assert_eq!(next.rerank.min_score, 0.2);
        // live 不被修改
        assert_eq!(live.retrieval.default_top_k, 30);
    }

    #[test]
    fn unknown_field_details() {
        let live = Settings::defaults();
        let err =
            apply_hot_patch(&live, &patch(json!({"retrieval": {"default_topkk": 5}}))).unwrap_err();
        assert_eq!(err.code, "HOT_CONFIG_UNKNOWN_FIELD");
        assert_eq!(err.details["group"], json!("retrieval"));
        assert_eq!(err.details["unknown"], json!(["default_topkk"]));
        assert_eq!(err.details["allowed"].as_array().unwrap().len(), 27);
        // hnsw_m 是建库期参数，不可热改
        let err = apply_hot_patch(&live, &patch(json!({"milvus": {"hnsw_m": 8}}))).unwrap_err();
        assert_eq!(err.code, "HOT_CONFIG_UNKNOWN_FIELD");
        let err = apply_hot_patch(&live, &patch(json!({"bogus": {}}))).unwrap_err();
        assert_eq!(err.code, "HOT_CONFIG_UNKNOWN_FIELD");
    }

    #[test]
    fn out_of_range_lists_errors() {
        let live = Settings::defaults();
        let err = apply_hot_patch(
            &live,
            &patch(json!({"retrieval": {"default_top_k": 999, "final_select_k": 0}})),
        )
        .unwrap_err();
        assert_eq!(err.code, "HOT_CONFIG_OUT_OF_RANGE");
        assert_eq!(err.details["group"], json!("retrieval"));
        let errors = err.details["errors"].as_array().unwrap();
        assert_eq!(errors.len(), 2);
        assert!(
            errors
                .iter()
                .all(|e| e["loc"].is_array() && e["msg"].is_string())
        );
        let oce: oce_core::OceError = err.into();
        assert_eq!(oce.code(), "HOT_CONFIG_OUT_OF_RANGE");
        assert!(matches!(oce, oce_core::OceError::Validation { .. }));
    }

    #[test]
    fn all_or_nothing() {
        let live = Settings::defaults();
        // retrieval 合法但 rerank 越界：整体失败，live 不变，且返回里没有半成品
        let res = apply_hot_patch(
            &live,
            &patch(json!({"retrieval": {"default_top_k": 50}, "rerank": {"top_n": 0}})),
        );
        assert_eq!(res.unwrap_err().details["group"], json!("rerank"));
        assert_eq!(live.retrieval.default_top_k, 30);
        let res = apply_hot_patch(&live, &patch(json!({"flags": {"rerank_enabled": "maybe"}})));
        assert_eq!(res.unwrap_err().details["group"], json!("flags"));
    }

    #[test]
    fn effective_snapshot_shape() {
        let snap = effective_snapshot(&Settings::defaults());
        let retrieval = snap["retrieval"].as_object().unwrap();
        assert_eq!(retrieval.len(), 27);
        let keys: Vec<&String> = retrieval.keys().collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
        assert!(retrieval["vector_threshold"].is_f64());
        assert_eq!(retrieval["default_top_k"], json!(30));
        assert_eq!(snap["flags"]["rerank_enabled"], json!(true));
        assert_eq!(snap["milvus"]["hnsw_ef_search"], json!(512));
        assert!(snap["rerank"]["min_score"].is_f64());
        assert!(!snap.to_string().contains("api_key"));
    }
}
