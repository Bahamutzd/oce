//! 路由模块：数据面、运维面、公开元信息。

pub mod admin;
pub mod data;
pub mod meta;

use std::collections::HashMap;

use axum::extract::Query;
use axum::http::Uri;
use serde_json::Value;

use crate::errors::{ApiError, FieldError};

/// 原始查询参数；解析与默认值逻辑在各端点自行处理，以便给出 FastAPI 风格的 422。
pub struct QueryParams(HashMap<String, String>);

impl QueryParams {
    pub fn from_uri(uri: &Uri) -> Result<Self, ApiError> {
        let Query(map) = Query::<HashMap<String, String>>::try_from_uri(uri).map_err(|err| {
            ApiError::validation(FieldError::new(
                "value_error",
                vec!["query".into()],
                err.to_string(),
                Value::Null,
            ))
        })?;
        Ok(Self(map))
    }

    pub fn int(&self, name: &str, default: i64) -> Result<i64, ApiError> {
        match self.0.get(name) {
            None => Ok(default),
            // 与 pydantic 一致：接受无小数部分的浮点文本（`24.0`），非零小数部分仍 422。
            Some(raw) => crate::lenient::parse_int_str(raw).ok_or_else(|| {
                ApiError::validation(FieldError::new(
                    "int_parsing",
                    vec!["query".into(), name.into()],
                    "Input should be a valid integer, unable to parse string as an integer",
                    Value::String(raw.clone()),
                ))
            }),
        }
    }

    pub fn string(&self, name: &str, default: &str) -> String {
        self.0
            .get(name)
            .cloned()
            .unwrap_or_else(|| default.to_string())
    }
}
