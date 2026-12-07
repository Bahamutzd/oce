//! 装配根（对应 Python `application/container.py`）。
//!
//! TODO(app agent)：按 `docs/rust-rewrite-plan.md` 装配全部依赖；当前为占位，签名已固定供 oce-server 使用。

use std::path::PathBuf;
use std::sync::Arc;

use oce_config::Settings;
use oce_core::metrics::{MetricsSink, NoopMetricsSink};
use oce_core::{OceError, OceResult};

use crate::api::{AdminApi, RetrievalApi};

/// 进程级容器：HTTP 层从这里取门面与监控 sink。
pub struct Container {
    pub settings: Settings,
    pub retrieval: Arc<dyn RetrievalApi>,
    pub admin: Arc<dyn AdminApi>,
    /// API 调用指标中间件写这里（监控关闭时是 Noop）。
    pub metrics: Arc<dyn MetricsSink>,
}

impl Container {
    /// 连接数据库并迁移、打开向量库、装配全部服务。`data_dir` 只在个人模式下提供（资源采样、存储报表用）。
    pub async fn build(settings: Settings, data_dir: Option<PathBuf>) -> OceResult<Self> {
        let _ = (settings, data_dir);
        Err(OceError::infra("Container::build not implemented yet"))
    }

    /// 启动后台任务：worker（若启用）、监控 flush、资源采样、清理。
    pub async fn start(&self) -> OceResult<()> {
        Ok(())
    }

    /// 优雅关闭：停 worker、最后 flush 监控、关闭连接池。
    pub async fn shutdown(&self) {}

    /// 测试/占位用：监控 sink 为 Noop。
    pub fn noop_metrics() -> Arc<dyn MetricsSink> {
        Arc::new(NoopMetricsSink)
    }
}
