//! 监控旁路：sink、资源采样、清理（对应 Python `infrastructure/metrics/*`）。
//!
//! 监控是旁路：采集侧同步非阻塞、后台任务失败只记日志，任何情况下都不能影响主链路。

mod cleanup;
mod reader;
mod sampler;
mod sink;
mod writer;

pub use cleanup::MonitoringCleaner;
pub use reader::SqlReportsReader;
pub use sampler::ResourceSampler;
pub use sink::MetricsSinkService;
pub use writer::SqlMetricsWriter;

#[cfg(test)]
mod tests;
