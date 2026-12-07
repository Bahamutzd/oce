//! 日志初始化（对应 Python `shared/logging.configure_logging`）：stderr 常开，按配置同时写滚动文件。

use std::path::{Path, PathBuf};

use oce_config::settings::LogSettings;
use tracing_appender::non_blocking::WorkerGuard;
use tracing_appender::rolling::{Builder, Rotation};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer, fmt};

/// `-v` 次数 → 日志级别；默认 WARNING 避免检索管线 info 日志刷屏。
pub fn level_for_verbosity(verbose: u8) -> &'static str {
    match verbose {
        0 => "warn",
        1 => "info",
        _ => "debug",
    }
}

const OCE_TARGETS: [&str; 14] = [
    "oce_server",
    "oce_app",
    "oce_core",
    "oce_config",
    "oce_db",
    "oce_credentials",
    "oce_chunk",
    "oce_intent",
    "oce_retrieval",
    "oce_store",
    "oce_vector",
    "oce_providers",
    "oce_queue",
    "oce_metrics",
];

/// 只把 `-v` 级别应用到 OCE 自己的 crate，第三方库（hyper/sqlx）保持 warn，避免 -vv 时噪声压过业务日志。
fn build_filter(level: &str) -> EnvFilter {
    if let Ok(filter) = EnvFilter::try_from_default_env() {
        return filter;
    }
    let mut directives = String::from("warn");
    for target in OCE_TARGETS {
        directives.push_str(&format!(",{target}={level}"));
    }
    EnvFilter::new(directives)
}

/// 解析 `retention`："30 days" / "10 files" 都按保留份数处理（按天滚动时二者等价）。
fn parse_retention(retention: &str) -> Option<usize> {
    retention.split_whitespace().next()?.parse().ok()
}

fn resolve_log_path(settings: &LogSettings, data_dir: Option<&Path>) -> PathBuf {
    match (&settings.file_path, data_dir) {
        (Some(path), _) => PathBuf::from(path),
        (None, Some(dir)) => dir.join("logs").join("oce.log"),
        (None, None) => PathBuf::from("logs/oce.log"),
    }
}

/// 返回的 guard 必须持有到进程退出，否则文件缓冲不会 flush。
pub fn init_logging(
    settings: &LogSettings,
    verbose: u8,
    data_dir: Option<&Path>,
) -> Option<WorkerGuard> {
    let level = level_for_verbosity(verbose);
    let stderr_layer = fmt::layer().with_writer(std::io::stderr).boxed();

    let mut guard = None;
    let mut file_layer = None;
    if settings.file_enabled {
        let path = resolve_log_path(settings, data_dir);
        let dir = path.parent().map(Path::to_path_buf).unwrap_or_default();
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "oce.log".into());
        let mut builder = Builder::new()
            .rotation(Rotation::DAILY)
            .filename_prefix(name);
        if let Some(max) = parse_retention(&settings.retention) {
            builder = builder.max_log_files(max);
        }
        // 日志目录不可写时降级为仅 stderr，不能因此阻止服务启动。
        match std::fs::create_dir_all(&dir)
            .map_err(|e| e.to_string())
            .and_then(|()| builder.build(&dir).map_err(|e| e.to_string()))
        {
            Ok(appender) => {
                let (writer, worker_guard) = tracing_appender::non_blocking(appender);
                guard = Some(worker_guard);
                let layer = fmt::layer().with_writer(writer).with_ansi(false);
                file_layer = Some(if settings.format_json {
                    layer.json().boxed()
                } else {
                    layer.boxed()
                });
            }
            Err(err) => eprintln!("cannot open log file under {}: {err}", dir.display()),
        }
    }

    // 已有全局 subscriber 时（如测试）静默保留原有配置。
    let _ = tracing_subscriber::registry()
        .with(build_filter(level))
        .with(stderr_layer)
        .with(file_layer)
        .try_init();
    guard
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verbosity_maps_to_levels() {
        assert_eq!(level_for_verbosity(0), "warn");
        assert_eq!(level_for_verbosity(1), "info");
        assert_eq!(level_for_verbosity(2), "debug");
        assert_eq!(level_for_verbosity(9), "debug");
    }

    #[test]
    fn retention_parses_leading_number() {
        assert_eq!(parse_retention("30 days"), Some(30));
        assert_eq!(parse_retention("10 files"), Some(10));
        assert_eq!(parse_retention("forever"), None);
    }

    #[test]
    fn log_path_defaults_under_data_dir() {
        let settings = LogSettings::default();
        let path = resolve_log_path(&settings, Some(Path::new("/d")));
        assert_eq!(path, Path::new("/d/logs/oce.log"));
    }
}
