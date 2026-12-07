//! 日志初始化（对应 Python `shared/logging.configure_logging`）：stderr 常开，按配置同时写滚动文件。

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use oce_config::settings::LogSettings;
use tracing_appender::non_blocking::WorkerGuard;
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

/// `LOG_ROTATION`：大小（`100 MB`）或时间间隔（`1 day` / `12 hours` / `1 week`），对应 loguru。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RotationPolicy {
    Size(u64),
    Interval(Duration),
}

/// `LOG_RETENTION`：按份数（`10 files`、纯数字）或按时间（`30 days` / `2 weeks` / `1 month`）清理。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionPolicy {
    Files(usize),
    Age(Duration),
}

const DEFAULT_ROTATION_BYTES: u64 = 100 * 1024 * 1024;

fn split_number_unit(raw: &str) -> Option<(u64, String)> {
    let raw = raw.trim();
    let digits_end = raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len());
    let number: u64 = raw[..digits_end].parse().ok()?;
    Some((number, raw[digits_end..].trim().to_ascii_lowercase()))
}

fn unit_seconds(unit: &str) -> Option<u64> {
    Some(match unit {
        "s" | "sec" | "secs" | "second" | "seconds" => 1,
        "m" | "min" | "mins" | "minute" | "minutes" => 60,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3600,
        "d" | "day" | "days" => 86_400,
        "w" | "week" | "weeks" => 7 * 86_400,
        "month" | "months" => 30 * 86_400,
        "y" | "year" | "years" => 365 * 86_400,
        _ => return None,
    })
}

pub fn parse_rotation(raw: &str) -> Option<RotationPolicy> {
    let (number, unit) = split_number_unit(raw)?;
    if number == 0 {
        return None;
    }
    let bytes = match unit.as_str() {
        "b" => Some(1u64),
        "kb" | "kib" => Some(1024),
        "mb" | "mib" => Some(1024 * 1024),
        "gb" | "gib" => Some(1024 * 1024 * 1024),
        _ => None,
    };
    if let Some(unit_bytes) = bytes {
        return Some(RotationPolicy::Size(number.saturating_mul(unit_bytes)));
    }
    unit_seconds(&unit)
        .map(|secs| RotationPolicy::Interval(Duration::from_secs(number.saturating_mul(secs))))
}

pub fn parse_retention(raw: &str) -> Option<RetentionPolicy> {
    let (number, unit) = split_number_unit(raw)?;
    // 纯数字与 loguru 的 int 一致，按份数处理。
    if unit.is_empty() || unit == "file" || unit == "files" {
        return usize::try_from(number).ok().map(RetentionPolicy::Files);
    }
    unit_seconds(&unit)
        .map(|secs| RetentionPolicy::Age(Duration::from_secs(number.saturating_mul(secs))))
}

/// 自写的滚动文件 writer：按大小或时间间隔轮转，轮转后按保留策略清理旧文件。
///
/// 活动文件名固定为配置路径（`oce.log`），轮转时改名为 `oce.<时间戳>.log`；
/// 由 `tracing_appender::non_blocking` 包装后在后台线程里写，不阻塞业务线程。
pub struct RollingFileWriter {
    path: PathBuf,
    rotation: RotationPolicy,
    retention: Option<RetentionPolicy>,
    file: File,
    written: u64,
    opened_at: SystemTime,
    now: Box<dyn Fn() -> SystemTime + Send>,
}

impl RollingFileWriter {
    pub fn new(
        path: PathBuf,
        rotation: RotationPolicy,
        retention: Option<RetentionPolicy>,
    ) -> io::Result<Self> {
        Self::with_clock(path, rotation, retention, Box::new(SystemTime::now))
    }

    fn with_clock(
        path: PathBuf,
        rotation: RotationPolicy,
        retention: Option<RetentionPolicy>,
        now: Box<dyn Fn() -> SystemTime + Send>,
    ) -> io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let meta = file.metadata()?;
        let opened_at = meta
            .created()
            .or_else(|_| meta.modified())
            .unwrap_or_else(|_| now());
        Ok(Self {
            path,
            rotation,
            retention,
            file,
            written: meta.len(),
            opened_at,
            now,
        })
    }

    fn should_rotate(&self, incoming: usize) -> bool {
        match self.rotation {
            RotationPolicy::Size(max) => self.written > 0 && self.written + incoming as u64 > max,
            RotationPolicy::Interval(every) => (self.now)()
                .duration_since(self.opened_at)
                .is_ok_and(|elapsed| elapsed >= every),
        }
    }

    fn stem_and_ext(&self) -> (String, String) {
        let name = self
            .path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "oce.log".into());
        match name.rsplit_once('.') {
            Some((stem, ext)) if !stem.is_empty() => (stem.to_string(), format!(".{ext}")),
            _ => (name, String::new()),
        }
    }

    fn rotate(&mut self) -> io::Result<()> {
        self.file.flush()?;
        let (stem, ext) = self.stem_and_ext();
        let dir = self
            .path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_default();
        let stamp = chrono::DateTime::<chrono::Local>::from((self.now)())
            .format("%Y-%m-%d_%H-%M-%S")
            .to_string();
        let mut target = dir.join(format!("{stem}.{stamp}{ext}"));
        let mut counter = 1;
        while target.exists() {
            target = dir.join(format!("{stem}.{stamp}.{counter}{ext}"));
            counter += 1;
        }
        std::fs::rename(&self.path, &target)?;
        self.file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        self.written = 0;
        self.opened_at = (self.now)();
        self.apply_retention(&dir, &stem, &ext);
        Ok(())
    }

    /// 清理已轮转的旧文件（不含活动文件）；清理失败不影响写日志。
    fn apply_retention(&self, dir: &Path, stem: &str, ext: &str) {
        let Some(policy) = self.retention else { return };
        let prefix = format!("{stem}.");
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        let mut rotated: Vec<(SystemTime, PathBuf)> = entries
            .filter_map(Result::ok)
            .filter(|entry| {
                let name = entry.file_name().to_string_lossy().into_owned();
                name.starts_with(&prefix) && name.ends_with(ext) && entry.path() != self.path
            })
            .filter_map(|entry| {
                let modified = entry.metadata().ok()?.modified().ok()?;
                Some((modified, entry.path()))
            })
            .collect();
        // 最新的在前；同一时间戳按文件名倒序，保证确定性。
        rotated.sort_by(|a, b| b.cmp(a));
        let now = (self.now)();
        for (index, (modified, path)) in rotated.iter().enumerate() {
            let expired = match policy {
                RetentionPolicy::Files(keep) => index >= keep,
                RetentionPolicy::Age(max_age) => {
                    now.duration_since(*modified).is_ok_and(|age| age > max_age)
                }
            };
            if expired {
                let _ = std::fs::remove_file(path);
            }
        }
    }
}

impl Write for RollingFileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.should_rotate(buf.len()) {
            // 轮转失败（如权限）时继续写旧文件，日志不能丢也不能让线程崩。
            let _ = self.rotate();
        }
        let n = self.file.write(buf)?;
        self.written += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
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
        let rotation = parse_rotation(&settings.rotation).unwrap_or_else(|| {
            eprintln!(
                "invalid LOG_ROTATION {:?}, falling back to 100 MB",
                settings.rotation
            );
            RotationPolicy::Size(DEFAULT_ROTATION_BYTES)
        });
        let retention = parse_retention(&settings.retention);
        // 日志目录不可写时降级为仅 stderr，不能因此阻止服务启动。
        match std::fs::create_dir_all(&dir)
            .map_err(|e| e.to_string())
            .and_then(|()| {
                RollingFileWriter::new(path.clone(), rotation, retention).map_err(|e| e.to_string())
            }) {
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
    fn rotation_parses_size_and_interval() {
        assert_eq!(
            parse_rotation("100 MB"),
            Some(RotationPolicy::Size(100 * 1024 * 1024))
        );
        assert_eq!(parse_rotation("5kb"), Some(RotationPolicy::Size(5 * 1024)));
        assert_eq!(
            parse_rotation("1 day"),
            Some(RotationPolicy::Interval(Duration::from_secs(86_400)))
        );
        assert_eq!(
            parse_rotation("1 hour"),
            Some(RotationPolicy::Interval(Duration::from_secs(3600)))
        );
        assert_eq!(
            parse_rotation("1 week"),
            Some(RotationPolicy::Interval(Duration::from_secs(7 * 86_400)))
        );
        assert_eq!(parse_rotation("weekly"), None);
    }

    #[test]
    fn retention_parses_units() {
        let day = Duration::from_secs(86_400);
        assert_eq!(
            parse_retention("30 days"),
            Some(RetentionPolicy::Age(30 * day))
        );
        assert_eq!(
            parse_retention("1 week"),
            Some(RetentionPolicy::Age(7 * day))
        );
        assert_eq!(
            parse_retention("1 month"),
            Some(RetentionPolicy::Age(30 * day))
        );
        assert_eq!(
            parse_retention("24 hours"),
            Some(RetentionPolicy::Age(Duration::from_secs(86_400)))
        );
        assert_eq!(
            parse_retention("10 files"),
            Some(RetentionPolicy::Files(10))
        );
        assert_eq!(parse_retention("5"), Some(RetentionPolicy::Files(5)));
        assert_eq!(parse_retention("forever"), None);
    }

    fn rotated_names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n != "oce.log")
            .collect();
        names.sort();
        names
    }

    #[test]
    fn size_rotation_splits_files_and_keeps_n() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("oce.log");
        let mut writer = RollingFileWriter::new(
            path.clone(),
            RotationPolicy::Size(100),
            Some(RetentionPolicy::Files(2)),
        )
        .unwrap();
        for _ in 0..10 {
            writer.write_all(&[b'x'; 60]).unwrap();
        }
        writer.flush().unwrap();
        // 每行 60 字节、阈值 100：每个文件一行；只保留最近 2 个已轮转文件 + 活动文件。
        assert!(std::fs::metadata(&path).unwrap().len() <= 100);
        assert_eq!(rotated_names(dir.path()).len(), 2);
    }

    #[test]
    fn interval_rotation_and_age_retention() {
        use std::sync::{Arc, Mutex};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("oce.log");
        let base = SystemTime::now();
        let clock = Arc::new(Mutex::new(base));
        let clock_for_writer = clock.clone();
        let mut writer = RollingFileWriter::with_clock(
            path.clone(),
            RotationPolicy::Interval(Duration::from_secs(3600)),
            Some(RetentionPolicy::Age(Duration::from_secs(2 * 3600 + 60))),
            Box::new(move || *clock_for_writer.lock().unwrap()),
        )
        .unwrap();
        // 对齐文件的“创建时间”到注入时钟，避免依赖文件系统时间。
        writer.opened_at = base;
        writer.write_all(b"first\n").unwrap();
        assert!(rotated_names(dir.path()).is_empty());
        // 1 小时后写入触发轮转。
        *clock.lock().unwrap() = base + Duration::from_secs(3600);
        writer.write_all(b"second\n").unwrap();
        let rotated = rotated_names(dir.path());
        assert_eq!(rotated.len(), 1);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "second\n");
        // 把旧文件的 mtime 拨到 3 小时前，下一次轮转按时间清理。
        let old = dir.path().join(&rotated[0]);
        let f = File::options().write(true).open(&old).unwrap();
        f.set_modified(base - Duration::from_secs(3 * 3600))
            .unwrap();
        *clock.lock().unwrap() = base + Duration::from_secs(7200);
        writer.write_all(b"third\n").unwrap();
        let rotated = rotated_names(dir.path());
        assert_eq!(rotated.len(), 1, "{rotated:?}");
        assert!(!rotated.contains(&old.file_name().unwrap().to_string_lossy().into_owned()));
    }

    #[test]
    fn log_path_defaults_under_data_dir() {
        let settings = LogSettings::default();
        let path = resolve_log_path(&settings, Some(Path::new("/d")));
        assert_eq!(path, Path::new("/d/logs/oce.log"));
    }
}
