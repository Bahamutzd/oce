//! 对应 Python `cli.py`：`oce-client` 命令行。
//!
//! 命令、参数、`--json` 输出（键按字母序、Python `json.dumps` 的分隔符）、错误输出格式
//! （`oce-client: <消息>`，退出码 1）与 Python 版一致。Rust 版新增两个全局参数，同时也有同名环境变量：
//!
//! - `--upload-concurrency N`（`OCE_UPLOAD_CONCURRENCY`，默认 2）：同时在途的 batch-upload 请求数，1 即串行；
//! - `--http-timeout SECONDS`（`OCE_HTTP_TIMEOUT`，默认 300）：单个 HTTP 请求超时，也是上传后等待 blob 就绪的总时长上限。
//!
//! `skill path/install`：技能文件用 `include_str!` 内嵌在二进制里；`skill path` 会把它们写到用户缓存目录
//! （`$XDG_CACHE_HOME` 或 `~/.cache` 下的 `oce-client/skill-<版本>`）再打印该目录。

use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
use serde_json::{Value, json};

use crate::context::RetrievalScope;
use crate::error::{ClientError, ClientResult};
use crate::models::{FileStatus, WorkspaceSnapshot};
use crate::runtime::{ClientOverrides, ClientRuntime, ClientSettings, iter_runtime_patterns};
use crate::util::{as_posix, dump_json, expand_user, home_dir, resolve_path};

/// 随二进制内嵌的技能文件（相对技能目录的路径, 内容），与 Python 包里的 `skills/oce-client` 相同。
const SKILL_FILES: &[(&str, &str)] = &[
    ("SKILL.md", include_str!("../skill/SKILL.md")),
    (
        "agents/openai.yaml",
        include_str!("../skill/agents/openai.yaml"),
    ),
];

/// Synchronize a local workspace with OpenContextEngine.
#[derive(Debug, Parser)]
#[command(
    name = "oce-client",
    version = crate::LONG_VERSION,
    about = "Synchronize a local workspace with OpenContextEngine."
)]
pub struct Cli {
    /// workspace directory (default: OCE_WORKSPACE or .)
    #[arg(long, global = true)]
    pub root: Option<String>,
    /// OCE API URL (default: OCE_API_URL or http://127.0.0.1:8986)
    #[arg(long = "api-url", global = true)]
    pub api_url: Option<String>,
    /// SQLite state path (default: OCE_STATE_PATH or workspace/.oce-client)
    #[arg(long = "state-path", global = true)]
    pub state_path: Option<String>,
    /// runtime ignore pattern; can be repeated or comma-separated (OCE_IGNORE)
    #[arg(long = "ignore", value_name = "PATTERN", action = clap::ArgAction::Append, global = true)]
    pub ignore: Vec<String>,
    /// concurrent batch-upload requests (default: OCE_UPLOAD_CONCURRENCY or 2; 1 = serial)
    #[arg(long = "upload-concurrency", value_name = "N", global = true)]
    pub upload_concurrency: Option<usize>,
    /// HTTP request timeout in seconds (default: OCE_HTTP_TIMEOUT or 300)
    #[arg(long = "http-timeout", value_name = "SECONDS", global = true)]
    pub http_timeout: Option<f64>,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Args)]
pub struct JsonFlag {
    #[arg(long = "json")]
    pub as_json: bool,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum ScopeArg {
    Workspace,
    WorkingSet,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// reconcile and upload the workspace
    Sync(JsonFlag),
    /// show local inventory and checkpoint state
    Status(JsonFlag),
    /// retrieve formatted code context
    Retrieve {
        query: String,
        #[arg(long, value_enum, default_value = "workspace")]
        scope: ScopeArg,
        #[command(flatten)]
        json: JsonFlag,
    },
    /// stage explicit file content
    Observe {
        path: String,
        #[arg(long, allow_hyphen_values = true)]
        content: Option<String>,
        /// read content from a file
        #[arg(long = "file")]
        content_file: Option<String>,
        #[command(flatten)]
        json: JsonFlag,
    },
    /// stage a file deletion
    Remove {
        path: String,
        #[command(flatten)]
        json: JsonFlag,
    },
    /// watch the workspace and sync on changes
    Watch {
        #[arg(long = "debounce-ms", default_value_t = 300)]
        debounce_ms: u64,
    },
    /// locate or install the Codex skill
    Skill {
        #[command(subcommand)]
        command: SkillCommand,
    },
}

#[derive(Debug, Subcommand)]
pub enum SkillCommand {
    /// print the bundled skill path
    Path(JsonFlag),
    /// install the skill into Codex skills
    Install {
        /// installation directory
        #[arg(long)]
        target: Option<String>,
        /// replace an existing installation
        #[arg(long)]
        force: bool,
        #[command(flatten)]
        json: JsonFlag,
    },
}

fn dump(out: &mut dyn Write, value: &Value) -> ClientResult<()> {
    writeln!(out, "{}", dump_json(value))?;
    Ok(())
}

/// Python `_snapshot_payload`。
fn snapshot_payload(snapshot: &WorkspaceSnapshot) -> Value {
    let files: serde_json::Map<String, Value> = snapshot
        .files
        .iter()
        .map(|(path, record)| {
            (
                path.clone(),
                json!({
                    "blob_name": record.blob_name,
                    "committed_blob_name": record.committed_blob_name,
                    "status": record.status.as_str(),
                    "size": record.size,
                    "source": record.source,
                    "generation": record.generation,
                }),
            )
        })
        .collect();
    json!({
        "checkpoint_id": snapshot.checkpoint_id,
        "generation": snapshot.generation,
        "files": files,
    })
}

fn skill_cache_dir() -> PathBuf {
    let base = std::env::var_os("XDG_CACHE_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            if cfg!(windows) {
                std::env::var_os("LOCALAPPDATA").map(PathBuf::from)
            } else {
                home_dir().map(|home| home.join(".cache"))
            }
        })
        .unwrap_or_else(std::env::temp_dir);
    base.join("oce-client")
        .join(format!("skill-{}", crate::VERSION))
}

/// 把内嵌的技能文件落盘（内容相同则不重写），返回技能目录。
fn skill_source() -> ClientResult<PathBuf> {
    let directory = skill_cache_dir();
    write_skill_files(&directory)?;
    Ok(directory)
}

fn write_skill_files(directory: &Path) -> ClientResult<()> {
    for (relative, content) in SKILL_FILES {
        let path = directory.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let up_to_date = std::fs::read_to_string(&path).is_ok_and(|existing| existing == *content);
        if !up_to_date {
            std::fs::write(&path, content)?;
        }
    }
    Ok(())
}

fn codex_skill_target() -> PathBuf {
    let base = match std::env::var_os("CODEX_HOME").filter(|v| !v.is_empty()) {
        Some(value) => PathBuf::from(value),
        None => home_dir().unwrap_or_default().join(".codex"),
    };
    base.join("skills").join("oce-client")
}

fn run_skill(command: &SkillCommand, out: &mut dyn Write) -> ClientResult<i32> {
    let source = skill_source()?;
    match command {
        SkillCommand::Path(flag) => {
            let path = as_posix(&resolve_path(&source));
            if flag.as_json {
                dump(out, &json!({ "path": path }))?;
            } else {
                writeln!(out, "{path}")?;
            }
            Ok(0)
        }
        SkillCommand::Install {
            target,
            force,
            json: flag,
        } => {
            let target = match target {
                Some(text) => resolve_path(&expand_user(text)),
                None => resolve_path(&codex_skill_target()),
            };
            if target == resolve_path(&source) {
                return Err(ClientError::Value(
                    "skill target is already the bundled skill directory".into(),
                ));
            }
            if target.exists() && !force {
                return Err(ClientError::Value(format!(
                    "skill target already exists: {}; pass --force to replace it",
                    target.display()
                )));
            }
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)?;
            }
            write_skill_files(&target)?;
            if flag.as_json {
                dump(
                    out,
                    &json!({ "path": as_posix(&target), "status": "installed" }),
                )?;
            } else {
                writeln!(out, "installed skill at {}", target.display())?;
            }
            Ok(0)
        }
    }
}

fn settings_from(cli: &Cli) -> ClientResult<ClientSettings> {
    let http_timeout = match cli.http_timeout {
        None => None,
        Some(seconds) => {
            if seconds.is_nan() || seconds <= 0.0 {
                return Err(ClientError::Configuration(
                    "HTTP timeout must be greater than 0".into(),
                ));
            }
            Some(
                Duration::try_from_secs_f64(seconds)
                    .unwrap_or(Duration::from_secs(u32::MAX as u64)),
            )
        }
    };
    let require_api_key = matches!(
        cli.command,
        Command::Sync(_) | Command::Retrieve { .. } | Command::Watch { .. }
    );
    ClientSettings::from_environment(
        ClientOverrides {
            root: cli.root.as_ref().map(PathBuf::from),
            api_url: cli.api_url.clone(),
            api_key: None,
            state_path: cli.state_path.as_ref().map(PathBuf::from),
            runtime_patterns: if cli.ignore.is_empty() {
                None
            } else {
                Some(iter_runtime_patterns(cli.ignore.iter()))
            },
            upload_concurrency: cli.upload_concurrency,
            http_timeout,
        },
        require_api_key,
    )
}

/// Python 文本模式读取的「通用换行」：`\r\n` 与单独的 `\r` 都变成 `\n`。
fn universal_newlines(text: String) -> String {
    if text.contains('\r') {
        text.replace("\r\n", "\n").replace('\r', "\n")
    } else {
        text
    }
}

fn run(cli: &Cli, out: &mut dyn Write, err: &mut dyn Write) -> ClientResult<i32> {
    if let Command::Skill { command } = &cli.command {
        return run_skill(command, out);
    }
    let settings = settings_from(cli)?;
    let mut runtime = ClientRuntime::new(settings.clone());
    let context = runtime.context()?;
    match &cli.command {
        Command::Sync(flag) => {
            let result = context.sync()?;
            if flag.as_json {
                dump(
                    out,
                    &json!({
                        "uploaded_blob_names": result.uploaded_blob_names,
                        "checkpoint_id": result.checkpoint_id,
                        "added_blobs": result.added_blobs,
                        "deleted_blobs": result.deleted_blobs,
                    }),
                )?;
            } else {
                writeln!(
                    out,
                    "synced checkpoint={} uploaded={}",
                    result
                        .checkpoint_id
                        .as_deref()
                        .filter(|v| !v.is_empty())
                        .unwrap_or("-"),
                    result.uploaded_blob_names.len()
                )?;
            }
        }
        Command::Status(flag) => {
            let snapshot = context.snapshot()?;
            if flag.as_json {
                dump(out, &snapshot_payload(&snapshot))?;
            } else {
                let present = snapshot
                    .files
                    .values()
                    .filter(|record| record.status == FileStatus::Present)
                    .count();
                writeln!(out, "root={}", settings.root.display())?;
                writeln!(
                    out,
                    "checkpoint={} generation={} present={}",
                    snapshot
                        .checkpoint_id
                        .as_deref()
                        .filter(|v| !v.is_empty())
                        .unwrap_or("-"),
                    snapshot.generation,
                    present
                )?;
            }
        }
        Command::Retrieve {
            query,
            scope,
            json: flag,
        } => {
            let scope = match scope {
                ScopeArg::Workspace => RetrievalScope::Workspace,
                ScopeArg::WorkingSet => RetrievalScope::WorkingSet,
            };
            let result = context.retrieve(query, scope)?;
            if flag.as_json {
                dump(
                    out,
                    &json!({
                        "formatted_retrieval": result.formatted_retrieval,
                        "elapsed_ms": result.elapsed_ms,
                    }),
                )?;
            } else {
                writeln!(out, "{}", result.formatted_retrieval)?;
            }
        }
        Command::Observe {
            path,
            content,
            content_file,
            json: flag,
        } => {
            if content.is_some() && content_file.is_some() {
                return Err(ClientError::Value(
                    "use either --content or --file, not both".into(),
                ));
            }
            let text = if let Some(file) = content_file {
                let raw = std::fs::read(expand_user(file))?;
                universal_newlines(String::from_utf8(raw).map_err(|e| {
                    ClientError::Value(format!(
                        "'utf-8' codec can't decode file {file}: {}",
                        e.utf8_error()
                    ))
                })?)
            } else if let Some(text) = content {
                text.clone()
            } else {
                let mut buffer = Vec::new();
                std::io::stdin().read_to_end(&mut buffer)?;
                universal_newlines(String::from_utf8(buffer).map_err(|e| {
                    ClientError::Value(format!(
                        "'utf-8' codec can't decode stdin: {}",
                        e.utf8_error()
                    ))
                })?)
            };
            context.observe_file(path, &text)?;
            if flag.as_json {
                dump(out, &json!({ "path": path, "status": "present" }))?;
            } else {
                writeln!(out, "observed {path}")?;
            }
        }
        Command::Remove { path, json: flag } => {
            context.remove_file(path)?;
            if flag.as_json {
                dump(out, &json!({ "path": path, "status": "deleted" }))?;
            } else {
                writeln!(out, "removed {path}")?;
            }
        }
        Command::Watch { debounce_ms } => {
            let interrupted = Arc::new(AtomicBool::new(false));
            let flag = Arc::clone(&interrupted);
            // 重复安装处理器（同进程内多次调用 run，例如测试）会失败，忽略即可。
            let _ = ctrlc::set_handler(move || flag.store(true, Ordering::SeqCst));
            let handle = context.start_watching(*debounce_ms)?;
            writeln!(
                err,
                "watching {}; press Ctrl-C to stop",
                settings.root.display()
            )?;
            while !interrupted.load(Ordering::SeqCst) && !handle.is_finished() {
                std::thread::sleep(Duration::from_millis(100));
            }
            handle.stop();
            handle.join(Some(Duration::from_secs(2)));
        }
        // `Skill` 在函数开头已经处理（不需要工作区配置）。
        Command::Skill { .. } => {}
    }
    Ok(0)
}

/// Python `main(argv)`：解析参数、执行命令，返回退出码（0 成功，1 命令错误，2 用法错误）。
pub fn run_with_io<I, T>(argv: I, out: &mut dyn Write, err: &mut dyn Write) -> i32
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let cli = match Cli::try_parse_from(argv) {
        Ok(cli) => cli,
        Err(error) => {
            let rendered = error.render().to_string();
            let code = error.exit_code();
            let sink: &mut dyn Write = if error.use_stderr() { err } else { out };
            let _ = write!(sink, "{rendered}");
            return code;
        }
    };
    match run(&cli, out, err) {
        Ok(code) => code,
        Err(error) => {
            let _ = writeln!(err, "oce-client: {error}");
            1
        }
    }
}

/// 进程入口使用：读取真实的命令行参数与标准流。
pub fn main() -> i32 {
    let stdout = std::io::stdout();
    let stderr = std::io::stderr();
    let mut out = stdout.lock();
    let mut err = stderr.lock();
    let code = run_with_io(std::env::args_os(), &mut out, &mut err);
    let _ = out.flush();
    code
}
