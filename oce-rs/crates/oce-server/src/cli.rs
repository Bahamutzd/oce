//! `oce` 命令行（对应 Python `oce.cli`）：参数、输出文案与退出码与 Python 版一致。

use std::path::{Path, PathBuf};
use std::sync::Arc;

use clap::{ArgAction, Args, Parser, Subcommand};
use oce_app::Container;
use oce_config::{Settings, render_env_template_personal};

use crate::{AppState, build_router, logging};

#[derive(Parser)]
#[command(name = "oce", version = crate::LONG_VERSION, about = "OpenContextEngine CLI")]
pub struct Cli {
    /// 提高日志级别：-v 为 INFO，-vv 为 DEBUG（默认 WARNING）。只能放在子命令之前。
    #[arg(short, long, action = ArgAction::Count)]
    pub verbose: u8,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// 启动本地 OCE API
    Serve(ServeArgs),
    /// 在数据目录创建个人模式 .env
    Init(InitArgs),
    /// 打印版本号（等价 oce --version）
    Version,
    /// 回退旧版本（v0.3.1）前降级元数据库 schema；默认只预演，--apply 才执行（须先停服）
    Downgrade(DowngradeArgs),
}

#[derive(Args)]
pub struct ServeArgs {
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// 启动前加载指定 .env（最高优先级）
    #[arg(long)]
    pub env_file: Option<PathBuf>,
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,
    #[arg(long, default_value_t = 8986)]
    pub port: u16,
    /// 为兼容 Python 版参数而接受，Rust 版不支持热重载，直接忽略。
    #[arg(long)]
    pub reload: bool,
}

#[derive(Args)]
pub struct InitArgs {
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// 覆盖已存在的 .env
    #[arg(long)]
    pub force: bool,
}

#[derive(Args)]
pub struct DowngradeArgs {
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// 加载指定 .env（最高优先级，与 serve 相同）
    #[arg(long)]
    pub env_file: Option<PathBuf>,
    /// 真正执行（默认只预演、不改库）
    #[arg(long)]
    pub apply: bool,
}

/// 默认数据目录 `~/.oce/data`；`~` 开头的路径展开为家目录。
fn expand_data_dir(value: Option<&Path>) -> PathBuf {
    let home = || std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    match value {
        None => home()
            .map(|h| PathBuf::from(h).join(".oce").join("data"))
            .unwrap_or_else(|| PathBuf::from(".oce/data")),
        Some(path) => expand_tilde(path, home().map(PathBuf::from)),
    }
}

fn expand_tilde(path: &Path, home: Option<PathBuf>) -> PathBuf {
    match (path.strip_prefix("~"), home) {
        (Ok(rest), Some(home)) => home.join(rest),
        _ => path.to_path_buf(),
    }
}

/// 对应 Python `Path.resolve()`：目录已存在时取规范路径，否则退化为绝对路径。
fn resolve(path: &Path) -> PathBuf {
    std::fs::canonicalize(path)
        .or_else(|_| std::path::absolute(path))
        .unwrap_or_else(|_| path.to_path_buf())
}

/// 执行命令，返回进程退出码。
pub async fn run(cli: Cli) -> u8 {
    match cli.command {
        Command::Version => {
            println!("oce {}", crate::LONG_VERSION);
            0
        }
        Command::Init(args) => init(&args),
        Command::Serve(args) => serve(args, cli.verbose).await,
        Command::Downgrade(args) => downgrade(&args).await,
    }
}

fn fail(message: impl std::fmt::Display) -> u8 {
    eprintln!("{message}");
    1
}

fn init(args: &InitArgs) -> u8 {
    let data_dir = expand_data_dir(args.data_dir.as_deref());
    if let Err(err) = std::fs::create_dir_all(&data_dir) {
        return fail(format!("cannot create {}: {err}", data_dir.display()));
    }
    let data_dir = resolve(&data_dir);
    let target = data_dir.join(".env");
    if target.exists() && !args.force {
        return fail(format!(
            ".env already exists: {} (use --force to overwrite)",
            target.display()
        ));
    }
    if let Err(err) = std::fs::write(&target, render_env_template_personal()) {
        return fail(format!("cannot write {}: {err}", target.display()));
    }
    println!("Created {}", target.display());
    println!("Next: set EMBED_API_KEY (API_KEY is pre-filled), then run `oce serve`.");
    0
}

async fn serve(args: ServeArgs, verbose: u8) -> u8 {
    let data_dir = resolve(&expand_data_dir(args.data_dir.as_deref()));
    if let Err(err) = std::fs::create_dir_all(&data_dir) {
        return fail(format!("cannot create {}: {err}", data_dir.display()));
    }
    let env_file = args.env_file.as_deref().map(|p| {
        resolve(&expand_tilde(
            p,
            std::env::var_os("HOME").map(PathBuf::from),
        ))
    });
    if let Some(path) = &env_file {
        if !path.is_file() {
            return fail(format!("env file not found: {}", path.display()));
        }
    }

    let settings = match Settings::load_personal(&data_dir, env_file.as_deref()) {
        Ok(settings) => settings,
        Err(err) => return fail(err),
    };
    // guard 持有到函数返回，保证退出前文件日志已 flush。
    let _log_guard = logging::init_logging(&settings.log, verbose, Some(&data_dir));

    let container = match Container::build(settings, Some(data_dir.clone())).await {
        Ok(container) => Arc::new(container),
        Err(err) => return fail(err),
    };
    if let Err(err) = container.start().await {
        return fail(err);
    }
    // Linux glibc 下建索引后定期把空闲堆内存还给系统（其它平台为空操作）；任务随进程结束。
    let _trimmer = oce_alloc::spawn_trimmer(oce_alloc::trim_interval_from_env());
    // 构建容器时已把向量索引整库载入内存（加载线程的读缓冲、逐步扩容的表与哈希表、加载连接的页缓存都已释放），
    // 这些空闲块不会自己还给系统：请后台尽快整理一次。
    oce_alloc::request_trim();

    println!(
        "oce serving on http://{}:{} (data dir: {})",
        args.host,
        args.port,
        data_dir.display()
    );
    let result = serve_http(&container, &args.host, args.port).await;
    container.shutdown().await;
    match result {
        Ok(()) => 0,
        Err(err) => fail(err),
    }
}

/// `oce downgrade`：回退到旧二进制之前的检查与元数据库降级（流程见 README「回退到旧版本」）。
/// 配置的加载方式与 `serve` 相同，但不创建数据目录、不跑迁移；默认只打印将执行的语句。
/// 数据目录不存在时个人模式的元数据库文件也不存在，由降级检查拒绝（服务模式用 `--env-file` 指向 PostgreSQL，不需要数据目录）。
async fn downgrade(args: &DowngradeArgs) -> u8 {
    let data_dir = resolve(&expand_data_dir(args.data_dir.as_deref()));
    let env_file = args.env_file.as_deref().map(|p| {
        resolve(&expand_tilde(
            p,
            std::env::var_os("HOME").map(PathBuf::from),
        ))
    });
    if let Some(path) = &env_file {
        if !path.is_file() {
            return fail(format!("env file not found: {}", path.display()));
        }
    }
    let settings = match Settings::load_personal(&data_dir, env_file.as_deref()) {
        Ok(settings) => settings,
        Err(err) => return fail(err),
    };
    let outcome = match oce_app::downgrade::downgrade(&settings, args.apply).await {
        Ok(outcome) => outcome,
        Err(err) => return fail(err),
    };
    if let Some(file) = &outcome.vector_file {
        println!(
            "vector db: {} (content_state: {})",
            file.display(),
            outcome.vector_content_state.as_deref().unwrap_or("local")
        );
    }
    let db = &outcome.db;
    println!(
        "metadata db ({}): migration version {}",
        db.dialect,
        db.from_version
            .map_or_else(|| "none".to_owned(), |v| v.to_string())
    );
    if db.statements.is_empty() {
        println!("schema already matches v0.3.1 (migration 7); nothing to do");
    } else {
        let verb = if db.applied { "applied" } else { "would run" };
        for sql in &db.statements {
            println!("  {verb}: {sql}");
        }
    }
    if let Some(blocker) = &outcome.blocker {
        return fail(format!("cannot downgrade: {blocker}"));
    }
    if !args.apply && !db.statements.is_empty() {
        println!("dry run only; stop the service, back up the data dir, then rerun with --apply");
    } else if db.applied {
        println!("done; the v0.3.1 binary can now start on this data dir");
    }
    0
}

async fn serve_http(container: &Arc<Container>, host: &str, port: u16) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind((host, port)).await?;
    let router = build_router(AppState::from_container(container));
    // 收到停机信号先通知维护任务停下、中断向量库 VACUUM，再让 axum 排空在途请求：VACUUM 持写闸期间，
    // 等着写向量的上传请求要等它结束，先排空 HTTP 的话停机会被整个 VACUUM 拖住，超过服务管理器的宽限期。
    let signal = {
        let container = Arc::clone(container);
        async move {
            shutdown_signal().await;
            container.begin_shutdown();
        }
    };
    axum::serve(listener, router)
        .with_graceful_shutdown(signal)
        .await
}

/// Ctrl-C 或 SIGTERM 触发优雅关闭。
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tilde_expands_to_home() {
        let out = expand_tilde(Path::new("~/x/y"), Some(PathBuf::from("/home/u")));
        assert_eq!(out, Path::new("/home/u/x/y"));
        assert_eq!(
            expand_tilde(Path::new("/abs"), Some(PathBuf::from("/home/u"))),
            Path::new("/abs")
        );
    }

    #[test]
    fn downgrade_defaults_to_dry_run() {
        let cli = Cli::try_parse_from(["oce", "downgrade", "--data-dir", "/x"]).unwrap();
        let Command::Downgrade(args) = cli.command else {
            panic!("应解析为 downgrade");
        };
        assert!(!args.apply);
        assert_eq!(args.data_dir.as_deref(), Some(Path::new("/x")));
        let cli = Cli::try_parse_from(["oce", "downgrade", "--apply"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Downgrade(DowngradeArgs { apply: true, .. })
        ));
    }

    #[tokio::test]
    async fn downgrade_missing_data_dir_fails_without_creating_it() {
        let missing = std::env::temp_dir().join(format!("oce-cli-missing-{}", std::process::id()));
        let args = DowngradeArgs {
            data_dir: Some(missing.clone()),
            env_file: None,
            apply: true,
        };
        assert_eq!(downgrade(&args).await, 1);
        assert!(!missing.exists(), "不创建数据目录");
    }
}
