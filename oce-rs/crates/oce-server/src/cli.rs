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
}
