//! `oce` 命令行入口。参数、输出文案与退出码对齐 Python 版 `oce.cli`。

use clap::{ArgAction, Parser, Subcommand};

#[derive(Parser)]
#[command(name = "oce", version, about = "OpenContextEngine")]
struct Cli {
    /// 提高日志级别：-v 为 INFO，-vv 为 DEBUG（默认 WARNING）。只能放在子命令之前。
    #[arg(short, long, action = ArgAction::Count)]
    verbose: u8,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// 打印版本号（等价 oce --version）
    Version,
}

fn main() {
    let cli = Cli::parse();
    match cli.command {
        Command::Version => println!("oce {}", env!("CARGO_PKG_VERSION")),
    }
}
