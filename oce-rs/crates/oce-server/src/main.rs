//! `oce` 二进制入口：只做参数解析，逻辑在 `oce_server::cli`。

use std::process::ExitCode;

use clap::Parser;
use oce_server::cli::{Cli, run};

#[tokio::main]
async fn main() -> ExitCode {
    // 用法错误由 clap 以退出码 2 结束进程（与 argparse 一致）。
    let cli = Cli::parse();
    ExitCode::from(run(cli).await)
}
