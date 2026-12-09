//! `oce-client` 命令行入口（实现见 `oce_client::cli`）。

fn main() {
    std::process::exit(oce_client::cli::main());
}
