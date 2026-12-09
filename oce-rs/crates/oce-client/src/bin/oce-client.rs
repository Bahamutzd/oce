//! `oce-client` 命令行入口（实现见 `oce_client::cli`）。

fn main() {
    // 在创建任何线程（并行哈希、并发上传）之前限制 glibc arena 数量，见 `oce_alloc::limit_arenas`。
    oce_alloc::limit_arenas(oce_client::MALLOC_ARENA_MAX);
    std::process::exit(oce_client::cli::main());
}
