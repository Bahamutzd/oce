//! `oce-client-mcp` stdio MCP server（逻辑在 `oce_client::mcp_server`）。

fn main() {
    // 长驻进程：在创建 tokio 运行时与索引线程之前限制 glibc arena 数量，见 `oce_alloc::limit_arenas`。
    oce_alloc::limit_arenas(oce_client::MALLOC_ARENA_MAX);
    std::process::exit(oce_client::mcp_server::main(std::env::args_os()));
}
