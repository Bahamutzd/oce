//! `oce-client-mcp` stdio MCP server（逻辑在 `oce_client::mcp_server`）。

fn main() {
    std::process::exit(oce_client::mcp_server::main(std::env::args_os()));
}
