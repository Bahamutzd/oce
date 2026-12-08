//! 测试用本地 mock HTTP 服务。

use std::net::SocketAddr;

use axum::Router;

/// 在随机端口启动 router，返回监听地址。
pub async fn spawn(router: Router) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    addr
}
