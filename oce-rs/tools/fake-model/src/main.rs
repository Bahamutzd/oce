use std::net::SocketAddr;

use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use clap::Parser;
use oce_fake_model::{
    ChatRequest, EmbeddingRequest, RerankRequest, chat_response, embeddings_response,
    rerank_response,
};
use serde_json::{Value, json};

#[derive(Parser)]
#[command(about = "确定性的 OpenAI 兼容模型服务替身")]
struct Args {
    /// 监听地址；默认与 OCE 的 EMBED_ENDPOINT / RERANK_ENDPOINT 默认值一致
    #[arg(long, default_value = "127.0.0.1:8994")]
    listen: SocketAddr,

    /// 请求未带 dimensions 时的向量维度（默认等于 MILVUS_DENSE_DIM 默认值）
    #[arg(long, default_value_t = 1024)]
    dimensions: usize,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let app = Router::new()
        .route("/health", get(|| async { Json(json!({"status": "ok"})) }))
        .route("/v1/embeddings", post(embeddings))
        .route("/v1/rerank", post(rerank))
        .route("/v1/chat/completions", post(chat))
        // 嵌入批次按 32 条 × 32000 字符组包，远超 axum 默认 2MB 时也要接得住。
        .layer(DefaultBodyLimit::disable())
        .with_state(args.dimensions);
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    eprintln!("oce-fake-model listening on http://{}", args.listen);
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
}

async fn embeddings(
    State(default_dim): State<usize>,
    Json(req): Json<EmbeddingRequest>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    embeddings_response(req, default_dim)
        .map(Json)
        .map_err(|message| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": {"message": message, "type": "invalid_request_error"}})),
            )
        })
}

async fn rerank(Json(req): Json<RerankRequest>) -> Json<Value> {
    Json(rerank_response(req))
}

async fn chat(Json(req): Json<ChatRequest>) -> Json<Value> {
    Json(chat_response(req))
}
