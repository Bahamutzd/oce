//! ACE 兼容数据面（对应 Python `api/router.py`）。错误映射集中在 `errors::ApiError`。

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use oce_app::api::BlobUpload;

use crate::AppState;
use crate::dto::{
    BatchUploadRequest, BatchUploadResponse, BlobStatusResponse, BlobsRequest,
    CheckpointBlobsResponse, CodebaseRetrievalRequest, CodebaseRetrievalResponse,
    FindMissingRequest, FindMissingResponse, non_empty,
};
use crate::errors::{ApiJson, ApiResult};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/find-missing", post(find_missing))
        .route("/batch-upload", post(batch_upload))
        .route("/agents/codebase-retrieval", post(codebase_retrieval))
        .route("/checkpoint-blobs", post(checkpoint_blobs))
        .route("/agents/blob-status", post(blob_status))
}

async fn find_missing(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<FindMissingRequest>,
) -> ApiResult<Json<FindMissingResponse>> {
    let result = state
        .retrieval
        .find_missing(request.mem_object_names)
        .await?;
    Ok(Json(FindMissingResponse {
        unknown_memory_names: result.unknown,
        nonindexed_blob_names: result.nonindexed,
    }))
}

async fn batch_upload(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<BatchUploadRequest>,
) -> ApiResult<Json<BatchUploadResponse>> {
    let blobs = request
        .blobs
        .into_iter()
        .map(|blob| BlobUpload {
            path: blob.path,
            content: blob.content,
        })
        .collect();
    let result = state
        .retrieval
        .batch_upload(blobs, non_empty(request.checkpoint_id))
        .await?;
    Ok(Json(BatchUploadResponse {
        blob_names: result.blob_names,
    }))
}

async fn codebase_retrieval(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<CodebaseRetrievalRequest>,
) -> ApiResult<Json<CodebaseRetrievalResponse>> {
    let payload = request.blobs;
    let result = state
        .retrieval
        .retrieve(
            &request.information_request,
            non_empty(payload.checkpoint_id),
            payload.added_blobs,
            payload.deleted_blobs,
        )
        .await?;
    Ok(Json(CodebaseRetrievalResponse {
        formatted_retrieval: result.formatted_retrieval,
        codebase_retrieval_elapsed_ms: result.elapsed_ms,
        codebase_retrieval_total_tokens: result.total_tokens,
    }))
}

async fn checkpoint_blobs(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<BlobsRequest>,
) -> ApiResult<Json<CheckpointBlobsResponse>> {
    let payload = request.blobs;
    let result = state
        .retrieval
        .checkpoint(
            non_empty(payload.checkpoint_id),
            payload.added_blobs,
            payload.deleted_blobs,
        )
        .await?;
    Ok(Json(CheckpointBlobsResponse {
        new_checkpoint_id: result.new_checkpoint_id,
    }))
}

async fn blob_status(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<BlobsRequest>,
) -> ApiResult<Json<BlobStatusResponse>> {
    let payload = request.blobs;
    let result = state
        .retrieval
        .blob_status(payload.added_blobs, non_empty(payload.checkpoint_id))
        .await?;
    Ok(Json(BlobStatusResponse {
        unknown_blob_names: result.unknown,
        nonindexed_blob_names: result.nonindexed,
        checkpoint_not_found: result.checkpoint_not_found,
    }))
}
