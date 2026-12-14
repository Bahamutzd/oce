//! oce-app 集成测试：SQLite 临时文件库 + 嵌入式向量库 + 本地 axum 模型服务替身，全部真实运行。

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use oce_app::{
    AdminApi, BlobUpload, BuildOptions, Container, HotConfigGate, ResetMode, RetrievalApi,
    compute_blob_name,
};
use oce_config::Settings;
use oce_core::credentials::{CredentialCreate, CredentialPatch};
use oce_core::{OceError, ports::Queue};
use oce_fake_model::{
    ChatRequest, EmbeddingRequest, RerankRequest, chat_response, embeddings_response,
    rerank_response,
};
use oce_queue::InMemoryQueue;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const DIM: usize = 64;

// ---------------------------------------------------------------- 模型服务替身

#[derive(Clone)]
struct ModelState {
    fail_embeddings: Arc<AtomicBool>,
    embed_calls: Arc<AtomicUsize>,
}

async fn embeddings(
    State(state): State<ModelState>,
    Json(req): Json<EmbeddingRequest>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.embed_calls.fetch_add(1, Ordering::SeqCst);
    if state.fail_embeddings.load(Ordering::SeqCst) {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": {"message": "boom"}})),
        ));
    }
    embeddings_response(req, DIM).map(Json).map_err(|m| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": m}})),
        )
    })
}

struct FakeModel {
    base: String,
    state: ModelState,
}

async fn spawn_model() -> FakeModel {
    let state = ModelState {
        fail_embeddings: Arc::new(AtomicBool::new(false)),
        embed_calls: Arc::new(AtomicUsize::new(0)),
    };
    let app = Router::new()
        .route("/v1/embeddings", post(embeddings))
        .route(
            "/v1/rerank",
            post(|Json(req): Json<RerankRequest>| async move { Json(rerank_response(req)) }),
        )
        .route(
            "/v1/chat/completions",
            post(|Json(req): Json<ChatRequest>| async move { Json(chat_response(req)) }),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    FakeModel {
        base: format!("http://{addr}"),
        state,
    }
}

// ---------------------------------------------------------------- 装配辅助

fn settings_for(dir: &Path, model_base: &str) -> Settings {
    let mut s = Settings::defaults();
    s.database.url = format!("sqlite+aiosqlite:///{}", dir.join("oce.db").display());
    s.milvus.endpoint = dir.join("oce_vectors.db").to_string_lossy().into_owned();
    s.milvus.dense_dim = DIM;
    s.embedding.dimensions = DIM;
    s.embedding.endpoint = format!("{model_base}/v1/embeddings");
    s.embedding.api_key = Some("sk-test".into());
    s.rerank.endpoint = format!("{model_base}/v1/rerank");
    s.worker.enabled = false;
    s.monitoring.enabled = false;
    // 意图判定走纯规则，避免访问外部服务。
    s.retrieval.intent_provider_enabled = false;
    s.validate().unwrap();
    s
}

struct Env {
    _dir: tempfile::TempDir,
    model: FakeModel,
    container: Container,
}

impl Env {
    async fn new() -> Self {
        Self::with(|_| {}, BuildOptions::default()).await
    }

    async fn with(tweak: impl FnOnce(&mut Settings), options: BuildOptions) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let model = spawn_model().await;
        let mut settings = settings_for(dir.path(), &model.base);
        // 这些测试用 ttl_days=0 立即过期：关掉默认 6 小时的宽限，否则刚上传的 blob 都在宽限内。
        settings.gc.recent_grace_hours = 0;
        tweak(&mut settings);
        let container = Container::build_with(settings, Some(dir.path().to_path_buf()), options)
            .await
            .unwrap();
        Self {
            _dir: dir,
            model,
            container,
        }
    }

    fn api(&self) -> &Arc<dyn RetrievalApi> {
        &self.container.retrieval
    }

    fn admin(&self) -> &Arc<dyn AdminApi> {
        &self.container.admin
    }
}

fn repo() -> Vec<BlobUpload> {
    let files: [(&str, &str); 5] = [
        (
            "app/auth.py",
            "import hashlib\n\n\ndef authenticate_user(username, password):\n    \"\"\"Verify the password of a user against the stored hash.\"\"\"\n    digest = hashlib.sha256(password.encode()).hexdigest()\n    return lookup_hash(username) == digest\n\n\ndef lookup_hash(username):\n    return USERS.get(username)\n",
        ),
        (
            "app/billing.py",
            "class InvoiceCalculator:\n    def total_amount(self, items):\n        return sum(item.price * item.quantity for item in items)\n\n    def apply_discount(self, total, percent):\n        return total * (100 - percent) / 100\n",
        ),
        (
            "web/src/session.ts",
            "export function refreshSession(token: string): Promise<Session> {\n  return fetch('/api/session/refresh', { method: 'POST', body: token }).then(r => r.json());\n}\n\nexport class SessionStore {\n  private current?: Session;\n  save(session: Session) { this.current = session; }\n}\n",
        ),
        (
            "docs/deployment.md",
            "# Deployment guide\n\nRun the container with the docker compose file and configure the environment variables.\n\n## Rollback\n\nRedeploy the previous image tag to roll back a release.\n",
        ),
        (
            "README.md",
            "# Demo repository\n\nA tiny multi language sample.\n",
        ),
    ];
    files
        .iter()
        .map(|(path, content)| BlobUpload {
            path: (*path).to_owned(),
            content: (*content).to_owned(),
        })
        .collect()
}

fn sha256_hex(path: &str, content: &str) -> String {
    hex::encode(Sha256::digest(format!("{path}{content}").as_bytes()))
}

async fn wait_until<F, Fut>(what: &str, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..200 {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("等待超时: {what}");
}

// ---------------------------------------------------------------- 数据面

#[tokio::test]
async fn batch_upload_names_are_sha256_of_path_plus_content() {
    let env = Env::new().await;
    let blobs = repo();
    let result = env.api().batch_upload(blobs.clone(), None).await.unwrap();
    assert_eq!(result.blob_names.len(), blobs.len());
    for (name, blob) in result.blob_names.iter().zip(&blobs) {
        assert_eq!(name, &sha256_hex(&blob.path, &blob.content));
        assert_eq!(name, &compute_blob_name(&blob.path, &blob.content));
    }
}

#[tokio::test]
async fn uploaded_repo_is_indexed() {
    let env = Env::new().await;
    let names = env
        .api()
        .batch_upload(repo(), None)
        .await
        .unwrap()
        .blob_names;
    let missing = env.api().find_missing(names.clone()).await.unwrap();
    assert!(missing.unknown.is_empty(), "{:?}", missing.unknown);
    assert!(missing.nonindexed.is_empty(), "{:?}", missing.nonindexed);

    let unknown = "0".repeat(64);
    let mut probe = names.clone();
    probe.push(unknown.clone());
    let status = env.api().blob_status(probe, None).await.unwrap();
    assert_eq!(status.unknown, vec![unknown]);
    assert!(status.nonindexed.is_empty());
    assert!(!status.checkpoint_not_found);

    // 重复上传是幂等的（已 ready → touch）。
    let again = env.api().batch_upload(repo(), None).await.unwrap();
    assert_eq!(again.blob_names, names);
    let inventory = env.admin().index_inventory().await.unwrap();
    assert_eq!(inventory.blob_total, 5);
    assert!(inventory.chunk_total >= 5);
    assert!(inventory.symbol_total > 0, "符号应已写入");
}

#[tokio::test]
async fn retrieve_by_added_blobs_and_by_checkpoint() {
    let env = Env::new().await;
    let names = env
        .api()
        .batch_upload(repo(), None)
        .await
        .unwrap()
        .blob_names;

    let by_added = env
        .api()
        .retrieve(
            "authenticate_user password hash",
            None,
            names.clone(),
            vec![],
        )
        .await
        .unwrap();
    assert!(
        by_added.formatted_retrieval.contains("Path: app/auth.py"),
        "{}",
        by_added.formatted_retrieval
    );
    assert!(by_added.total_tokens > 0);

    let checkpoint = env
        .api()
        .checkpoint(None, names.clone(), vec![])
        .await
        .unwrap()
        .new_checkpoint_id;
    let by_checkpoint = env
        .api()
        .retrieve(
            "refreshSession token",
            Some(checkpoint.clone()),
            vec![],
            vec![],
        )
        .await
        .unwrap();
    assert!(
        by_checkpoint
            .formatted_retrieval
            .contains("Path: web/src/session.ts"),
        "{}",
        by_checkpoint.formatted_retrieval
    );
    assert!(by_checkpoint.total_tokens > 0);

    // deleted 只是本次检索的减法。
    let auth = names[0].clone();
    let without = env
        .api()
        .retrieve(
            "authenticate_user password hash",
            Some(checkpoint),
            vec![],
            vec![auth],
        )
        .await
        .unwrap();
    assert!(!without.formatted_retrieval.contains("Path: app/auth.py"));
}

#[tokio::test]
async fn retrieve_error_mapping() {
    let env = Env::new().await;
    let names = env
        .api()
        .batch_upload(repo(), None)
        .await
        .unwrap()
        .blob_names;

    // 没有 checkpoint 也没有 added：拒绝全库检索（deleted 不构成声明）。
    let err = env
        .api()
        .retrieve("anything", None, vec![], names.clone())
        .await
        .unwrap_err();
    assert!(matches!(err, OceError::ScopeRequired(_)), "{err:?}");

    let err = env
        .api()
        .retrieve("anything", Some("garbage".into()), vec![], vec![])
        .await
        .unwrap_err();
    assert!(
        matches!(err, OceError::InvalidCheckpointToken(_)),
        "{err:?}"
    );

    let ghost = format!("{}:3", uuid_like());
    let err = env
        .api()
        .retrieve("anything", Some(ghost.clone()), vec![], vec![])
        .await
        .unwrap_err();
    assert!(matches!(err, OceError::NeedsReset(_)), "{err:?}");

    let err = env
        .api()
        .checkpoint(Some(ghost.clone()), names.clone(), vec![])
        .await
        .unwrap_err();
    assert!(matches!(err, OceError::NeedsReset(_)), "{err:?}");
    let err = env
        .api()
        .checkpoint(Some("nope".into()), names, vec![])
        .await
        .unwrap_err();
    assert!(
        matches!(err, OceError::InvalidCheckpointToken(_)),
        "{err:?}"
    );

    // blob_status 对坏 checkpoint 不报错。
    for token in [ghost, "garbage".to_owned()] {
        let status = env.api().blob_status(vec![], Some(token)).await.unwrap();
        assert!(status.checkpoint_not_found);
    }
}

fn uuid_like() -> String {
    "0123456789abcdef0123456789abcdef".to_owned()
}

#[tokio::test]
async fn checkpoint_version_increments_and_upload_advances_chain() {
    let env = Env::new().await;
    let blobs = repo();
    let names = env
        .api()
        .batch_upload(blobs.clone(), None)
        .await
        .unwrap()
        .blob_names;
    let first = env
        .api()
        .checkpoint(None, names[..2].to_vec(), vec![])
        .await
        .unwrap()
        .new_checkpoint_id;
    assert!(first.ends_with(":1"), "{first}");
    let second = env
        .api()
        .checkpoint(Some(first.clone()), names[2..3].to_vec(), vec![])
        .await
        .unwrap()
        .new_checkpoint_id;
    assert!(second.ends_with(":2"), "{second}");
    assert_eq!(first.split(':').next(), second.split(':').next());

    // 带 checkpoint 上传：内容索引后直接推进链。
    let extra = BlobUpload {
        path: "extra.py".into(),
        content: "def extra_feature():\n    return 42\n".into(),
    };
    let upload = env
        .api()
        .batch_upload(vec![extra.clone()], Some(second))
        .await
        .unwrap();
    let status = env
        .api()
        .blob_status(upload.blob_names.clone(), None)
        .await
        .unwrap();
    assert!(status.unknown.is_empty() && status.nonindexed.is_empty());
    let third = env
        .api()
        .checkpoint(
            Some(format!("{}:2", first.split(':').next().unwrap())),
            vec![],
            vec![],
        )
        .await
        .unwrap()
        .new_checkpoint_id;
    assert!(third.ends_with(":4"), "{third}");

    // 链不存在时带 checkpoint 上传 → NeedsReset。
    let err = env
        .api()
        .batch_upload(vec![extra], Some(format!("{}:1", uuid_like())))
        .await
        .unwrap_err();
    assert!(matches!(err, OceError::NeedsReset(_)), "{err:?}");
}

#[tokio::test]
async fn missing_embedding_credential_is_service_not_ready_and_recoverable() {
    let env = Env::with(|s| s.embedding.api_key = None, BuildOptions::default()).await;
    let blobs = repo();
    let err = env
        .api()
        .batch_upload(blobs.clone(), None)
        .await
        .unwrap_err();
    assert!(matches!(err, OceError::ServiceNotReady(_)), "{err:?}");
    // 凭据未就绪是可恢复错误：blob 保持 pending，而不是 error。
    let names: Vec<String> = blobs
        .iter()
        .map(|b| compute_blob_name(&b.path, &b.content))
        .collect();
    let status = env.api().find_missing(names.clone()).await.unwrap();
    assert!(status.unknown.is_empty());
    assert_eq!(status.nonindexed.len(), names.len());

    // 凭据 CRUD：新增 embed 凭据 + reload 后生效，重传即可完成索引。
    let created = env
        .admin()
        .create_credential(CredentialCreate {
            kind: "embed".into(),
            name: "local".into(),
            api_key: "sk-credential-1234".into(),
            endpoint: Some(format!("{}/v1/embeddings", env.model.base)),
            model: Some("fake-embed".into()),
            dimensions: Some(i64::try_from(DIM).unwrap()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(created.api_key_last4, "1234");
    // 委托在首次调用失败后未缓存，下一次解析即可取到新凭据；reload 则显式刷新。
    let reload = env.admin().reload_credentials().await.unwrap();
    assert!(reload.reloaded, "{reload:?}");
    assert_eq!(reload.pool_size, 1);
    env.api().batch_upload(blobs, None).await.unwrap();
    let status = env.api().find_missing(names).await.unwrap();
    assert!(status.nonindexed.is_empty(), "{status:?}");

    let listed = env.admin().list_credentials().await.unwrap();
    assert_eq!(listed.len(), 1);
    let updated = env
        .admin()
        .update_credential(
            created.id,
            CredentialPatch {
                note: Some("primary".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.note.as_deref(), Some("primary"));
    let copy = env
        .admin()
        .duplicate_credential(
            created.id,
            CredentialPatch {
                name: Some("copy".into()),
                model: Some("fake-embed-2".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(copy.name, "copy");
    env.admin().delete_credential(copy.id).await.unwrap();
    for result in [
        env.admin()
            .update_credential(9999, CredentialPatch::default())
            .await
            .map(|_| ()),
        env.admin().delete_credential(9999).await,
        env.admin()
            .duplicate_credential(9999, CredentialPatch::default())
            .await
            .map(|_| ()),
    ] {
        match result {
            Err(OceError::NotFound(message)) => assert_eq!(message, "credential not found"),
            other => panic!("期望 NotFound，实际 {other:?}"),
        }
    }
}

#[tokio::test]
async fn reload_reports_not_ready_when_nothing_configured() {
    let env = Env::with(|s| s.embedding.api_key = None, BuildOptions::default()).await;
    let reload = env.admin().reload_credentials().await.unwrap();
    assert!(!reload.reloaded);
    assert!(reload.reason.is_some());
}

#[tokio::test]
async fn embed_disabled_chunks_but_stays_pending() {
    let env = Env::with(|s| s.embedding.enabled = false, BuildOptions::default()).await;
    let names = env
        .api()
        .batch_upload(repo(), None)
        .await
        .unwrap()
        .blob_names;
    let missing = env.api().find_missing(names.clone()).await.unwrap();
    assert_eq!(missing.nonindexed.len(), names.len());
    let inventory = env.admin().index_inventory().await.unwrap();
    assert!(inventory.chunk_total > 0, "应已切块");
    assert_eq!(inventory.staging_rows, 5, "staging 保留供后续补嵌");
    assert_eq!(env.model.state.embed_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn binary_and_ignored_files_are_ready_without_chunks() {
    let env = Env::new().await;
    let blobs = vec![
        BlobUpload {
            path: "node_modules/pkg/index.js".into(),
            content: "module.exports = 1;\n".into(),
        },
        BlobUpload {
            path: "assets/logo.png".into(),
            content: "PNG\u{0}\u{0}\u{0}binary".into(),
        },
    ];
    let names = env
        .api()
        .batch_upload(blobs, None)
        .await
        .unwrap()
        .blob_names;
    let missing = env.api().find_missing(names).await.unwrap();
    assert!(missing.unknown.is_empty() && missing.nonindexed.is_empty());
    assert_eq!(env.admin().index_inventory().await.unwrap().chunk_total, 0);
}

// ---------------------------------------------------------------- 运维面

#[tokio::test]
async fn gc_dry_run_then_delete() {
    let env = Env::new().await;
    let names = env
        .api()
        .batch_upload(repo(), None)
        .await
        .unwrap()
        .blob_names;
    let checkpoint = env
        .api()
        .checkpoint(None, names.clone(), vec![])
        .await
        .unwrap()
        .new_checkpoint_id;
    tokio::time::sleep(Duration::from_millis(50)).await;

    // ttl_days=30：没有过期数据。
    let none = env.admin().run_gc(30, false, 100).await.unwrap();
    assert_eq!(
        (none.expired_blobs, none.deleted_blobs, none.expired_chains),
        (0, 0, 0)
    );

    let dry = env.admin().run_gc(0, true, 100).await.unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.expired_blobs, 5);
    assert_eq!(dry.deletable_blobs, 5);
    assert_eq!(dry.expired_chains, 1);
    assert_eq!((dry.deleted_blobs, dry.deleted_chains), (0, 0));
    assert!(
        env.api()
            .find_missing(names.clone())
            .await
            .unwrap()
            .unknown
            .is_empty(),
        "dry_run 不应删除任何东西"
    );

    let real = env.admin().run_gc(0, false, 100).await.unwrap();
    assert!(!real.dry_run);
    assert_eq!((real.deleted_blobs, real.deleted_chains), (5, 1));
    let missing = env.api().find_missing(names.clone()).await.unwrap();
    assert_eq!(missing.unknown.len(), 5);
    let status = env
        .api()
        .blob_status(vec![], Some(checkpoint))
        .await
        .unwrap();
    assert!(status.checkpoint_not_found);
    let inventory = env.admin().index_inventory().await.unwrap();
    assert_eq!((inventory.blob_total, inventory.chunk_total), (0, 0));
    // 向量也被清掉：同样的 added 再检索不会命中已删除的向量（blob 已不存在）。
    let result = env
        .api()
        .retrieve("authenticate_user", None, names, vec![])
        .await
        .unwrap();
    assert!(!result.formatted_retrieval.contains("Path:"));
}

#[tokio::test]
async fn hot_config_gate_coercion_generation_and_validation() {
    // 闸门关闭。
    let closed = Env::with(
        |_| {},
        BuildOptions {
            hot_config: HotConfigGate::Fixed(false),
            ..Default::default()
        },
    )
    .await;
    for err in [
        closed.admin().retrieval_config().await.unwrap_err(),
        closed
            .admin()
            .reconfigure_retrieval(Default::default())
            .await
            .unwrap_err(),
    ] {
        match err {
            OceError::Conflict(message) => assert_eq!(
                message,
                "hot retrieval config disabled; start with OCE_BENCH_HOT_CONFIG=allow"
            ),
            other => panic!("{other:?}"),
        }
    }

    let env = Env::with(
        |_| {},
        BuildOptions {
            hot_config: HotConfigGate::Fixed(true),
            ..Default::default()
        },
    )
    .await;
    let patch = |v: Value| v.as_object().cloned().unwrap();
    let before = env.admin().retrieval_config().await.unwrap();
    assert_eq!(before.generation, 0);
    assert!(before.reranker_reloaded.is_none());
    assert_eq!(before.effective["retrieval"]["default_top_k"], json!(30));

    // 字符串强转 + generation 递增；不含 rerank 键时不重载 reranker。
    let after = env
        .admin()
        .reconfigure_retrieval(patch(json!({
            "retrieval": {"default_top_k": "50", "query_decomposition_enabled": "false"},
            "milvus": {"hnsw_ef_search": "128"},
        })))
        .await
        .unwrap();
    assert_eq!(after.generation, 1);
    assert_eq!(after.reranker_reloaded, Some(false));
    assert_eq!(after.effective["retrieval"]["default_top_k"], json!(50));
    assert_eq!(
        after.effective["retrieval"]["query_decomposition_enabled"],
        json!(false)
    );
    assert_eq!(after.effective["milvus"]["hnsw_ef_search"], json!(128));
    let got = env.admin().retrieval_config().await.unwrap();
    assert_eq!(
        (got.generation, got.effective),
        (1, after.effective.clone())
    );

    // rerank 变化重建 reranker。
    let rerank = env
        .admin()
        .reconfigure_retrieval(patch(json!({
            "rerank": {"top_n": 5, "min_score": "0.2"},
            "flags": {"rerank_enabled": "false"},
        })))
        .await
        .unwrap();
    assert_eq!(rerank.generation, 2);
    assert_eq!(rerank.reranker_reloaded, Some(true));
    assert_eq!(rerank.effective["rerank"]["top_n"], json!(5));
    assert_eq!(rerank.effective["flags"]["rerank_enabled"], json!(false));

    // 越界 / 未知字段 → 422，且服务保持旧配置、generation 不变。
    for bad in [
        json!({"retrieval": {"default_top_k": 0}}),
        json!({"retrieval": {"no_such_field": 1}}),
    ] {
        let err = env
            .admin()
            .reconfigure_retrieval(patch(bad))
            .await
            .unwrap_err();
        assert!(matches!(err, OceError::Validation { .. }), "{err:?}");
    }
    let unchanged = env.admin().retrieval_config().await.unwrap();
    assert_eq!(unchanged.generation, 2);
    assert_eq!(unchanged.effective["retrieval"]["default_top_k"], json!(50));

    // 热改后检索仍然可用（新管线生效）。
    let names = env
        .api()
        .batch_upload(repo(), None)
        .await
        .unwrap()
        .blob_names;
    let result = env
        .api()
        .retrieve("authenticate_user password", None, names, vec![])
        .await
        .unwrap();
    assert!(result.formatted_retrieval.contains("Path: app/auth.py"));
}

#[tokio::test]
async fn hot_enabling_path_index_after_disabled_start_is_unsupported() {
    let env = Env::with(
        |s| s.retrieval.path_index_enabled = false,
        BuildOptions {
            hot_config: HotConfigGate::Fixed(true),
            ..Default::default()
        },
    )
    .await;
    let patch = json!({"retrieval": {"path_index_enabled": "true"}})
        .as_object()
        .cloned()
        .unwrap();
    match env.admin().reconfigure_retrieval(patch).await.unwrap_err() {
        OceError::Validation { code, details, .. } => {
            assert_eq!(code, "HOT_CONFIG_UNSUPPORTED");
            assert_eq!(details["field"], json!("path_index_enabled"));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(env.admin().retrieval_config().await.unwrap().generation, 0);
}

#[tokio::test]
async fn monitoring_records_retrieval_and_storage_report() {
    let env = Env::with(|s| s.monitoring.enabled = true, BuildOptions::default()).await;
    env.container.start().await.unwrap();
    let names = env
        .api()
        .batch_upload(repo(), None)
        .await
        .unwrap()
        .blob_names;
    let result = env
        .api()
        .retrieve("authenticate_user password", None, names, vec![])
        .await
        .unwrap();
    assert!(result.total_tokens > 0);
    env.container.flush_metrics().await;

    let report = env.admin().retrieval_report(24, "hour").await.unwrap();
    assert_eq!(report.buckets.iter().map(|b| b.count).sum::<i64>(), 1);
    let stats = env.admin().monitoring_stats(24).await.unwrap();
    assert_eq!(stats.retrieval.count, 1);
    assert!(stats.tokens_total > 0, "embed 用量应已上报");
    let slow = env.admin().slow_queries(24, 10).await.unwrap();
    assert_eq!(slow.len(), 1);
    assert_eq!(
        slow[0].query_text.as_deref(),
        Some("authenticate_user password")
    );
    assert_eq!(slow[0].source, "retrieval");

    let storage = env.admin().storage_report().await.unwrap();
    assert_eq!(storage.dialect, "sqlite");
    let data_dir = storage.data_dir.expect("个人模式应有 data_dir");
    assert!(!data_dir.is_empty());
    assert!(storage.data_files.iter().any(|f| f.name == "oce.db"));
    assert!(storage.data_dir_total_bytes > 0);
    let vector = storage.vector.expect("应有向量库统计");
    assert_eq!(vector.mode, "embedded");
    assert!(vector.collections.iter().any(|c| c.rows > 0));
    env.container.shutdown().await;
}

#[tokio::test]
async fn monitoring_omits_query_text_when_not_stored() {
    let env = Env::with(
        |s| {
            s.monitoring.enabled = true;
            s.monitoring.store_query_text = false;
        },
        BuildOptions::default(),
    )
    .await;
    let names = env
        .api()
        .batch_upload(repo(), None)
        .await
        .unwrap()
        .blob_names;
    env.api()
        .retrieve("authenticate_user", None, names, vec![])
        .await
        .unwrap();
    env.container.flush_metrics().await;
    let slow = env.admin().slow_queries(24, 10).await.unwrap();
    assert_eq!(slow.len(), 1);
    assert!(slow[0].query_text.is_none());
}

// ---------------------------------------------------------------- worker 与队列

fn queue_options() -> (Arc<InMemoryQueue>, BuildOptions) {
    let queue = Arc::new(InMemoryQueue::new());
    let options = BuildOptions {
        queue: Some(queue.clone() as Arc<dyn Queue>),
        ..Default::default()
    };
    (queue, options)
}

#[tokio::test]
async fn worker_consumes_queue_and_indexes() {
    let (_queue, options) = queue_options();
    let env = Env::with(
        |s| {
            s.worker.enabled = true;
            s.worker.concurrency = 2;
        },
        options,
    )
    .await;
    let worker = env.container.worker().expect("应装配 worker");
    assert!(!worker.is_running());
    env.container.start().await.unwrap();
    assert!(worker.is_running());

    let names = env
        .api()
        .batch_upload(repo(), None)
        .await
        .unwrap()
        .blob_names;
    wait_until("blob 全部 ready", || async {
        env.api()
            .find_missing(names.clone())
            .await
            .map(|m| m.nonindexed.is_empty() && m.unknown.is_empty())
            .unwrap_or(false)
    })
    .await;
    let status = env.admin().queue_status().await.unwrap();
    assert!(status.enabled);
    assert_eq!(status.db_pending, 0);

    // worker 运行时禁止重置队列。
    let err = env
        .admin()
        .reset_queue(ResetMode::Sync, true)
        .await
        .unwrap_err();
    assert!(matches!(err, OceError::Conflict(_)), "{err:?}");

    let result = env
        .api()
        .retrieve("refreshSession", None, names, vec![])
        .await
        .unwrap();
    assert!(
        result
            .formatted_retrieval
            .contains("Path: web/src/session.ts")
    );

    env.container.shutdown().await;
    assert!(!worker.is_running());
}

#[tokio::test]
async fn worker_retries_then_marks_error() {
    let (_queue, options) = queue_options();
    let env = Env::with(
        |s| {
            s.worker.enabled = true;
            s.worker.concurrency = 1;
            s.worker.max_retries = 2;
        },
        options,
    )
    .await;
    env.model
        .state
        .fail_embeddings
        .store(true, Ordering::SeqCst);
    env.container.start().await.unwrap();
    let blob = BlobUpload {
        path: "a.py".into(),
        content: "def only():\n    return 1\n".into(),
    };
    let names = env
        .api()
        .batch_upload(vec![blob], None)
        .await
        .unwrap()
        .blob_names;
    // 重试耗尽后 blob 置 error（不再 pending）且 staging 被清理。
    wait_until("blob 置 error", || async {
        let inventory = env.admin().index_inventory().await.unwrap();
        inventory.staging_rows == 0
            && inventory
                .blob_by_status
                .iter()
                .any(|s| s.key == "error" && s.count == 1)
    })
    .await;
    assert!(
        env.model.state.embed_calls.load(Ordering::SeqCst) >= 2,
        "应至少尝试两次"
    );
    let missing = env.api().find_missing(names).await.unwrap();
    assert_eq!(missing.nonindexed.len(), 1);
    env.container.shutdown().await;
}

#[tokio::test]
async fn queue_admin_status_reset_requeue_and_stale() {
    let (queue, options) = queue_options();
    let env = Env::with(|s| s.worker.enabled = true, options).await;
    // 不启动 worker：上传只入队。
    let names = env
        .api()
        .batch_upload(repo(), None)
        .await
        .unwrap()
        .blob_names;
    let status = env.admin().queue_status().await.unwrap();
    assert!(status.enabled);
    assert_eq!((status.main_size, status.db_pending), (5, 5));
    assert_eq!(
        env.api()
            .find_missing(names.clone())
            .await
            .unwrap()
            .nonindexed
            .len(),
        5
    );

    // purge 清空后按 DB 全量重投。
    let reset = env
        .admin()
        .reset_queue(ResetMode::Purge, true)
        .await
        .unwrap();
    assert_eq!(
        (
            reset.removed,
            reset.requeued,
            reset.queue_size,
            reset.db_pending
        ),
        (5, 5, 5, 5)
    );
    // purge 且不重投。
    let reset = env
        .admin()
        .reset_queue(ResetMode::Purge, false)
        .await
        .unwrap();
    assert_eq!((reset.removed, reset.requeued, reset.queue_size), (5, 0, 0));
    // sync 补投漏投项。
    let reset = env
        .admin()
        .reset_queue(ResetMode::Sync, true)
        .await
        .unwrap();
    assert_eq!((reset.removed, reset.requeued, reset.queue_size), (0, 5, 5));
    assert_eq!(queue.size().await.unwrap(), 5);

    // requeue_stale：staging 刚创建，stale_hours=0 视为全部过期；入队去重所以队列大小不变。
    tokio::time::sleep(Duration::from_millis(20)).await;
    let stale = env.admin().requeue_stale(0, 100).await.unwrap();
    assert_eq!(stale.requeued_count, 5);
    assert_eq!(queue.size().await.unwrap(), 5);

    // gc 跳过在飞 blob。
    let gc = env.admin().run_gc(0, true, 100).await.unwrap();
    assert_eq!(gc.expired_blobs, 5);
    assert_eq!((gc.deletable_blobs, gc.skipped_inflight), (0, 5));
}

#[tokio::test]
async fn personal_mode_has_no_queue() {
    let env = Env::new().await;
    assert!(env.container.worker().is_none());
    let status = env.admin().queue_status().await.unwrap();
    assert!(!status.enabled);
    let reset = env
        .admin()
        .reset_queue(ResetMode::Sync, true)
        .await
        .unwrap();
    assert_eq!(reset.queue_size, 0);
    assert_eq!(
        env.admin()
            .requeue_stale(1, 10)
            .await
            .unwrap()
            .requeued_count,
        0
    );
}
