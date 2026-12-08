//! 嵌入 worker：消费队列，对 blob 补算向量（对应 Python `application/worker.py::EmbedWorker`）。
//!
//! 流程：`dequeue` → `IndexingService::embed_pending([blob_name])`；成功 → `ack`；
//! 失败 → `fail` + DB 层 `retry_count++`，超限置 error 并清理 staging，未超限重新入队。
//! 并发：`concurrency` 个 tokio 任务各跑一个消费循环；`stop` 置标志后等待在途消息处理完。

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use oce_core::blob::BlobStatus;
use oce_core::ports::{Queue, UnitOfWorkFactory};
use oce_core::{OceError, OceResult};
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::indexing::IndexingService;

/// `dequeue` 阻塞超时（秒）。
const DEQUEUE_TIMEOUT_SECS: u64 = 5;
/// `stop` 等待在途消息处理完的最长时间，超时强制中止（残留消息由下次启动 `recover_processing` 恢复）。
const STOP_GRACE: Duration = Duration::from_secs(30);

pub struct EmbedWorker {
    queue: Arc<dyn Queue>,
    indexing: Arc<IndexingService>,
    uow_factory: Arc<dyn UnitOfWorkFactory>,
    concurrency: usize,
    max_retries: i32,
    running: AtomicBool,
    stop_tx: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl EmbedWorker {
    pub fn new(
        queue: Arc<dyn Queue>,
        indexing: Arc<IndexingService>,
        concurrency: usize,
        max_retries: i32,
    ) -> Self {
        let uow_factory = indexing.uow_factory().clone();
        let (stop_tx, _) = watch::channel(false);
        Self {
            queue,
            indexing,
            uow_factory,
            concurrency: concurrency.max(1),
            max_retries,
            running: AtomicBool::new(false),
            stop_tx,
            tasks: Mutex::new(Vec::new()),
        }
    }

    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    /// 启动前先恢复上次崩溃残留，再拉起 N 个消费任务；重复调用无效。
    pub async fn start(self: &Arc<Self>) -> OceResult<()> {
        if self.running.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        // send 在无接收者（上次 stop 后任务已退出）时不会更新值，必须用 send_replace 才能真正复位停止信号。
        self.stop_tx.send_replace(false);
        match self.queue.recover_processing().await {
            Ok(0) => {}
            Ok(recovered) => info!("EmbedWorker: recovered {recovered} in-flight tasks"),
            Err(e) => {
                self.running.store(false, Ordering::SeqCst);
                return Err(e);
            }
        }
        let mut tasks = self.tasks.lock().await;
        for worker_id in 0..self.concurrency {
            let this = Arc::clone(self);
            tasks.push(tokio::spawn(async move { this.run_loop(worker_id).await }));
        }
        info!("EmbedWorker started with {} consumers", self.concurrency);
        Ok(())
    }

    /// 停止：置标志，等待消费任务退出（在途消息处理完，超时则中止）。
    pub async fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
        self.stop_tx.send_replace(true);
        let tasks: Vec<JoinHandle<()>> = std::mem::take(&mut *self.tasks.lock().await);
        for mut task in tasks {
            if tokio::time::timeout(STOP_GRACE, &mut task).await.is_err() {
                task.abort();
            }
        }
        info!("EmbedWorker stopped");
    }

    async fn run_loop(&self, worker_id: usize) {
        let mut stop_rx = self.stop_tx.subscribe();
        while self.is_running() {
            let dequeued = tokio::select! {
                result = self.queue.dequeue(DEQUEUE_TIMEOUT_SECS) => result,
                _ = stop_rx.wait_for(|stop| *stop) => break,
            };
            let blob_name = match dequeued {
                Ok(Some(name)) => name,
                Ok(None) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                Err(e) => {
                    warn!("worker#{worker_id} dequeue failed: {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            self.process(worker_id, &blob_name).await;
        }
    }

    /// 处理一条消息；任何错误都在这里消化，不让消费循环退出。
    pub(crate) async fn process(&self, worker_id: usize, blob_name: &str) {
        let names = [blob_name.to_owned()];
        match self.indexing.embed_pending(&names, false).await {
            Ok(embedded) => {
                if let Err(e) = self.queue.ack(blob_name).await {
                    warn!("worker#{worker_id} ack failed: {e}");
                }
                debug!(
                    "worker#{worker_id} processed blob {} ({embedded} chunks embedded)",
                    short(blob_name)
                );
            }
            Err(error) => {
                warn!(
                    "worker#{worker_id} failed blob {}: {error}",
                    short(blob_name)
                );
                if let Err(e) = self.handle_failure(worker_id, blob_name, &error).await {
                    error!("worker#{worker_id} failure handling failed: {e}");
                }
            }
        }
    }

    /// DB 层重试：超限置 error 并清理 staging，未超限保留 staging 并重新入队。
    async fn handle_failure(
        &self,
        worker_id: usize,
        blob_name: &str,
        cause: &OceError,
    ) -> OceResult<()> {
        self.queue.fail(blob_name).await?;
        let mut should_retry = false;
        let uow = self.uow_factory.begin().await?;
        // 全部用条件更新：blob 若已被并发任务置 ready/error，就不再动它（不用旧快照整体覆盖）。
        if uow.blobs().increment_retry_if_pending(blob_name).await?
            && let Some(blob) = uow.blobs().get(blob_name).await?
        {
            if blob.retry_count >= self.max_retries {
                let message = cause.to_string();
                uow.blobs()
                    .mark_status_if(
                        &[blob_name.to_owned()],
                        BlobStatus::Pending,
                        BlobStatus::Error,
                        Some(&message),
                    )
                    .await?;
                uow.blobs().delete_staging(blob_name).await?;
                error!(
                    "worker#{worker_id} blob {} exceeded retries -> error, staging removed",
                    short(blob_name)
                );
            } else {
                should_retry = true;
                info!(
                    "worker#{worker_id} blob {} retry_count={}, staging kept",
                    short(blob_name),
                    blob.retry_count
                );
            }
        }
        uow.commit().await?;
        if should_retry {
            self.queue.enqueue(blob_name).await?;
        }
        Ok(())
    }
}

fn short(blob_name: &str) -> &str {
    blob_name.get(..12).unwrap_or(blob_name)
}
