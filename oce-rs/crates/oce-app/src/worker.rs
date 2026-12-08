//! 嵌入 worker：消费队列，对 blob 补算向量（对应 Python `application/worker.py::EmbedWorker`）。
//!
//! 流程：`dequeue` → `IndexingService::embed_pending`；成功 → `ack`；
//! 失败 → `fail` + DB 层 `retry_count++`，超限置 error 并清理 staging，未超限重新入队。
//!
//! 微批：阻塞取到一个 blob 后，按「队列里剩余条数 / 消费者数」再非阻塞补取若干个（上限见
//! `BATCH_MAX_FILES`，且按 `BATCH_MAX_BYTES` 分组），一次 `embed_pending` 调用批量嵌入，减少小请求。
//! 逐 blob 语义不变：整批成功则逐个 ack；整批失败则退回逐个单独处理，坏文件只会让它自己
//! `retry_count++` / 置 error，同批其它文件照常完成。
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
/// 一次微批最多处理的 blob 数（含阻塞取到的第一个）。
const BATCH_MAX_FILES: usize = 8;
/// 一次微批的 `content_size` 总预算（字节）：切块/嵌入会把整批内容同时放在内存里。
/// 超出预算的 blob 拆成后续的组串行处理；单个超大文件自成一组。
const BATCH_MAX_BYTES: i64 = 4 * 1024 * 1024;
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
            let mut names = vec![blob_name];
            // 多消费者时给空闲的消费者留活：只补取「剩余 / 消费者数」个，队列很浅时退化成单 blob 处理。
            let extra = match self.queue.size().await {
                Ok(size) => (size / self.concurrency).min(BATCH_MAX_FILES - 1),
                Err(_) => 0,
            };
            if extra > 0 {
                match self.queue.try_dequeue_many(extra).await {
                    Ok(more) => names.extend(more),
                    Err(e) => warn!("worker#{worker_id} batch dequeue failed: {e}"),
                }
            }
            self.process_batch(worker_id, names).await;
        }
    }

    /// 处理一批已移入处理中的 blob；任何错误都在这里消化。
    pub(crate) async fn process_batch(&self, worker_id: usize, names: Vec<String>) {
        if names.len() <= 1 {
            for name in &names {
                self.process(worker_id, name).await;
            }
            return;
        }
        for group in self.group_by_budget(worker_id, names).await {
            if group.len() == 1 {
                self.process(worker_id, &group[0]).await;
                continue;
            }
            match self.indexing.embed_pending(&group, false).await {
                Ok(embedded) => {
                    debug!(
                        "worker#{worker_id} micro-batch of {} blobs ({embedded} chunks embedded)",
                        group.len()
                    );
                    for name in &group {
                        if let Err(e) = self.queue.ack(name).await {
                            warn!("worker#{worker_id} ack failed: {e}");
                        }
                    }
                }
                Err(error) => {
                    // 无法判断是哪个 blob 的问题：退回逐个处理，让失败只落在失败者自己身上
                    // （成功者正常 ack；失败者各自 retry_count++ 并按原逻辑重试/置 error）。
                    warn!(
                        "worker#{worker_id} micro-batch of {} blobs failed ({error}), falling back to one by one",
                        group.len()
                    );
                    for name in &group {
                        self.process(worker_id, name).await;
                    }
                }
            }
        }
    }

    /// 按 `content_size` 把批切成多组（保持顺序）；查询大小失败就全部单独处理。
    async fn group_by_budget(&self, worker_id: usize, names: Vec<String>) -> Vec<Vec<String>> {
        let sizes = async {
            // 只读事务：不占 SQLite 写锁，也不加载 chunk 引用，只取 content_size。
            let uow = self.uow_factory.begin_read().await?;
            let sizes = uow.blobs().content_sizes(&names).await?;
            uow.rollback().await?;
            Ok::<_, oce_core::OceError>(sizes)
        }
        .await;
        match sizes {
            Ok(found) => {
                let sizes: Vec<i64> = names
                    .iter()
                    .map(|n| found.get(n).copied().unwrap_or(0))
                    .collect();
                group_by_size(names, &sizes, BATCH_MAX_BYTES)
            }
            Err(e) => {
                warn!("worker#{worker_id} blob size lookup failed, processing one by one: {e}");
                names.into_iter().map(|n| vec![n]).collect()
            }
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

/// 顺序累加 `sizes` 切组：加入下一个会超出 `max_bytes` 就另起一组；每组至少一个。
fn group_by_size(names: Vec<String>, sizes: &[i64], max_bytes: i64) -> Vec<Vec<String>> {
    let mut groups: Vec<Vec<String>> = Vec::new();
    let mut total = 0i64;
    for (name, size) in names.into_iter().zip(sizes) {
        let size = (*size).max(0);
        match groups.last_mut() {
            Some(group) if total + size <= max_bytes => {
                group.push(name);
                total += size;
            }
            _ => {
                groups.push(vec![name]);
                total = size;
            }
        }
    }
    groups
}

fn short(blob_name: &str) -> &str {
    blob_name.get(..12).unwrap_or(blob_name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("b{i}")).collect()
    }

    #[test]
    fn groups_respect_byte_budget_and_keep_order() {
        let groups = group_by_size(names(5), &[40, 40, 40, 10, 10], 100);
        assert_eq!(groups, vec![vec!["b0", "b1"], vec!["b2", "b3", "b4"]]);
        // 单个超大文件自成一组，后续从头累计。
        let groups = group_by_size(names(3), &[500, 1, 1], 100);
        assert_eq!(groups, vec![vec!["b0"], vec!["b1", "b2"]]);
        assert!(group_by_size(Vec::new(), &[], 100).is_empty());
    }
}
