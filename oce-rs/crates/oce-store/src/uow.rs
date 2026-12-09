//! 工作单元：一个事务内的三个仓储视图。对应 Python `infrastructure/persistence/uow.py`。

use std::sync::Arc;

use async_trait::async_trait;
use oce_core::OceResult;
use oce_core::ports::{
    BlobRepository, ChainRepository, ChunkRepository, UnitOfWork, UnitOfWorkFactory,
};
use oce_db::DbPool;
use tokio::sync::Mutex;

use crate::blob::SqlBlobRepository;
use crate::chain::SqlChainRepository;
use crate::chunk::SqlChunkRepository;
use crate::conn::{self, Shared, Tx, WalCheckpointer, db_err};

#[derive(Clone)]
pub struct SqlUnitOfWorkFactory {
    pool: DbPool,
    checkpointer: Arc<WalCheckpointer>,
}

impl SqlUnitOfWorkFactory {
    pub fn new(pool: DbPool) -> Self {
        Self {
            pool,
            checkpointer: Arc::default(),
        }
    }
}

#[async_trait]
impl UnitOfWorkFactory for SqlUnitOfWorkFactory {
    async fn begin(&self) -> OceResult<Box<dyn UnitOfWork>> {
        Ok(Self::wrap(
            conn::begin(&self.pool).await?,
            Some((self.pool.clone(), self.checkpointer.clone())),
        ))
    }

    async fn begin_read(&self) -> OceResult<Box<dyn UnitOfWork>> {
        Ok(Self::wrap(conn::begin_read(&self.pool).await?, None))
    }
}

impl SqlUnitOfWorkFactory {
    #[cfg(test)]
    pub(crate) fn checkpoints_completed(&self) -> u64 {
        self.checkpointer.completed()
    }

    fn wrap(
        tx: conn::Tx,
        checkpoint: Option<(DbPool, Arc<WalCheckpointer>)>,
    ) -> Box<dyn UnitOfWork> {
        let shared = Arc::new(Shared {
            tx: Mutex::new(Some(tx)),
        });
        Box::new(SqlUnitOfWork {
            blobs: SqlBlobRepository {
                shared: shared.clone(),
            },
            chunks: SqlChunkRepository {
                shared: shared.clone(),
            },
            chains: SqlChainRepository {
                shared: shared.clone(),
            },
            shared,
            checkpoint,
        })
    }
}

/// 未 `commit` 就被丢弃时，sqlx 事务的 Drop 会回滚。
pub struct SqlUnitOfWork {
    blobs: SqlBlobRepository,
    chunks: SqlChunkRepository,
    chains: SqlChainRepository,
    shared: Arc<Shared>,
    /// 写事务才有：提交成功后触发后台 WAL checkpoint。
    checkpoint: Option<(DbPool, Arc<WalCheckpointer>)>,
}

#[async_trait]
impl UnitOfWork for SqlUnitOfWork {
    fn blobs(&self) -> &dyn BlobRepository {
        &self.blobs
    }

    fn chunks(&self) -> &dyn ChunkRepository {
        &self.chunks
    }

    fn chains(&self) -> &dyn ChainRepository {
        &self.chains
    }

    async fn commit(self: Box<Self>) -> OceResult<()> {
        let tx = self.shared.tx.lock().await.take();
        match tx {
            Some(Tx::Sqlite(tx)) => {
                tx.commit().await.map_err(db_err)?;
                if let Some((pool, checkpointer)) = &self.checkpoint {
                    checkpointer.after_commit(pool);
                }
                Ok(())
            }
            Some(Tx::Pg(tx)) => tx.commit().await.map_err(db_err),
            None => Ok(()),
        }
    }

    async fn rollback(self: Box<Self>) -> OceResult<()> {
        let tx = self.shared.tx.lock().await.take();
        match tx {
            Some(Tx::Sqlite(tx)) => tx.rollback().await.map_err(db_err),
            Some(Tx::Pg(tx)) => tx.rollback().await.map_err(db_err),
            None => Ok(()),
        }
    }
}
