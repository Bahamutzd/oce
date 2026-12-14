//! sqlx 仓储（PostgreSQL / SQLite 双方言）：Blob / Chain / Chunk 仓储、工作单元、
//! 事务外 chunk 查询、符号精确检索。
//!
//! GC 用工作单元里的 `chains().find_expired(ttl_days)` / `delete_if_expired` 与
//! `blobs().find_unreferenced_expired` / `delete_unreferenced`：blob 只有在不被任何存活链引用时才会被删
//! （Python `commands/gc.py` 只看 `last_seen`，会删掉只被检索使用的链的成员）。

mod blob;
mod chain;
mod chunk;
mod conn;
mod ident;
mod ident_rank;
mod lookup;
mod symbol;
mod symbol_backfill;
mod uow;

pub use blob::SqlBlobRepository;
pub use chain::SqlChainRepository;
pub use chunk::SqlChunkRepository;
pub use ident::{IdentWarmPages, SqlIdentSearchStore};
pub use lookup::SqlChunkLookup;
pub use symbol::SymbolSearchStore;
pub use symbol_backfill::{
    BackfillBlob, BackfillChunk, BackfillProgress, BatchOutcome, SymbolBackfillStore, SymbolRow,
    is_lease_lost,
};
pub use uow::{SqlUnitOfWork, SqlUnitOfWorkFactory};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod ident_tests;

#[cfg(test)]
mod gc_tests;
