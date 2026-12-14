//! sqlx 仓储（PostgreSQL / SQLite 双方言）：Blob / Chain / Chunk 仓储、工作单元、
//! 事务外 chunk 查询、符号精确检索。
//!
//! GC 需要的查询（过期 blob / 过期链）直接用工作单元里的
//! `blobs().find_expired(ttl_days, batch_size)` 与 `chains().find_expired(ttl_days)`，
//! 与 Python `commands/gc.py` 的调用方式一致。

mod blob;
mod chain;
mod chunk;
mod conn;
mod ident;
mod ident_rank;
mod lookup;
mod symbol;
mod uow;

pub use blob::SqlBlobRepository;
pub use chain::SqlChainRepository;
pub use chunk::SqlChunkRepository;
pub use ident::SqlIdentSearchStore;
pub use lookup::SqlChunkLookup;
pub use symbol::SymbolSearchStore;
pub use uow::{SqlUnitOfWork, SqlUnitOfWorkFactory};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod ident_tests;

#[cfg(test)]
mod gc_tests;
