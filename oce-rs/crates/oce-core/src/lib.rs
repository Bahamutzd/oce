//! 领域类型、错误与跨层 trait 契约。
//!
//! 对应 Python 版的 `shared/errors`、`domain/{blob,chain,chunk,repositories}`、
//! `domain/services/{search,path_search,embedder,reranker,llm}`、`application/{queue,uow}`、
//! `shared/{metrics,usage}`。其它 crate 只依赖本 crate 的类型与 trait，互相之间不直接依赖实现。

pub mod blob;
pub mod chain;
pub mod chunk;
pub mod credentials;
pub mod errors;
pub mod intent;
pub mod metrics;
pub mod ports;
pub mod reports;
pub mod search;
pub mod symbols;
pub mod usage;

pub use blob::{Blob, BlobStatus};
pub use chain::Chain;
pub use chunk::{Chunk, ChunkRef, EmbedKey, LocatedChunk};
pub use errors::{OceError, OceResult};
pub use intent::QueryIntent;
pub use search::{PathSearchResult, SearchHit};
