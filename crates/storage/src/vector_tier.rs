//! Tiered vector lookup and asynchronous extent reads.
//!
//! The two narrow traits at the top of this file are the integration boundary:
//! callers implement `VectorDirectory` for metadata lookup and
//! `VectorArenaReader` for synchronous extent reads. Cache misses run that
//! synchronous reader on a worker thread, never on the calling shard thread.

mod handles;
mod reader;
mod store;
mod traits;

pub use handles::{PrefetchHandle, VectorRead};
pub use store::ShardVectorStore;
pub use traits::{TieredVectorStore, VectorArenaReader, VectorDirectory};
