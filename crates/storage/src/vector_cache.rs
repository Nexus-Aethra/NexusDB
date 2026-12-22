//! Bounded Host RAM cache and shared vector-tier contracts.
//!
//! The cache is per shard. Resident bytes, pins and replacement metadata are
//! protected by one mutex; extent IO is deliberately not performed while that
//! mutex is held. A `PinGuard` is the only way to release an ordinary pin and
//! dropping a `BufferHandle` therefore releases its pin exactly once.

mod handles;
mod host;
mod io;
mod state;
mod types;

pub use crate::vector::{ChunkId, ExtentId};
pub use handles::{BufferHandle, PinGuard};
pub use host::HostVectorCache;
pub use types::{
    BufferDescriptor, BufferTier, ChunkStats, ClockPlacement, CommitEpoch, LruPlacement,
    PlacementPolicy, PlacementStrategy, TierError, VectorBudget, VectorCacheStats,
    VectorObjectKind, VectorPressure,
};
