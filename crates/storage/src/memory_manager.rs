//! Flexible in-memory manager: buddy root pool + logical pools with hard
//! reserves, elastic chunk accounting and pressure metrics.
//!
//! Scope: memory buffer ownership/allocation only. On-disk page layout,
//! pager/chunk geometry and persistent page sizes are separate concerns.

mod allocator;
mod buddy;
mod config;
mod manager;

#[cfg(test)]
mod tests;

pub use config::{
    BASE_UNIT, MemoryConfig, MemoryError, MemoryPressure, MemorySnapshot, PoolConfig, PoolKind,
    PoolStats,
};
pub use manager::{MemoryManager, PoolBlock};
