//! Fixed-size page spaces, leases, epoch reclamation, atomic batches,
//! savepoints, quotas and relaxed/strict persistence for embedded NexusDB.
//!
//! This module is intentionally independent from the BTree/Table value path:
//! pages are fixed-size, tag-free byte blocks addressed by [`PageId`] and
//! backed by anonymous mmap on Unix (or a boxed slice as portable fallback).
//! Existing `NexusDb` / `Table` APIs (in the `nexusdb` crate) are unchanged.
//!
//! See docs/PAGE-SPACE-P1.md and
//! /home/wpp/.minimax/bunny/artifacts/inference-framework/NEXUSDB_P1_API_REPORT.md.

use std::path::PathBuf;

mod error;
mod format;
mod metrics;
mod space;
mod store;

pub use error::PageError;
pub use metrics::StoreMetrics;
pub use space::{EpochGuard, PageLease};
pub use store::{CheckpointInfo, CommitToken, DropReport, NamespaceUsage, PageSpace, PageStore};

/// Fixed page classes supported by [`PageSpace`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PageClass {
    Page4K,
    Page8K,
    Page16K,
    Page32K,
}

impl PageClass {
    /// All supported classes in ascending order.
    pub const ALL: [Self; 4] = [Self::Page4K, Self::Page8K, Self::Page16K, Self::Page32K];

    /// Page size in bytes.
    pub const fn size_bytes(self) -> usize {
        match self {
            Self::Page4K => 4 * 1024,
            Self::Page8K => 8 * 1024,
            Self::Page16K => 16 * 1024,
            Self::Page32K => 32 * 1024,
        }
    }

    /// Stable compact code used in persisted manifests.
    pub const fn code(self) -> u8 {
        match self {
            Self::Page4K => 0,
            Self::Page8K => 1,
            Self::Page16K => 2,
            Self::Page32K => 3,
        }
    }

    pub const fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Page4K),
            1 => Some(Self::Page8K),
            2 => Some(Self::Page16K),
            3 => Some(Self::Page32K),
            _ => None,
        }
    }

    pub const fn from_bytes(bytes: usize) -> Option<Self> {
        match bytes {
            4096 => Some(Self::Page4K),
            8192 => Some(Self::Page8K),
            16384 => Some(Self::Page16K),
            32768 => Some(Self::Page32K),
            _ => None,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Page4K => "4KiB",
            Self::Page8K => "8KiB",
            Self::Page16K => "16KiB",
            Self::Page32K => "32KiB",
        }
    }
}

impl std::fmt::Display for PageClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// Opaque fixed-size page identifier carrying an ABA-proof generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PageId {
    index: u32,
    generation: u64,
}

impl PageId {
    /// Construct a page id.  Public mainly for tests and persisted handles;
    /// ids must always be validated by the owning space before use.
    pub const fn new(index: u32, generation: u64) -> Self {
        Self { index, generation }
    }

    /// Slot index within the owning page space.
    pub const fn index(self) -> u32 {
        self.index
    }

    /// Monotonic per-slot generation used to reject stale ids (ABA).
    pub const fn generation(self) -> u64 {
        self.generation
    }
}

/// Lease mode for a pin on an allocated page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageLeaseMode {
    /// Shared, immutable access; multiple read leases may coexist.
    Read,
    /// Exclusive access; conflicts with any other lease.
    Write,
}

/// Savepoint identifier returned by [`PageStore::savepoint`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SavepointId(u64);

impl SavepointId {
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Durability/commit mode of a [`PageStore`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Durability {
    /// Pure in-memory store. No files, no directory lock, no WAL, no fsync.
    #[default]
    Ephemeral,
    /// Commits are immediately visible in memory and buffered in an in-memory
    /// WAL only. No disk writes or fsync happen per commit; `flush()` /
    /// `checkpoint()` persist explicitly. Unflushed data is lost on crash/close.
    Relaxed,
    /// Each commit/batch appends one CRC-protected WAL frame and fsyncs it
    /// before returning. Reopen replays committed frames (and checkpoint).
    Strict,
}

/// Per-namespace or global quota. Quotas apply to allocated page capacity
/// (`alloc`), counted in pages and bytes; metadata is not quota-limited.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Quota {
    pub max_pages: Option<u64>,
    pub max_bytes: Option<u64>,
}

impl Quota {
    pub const fn unlimited() -> Self {
        Self {
            max_pages: None,
            max_bytes: None,
        }
    }

    pub const fn pages(max_pages: u64) -> Self {
        Self {
            max_pages: Some(max_pages),
            max_bytes: None,
        }
    }

    pub const fn bytes(max_bytes: u64) -> Self {
        Self {
            max_pages: None,
            max_bytes: Some(max_bytes),
        }
    }

    pub const fn both(max_pages: u64, max_bytes: u64) -> Self {
        Self {
            max_pages: Some(max_pages),
            max_bytes: Some(max_bytes),
        }
    }
}

/// Configuration for opening a [`PageStore`].
#[derive(Clone, Debug)]
pub struct PageStoreOptions {
    pub durability: Durability,
    /// Required for `Relaxed`/`Strict`.  For `Ephemeral` this path is ignored
    /// and never created, opened, locked, or written.
    pub data_dir: Option<PathBuf>,
    pub global_quota: Quota,
    pub default_namespace_quota: Quota,
}

impl Default for PageStoreOptions {
    fn default() -> Self {
        Self::ephemeral()
    }
}

impl PageStoreOptions {
    /// Pure in-memory configuration. No data_dir is used.
    pub fn ephemeral() -> Self {
        Self {
            durability: Durability::Ephemeral,
            data_dir: None,
            global_quota: Quota::unlimited(),
            default_namespace_quota: Quota::unlimited(),
        }
    }

    /// Persistent configuration with explicit data directory and durability.
    /// `Relaxed` and `Strict` both require the directory; `Ephemeral` ignores it.
    pub fn persistent(data_dir: impl Into<PathBuf>, durability: Durability) -> Self {
        Self {
            durability,
            data_dir: Some(data_dir.into()),
            global_quota: Quota::unlimited(),
            default_namespace_quota: Quota::unlimited(),
        }
    }

    pub fn with_global_quota(mut self, quota: Quota) -> Self {
        self.global_quota = quota;
        self
    }

    pub fn with_default_namespace_quota(mut self, quota: Quota) -> Self {
        self.default_namespace_quota = quota;
        self
    }
}

/// Statistics snapshot of a single [`PageSpace`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageSpaceStats {
    pub class: PageClass,
    pub page_bytes: usize,
    pub capacity_pages: u32,
    pub allocated_pages: u32,
    pub free_pages: u32,
    pub retired_pages: u32,
    pub leased_pages: u32,
    pub lease_count: u32,
    pub total_leases: u64,
    pub allocated_bytes: u64,
    pub capacity_bytes: u64,
    pub reclaimed_pages: u64,
    pub retired_total: u64,
}

impl PageSpaceStats {
    pub const fn allocated(&self) -> u32 {
        self.allocated_pages
    }
    pub const fn free(&self) -> u32 {
        self.free_pages
    }
    pub const fn leased(&self) -> u32 {
        self.leased_pages
    }
    pub const fn bytes(&self) -> u64 {
        self.allocated_bytes
    }
}

/// Aggregate statistics for one [`PageClass`] across a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClassStats {
    pub class: PageClass,
    pub page_bytes: usize,
    pub spaces: u32,
    pub allocated_pages: u64,
    pub free_pages: u64,
    pub retired_pages: u64,
    pub leased_pages: u64,
    pub allocated_bytes: u64,
    pub capacity_bytes: u64,
}

impl ClassStats {
    pub(crate) const fn empty(class: PageClass) -> Self {
        Self {
            class,
            page_bytes: class.size_bytes(),
            spaces: 0,
            allocated_pages: 0,
            free_pages: 0,
            retired_pages: 0,
            leased_pages: 0,
            allocated_bytes: 0,
            capacity_bytes: 0,
        }
    }
}

/// Store-wide statistics snapshot, including per-class breakdown.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageStoreStats {
    pub durability: Durability,
    pub namespaces: u32,
    pub spaces: u32,
    pub allocated_pages: u64,
    pub free_pages: u64,
    pub retired_pages: u64,
    pub leased_pages: u64,
    pub allocated_bytes: u64,
    pub capacity_bytes: u64,
    pub global_used_pages: u64,
    pub global_used_bytes: u64,
    pub classes: [ClassStats; 4],
}

/// One operation in a multi-key atomic batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchOp {
    MetaPut {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    MetaDelete {
        key: Vec<u8>,
    },
    /// Allocate a new page; optional `init` bytes are copied into the fresh
    /// page.  The returned page ids are reported in [`CommitToken::allocated`]
    /// in the same order as `PageAlloc` operations in the batch.
    PageAlloc {
        space: String,
        init: Option<Vec<u8>>,
    },
    PageFree {
        space: String,
        page: PageId,
    },
    PageWrite {
        space: String,
        page: PageId,
        data: Vec<u8>,
    },
}

impl BatchOp {
    pub fn meta_put(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        Self::MetaPut {
            key: key.into(),
            value: value.into(),
        }
    }

    pub fn meta_delete(key: impl Into<Vec<u8>>) -> Self {
        Self::MetaDelete { key: key.into() }
    }

    pub fn page_alloc(space: impl Into<String>) -> Self {
        Self::PageAlloc {
            space: space.into(),
            init: None,
        }
    }

    pub fn page_alloc_init(space: impl Into<String>, init: impl Into<Vec<u8>>) -> Self {
        Self::PageAlloc {
            space: space.into(),
            init: Some(init.into()),
        }
    }

    pub fn page_free(space: impl Into<String>, page: PageId) -> Self {
        Self::PageFree {
            space: space.into(),
            page,
        }
    }

    pub fn page_write(space: impl Into<String>, page: PageId, data: impl Into<Vec<u8>>) -> Self {
        Self::PageWrite {
            space: space.into(),
            page,
            data: data.into(),
        }
    }
}
