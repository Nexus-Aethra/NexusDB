//! Public error type for the P1 page space / transactional page store.

use super::{Durability, PageId, PageLeaseMode, SavepointId};

/// Errors returned by [`super::PageStore`] and [`super::PageSpace`].
#[derive(Debug, thiserror::Error)]
pub enum PageError {
    #[error("invalid page class size {0} (supported: 4096, 8192, 16384, 32768)")]
    InvalidPageClass(usize),
    #[error("invalid page capacity: {0}")]
    InvalidCapacity(String),
    #[error("namespace not found: {0}")]
    NamespaceNotFound(String),
    #[error("namespace already exists: {0}")]
    NamespaceAlreadyExists(String),
    #[error("namespace is dropped: {0}")]
    NamespaceDropped(String),
    #[error("page space already exists: {namespace}/{space}")]
    SpaceAlreadyExists { namespace: String, space: String },
    #[error("page space not found: {namespace}/{space}")]
    SpaceNotFound { namespace: String, space: String },
    #[error("page space is dropped: {namespace}/{space}")]
    SpaceDropped { namespace: String, space: String },
    #[error("store is closed")]
    StoreClosed,
    #[error("active handles still exist (drop PageSpace handles and leases first)")]
    ActiveHandles,
    #[error("invalid page id {0:?}")]
    InvalidPageId(PageId),
    #[error("stale page id {page:?}: current generation {actual:?}")]
    StaleGeneration { page: PageId, actual: Option<u64> },
    #[error("page {0:?} is not allocated")]
    PageNotAllocated(PageId),
    #[error("page {page:?} has {leases} active lease(s)")]
    PageLeased { page: PageId, leases: u32 },
    #[error("lease conflict on page {page:?} ({mode:?})")]
    LeaseConflict { page: PageId, mode: PageLeaseMode },
    #[error("out of pages in space {space} (capacity {capacity})")]
    OutOfPages { space: String, capacity: u32 },
    #[error(
        "quota exceeded in {scope}: requested {requested_pages} pages/{requested_bytes} bytes, used {used_pages} pages/{used_bytes} bytes, limits {limit_pages:?} pages/{limit_bytes:?} bytes"
    )]
    QuotaExceeded {
        scope: String,
        requested_pages: u64,
        requested_bytes: u64,
        used_pages: u64,
        used_bytes: u64,
        limit_pages: Option<u64>,
        limit_bytes: Option<u64>,
    },
    #[error("invalid buffer length for page {page:?}: expected {expected}, got {actual}")]
    InvalidBufferLen {
        page: PageId,
        expected: usize,
        actual: usize,
    },
    #[error("savepoint not found: {0:?}")]
    SavepointNotFound(SavepointId),
    #[error("savepoint {savepoint:?} does not belong to namespace {namespace}")]
    SavepointWrongNamespace {
        savepoint: SavepointId,
        namespace: String,
    },
    #[error("cannot drop namespace/space while savepoints are active")]
    SavepointActive,
    #[error("batch operation {index} failed: {source}")]
    BatchOpFailed {
        index: usize,
        #[source]
        source: Box<PageError>,
    },
    #[error("injected fault after batch operation {after_op}")]
    InjectedFault { after_op: usize },
    #[error("namespace generation conflict: expected {expected}, actual {actual}")]
    Conflict { expected: u64, actual: u64 },
    #[error("data_dir is required for durability mode {0:?}")]
    MissingDataDir(Durability),
    #[error("store already locked: {0}")]
    Locked(String),
    #[error("storage io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt persisted state: {0}")]
    Corrupt(String),
    #[error("unsupported persisted format version {0}")]
    UnsupportedFormat(u32),
    #[error("internal error: {0}")]
    Internal(String),
}

impl PageError {
    /// Stable machine-readable error code for logs, metrics, and API clients.
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidPageClass(_) => "INVALID_PAGE_CLASS",
            Self::InvalidCapacity(_) => "INVALID_CAPACITY",
            Self::NamespaceNotFound(_) => "NAMESPACE_NOT_FOUND",
            Self::NamespaceAlreadyExists(_) => "NAMESPACE_ALREADY_EXISTS",
            Self::NamespaceDropped(_) => "NAMESPACE_DROPPED",
            Self::SpaceAlreadyExists { .. } => "SPACE_ALREADY_EXISTS",
            Self::SpaceNotFound { .. } => "SPACE_NOT_FOUND",
            Self::SpaceDropped { .. } => "SPACE_DROPPED",
            Self::StoreClosed => "STORE_CLOSED",
            Self::ActiveHandles => "ACTIVE_HANDLES",
            Self::InvalidPageId(_) => "INVALID_PAGE_ID",
            Self::StaleGeneration { .. } => "STALE_GENERATION",
            Self::PageNotAllocated(_) => "PAGE_NOT_ALLOCATED",
            Self::PageLeased { .. } => "PAGE_LEASED",
            Self::LeaseConflict { .. } => "LEASE_CONFLICT",
            Self::OutOfPages { .. } => "OUT_OF_PAGES",
            Self::QuotaExceeded { .. } => "QUOTA_EXCEEDED",
            Self::InvalidBufferLen { .. } => "INVALID_BUFFER_LEN",
            Self::SavepointNotFound(_) => "SAVEPOINT_NOT_FOUND",
            Self::SavepointWrongNamespace { .. } => "SAVEPOINT_WRONG_NAMESPACE",
            Self::SavepointActive => "SAVEPOINT_ACTIVE",
            Self::BatchOpFailed { .. } => "BATCH_OP_FAILED",
            Self::InjectedFault { .. } => "INJECTED_FAULT",
            Self::Conflict { .. } => "CONFLICT",
            Self::MissingDataDir(_) => "MISSING_DATA_DIR",
            Self::Locked(_) => "LOCKED",
            Self::Io(_) => "IO_ERROR",
            Self::Corrupt(_) => "CORRUPT",
            Self::UnsupportedFormat(_) => "UNSUPPORTED_FORMAT",
            Self::Internal(_) => "INTERNAL",
        }
    }
}
