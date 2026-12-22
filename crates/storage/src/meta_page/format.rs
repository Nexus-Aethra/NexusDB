use page::{PAGE_HEADER_SIZE, PageType};

use crate::db_name_resolver::RESOLVER_HEADER_SIZE;
use crate::types::is_supported_page_size;

/// ⭐ T12.14 item 区起始偏移 = PAGE_HEADER_SIZE + RESOLVER_HEADER_SIZE.
pub(super) const META_ITEM_AREA_START: usize = PAGE_HEADER_SIZE + RESOLVER_HEADER_SIZE;

// =====================================================================
// StorageError
// =====================================================================

/// MetaPage 操作错误类型.
#[derive(Debug, thiserror::Error)]
pub enum MetaError {
    #[error("meta page bad magic")]
    BadMagic,
    #[error("meta page invalid vpid: expected {expected}, got {got}")]
    InvalidVpid { expected: u64, got: u64 },
    #[error("meta page invalid page type: expected {expected:?}, got {got:?}")]
    InvalidPageType { expected: PageType, got: PageType },
    #[error("page decode error: {0}")]
    PageDecode(String),
    #[error("db already exists: {0}")]
    AlreadyExists(String),
    #[error("non-utf8 db name")]
    NonUtf8Name,
    #[error("db value should be 16 bytes, got {0}")]
    BadValueSize(usize),
    #[error("unsupported db page size: {0}")]
    UnsupportedPageSize(u16),
    #[error("page full, cannot add more dbs (max ~2000)")]
    PageFull,
}

impl From<page::PageError> for MetaError {
    fn from(e: page::PageError) -> Self {
        MetaError::PageDecode(format!("{:?}", e))
    }
}

/// MetaPage db value: root vpid(8) + page_size(2) + reserved(6).
pub const DB_ENTRY_V2_LEN: usize = 16;

/// Persisted per-db catalog entry. Page size is selected when the db is
/// created and is immutable afterwards.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DbEntry {
    pub root_vpid: u64,
    pub page_size: u16,
}

impl DbEntry {
    pub fn new(root_vpid: u64, page_size: u16) -> Result<Self, MetaError> {
        if !is_supported_page_size(page_size as usize) {
            return Err(MetaError::UnsupportedPageSize(page_size));
        }
        Ok(Self {
            root_vpid,
            page_size,
        })
    }

    pub fn encode(&self) -> [u8; DB_ENTRY_V2_LEN] {
        let mut out = [0u8; DB_ENTRY_V2_LEN];
        out[0..8].copy_from_slice(&self.root_vpid.to_le_bytes());
        out[8..10].copy_from_slice(&self.page_size.to_le_bytes());
        out
    }

    pub fn decode(value: &[u8]) -> Result<Self, MetaError> {
        if value.len() != DB_ENTRY_V2_LEN {
            return Err(MetaError::BadValueSize(value.len()));
        }
        let root_vpid = u64::from_le_bytes(value[0..8].try_into().expect("8B"));
        let page_size = u16::from_le_bytes(value[8..10].try_into().expect("2B"));
        Self::new(root_vpid, page_size)
    }
}
