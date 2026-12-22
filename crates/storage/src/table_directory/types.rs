use std::io;

use page::{PageType, Vpid};

use crate::btree::BTreeError;
use crate::types::is_supported_page_size;
use crate::vector_table::VectorIndexType;

/// Table storage format stored in the TableDirectory descriptor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum TableFormat {
    #[default]
    SegmentV2,
    Vector {
        index_type: VectorIndexType,
    },
}

impl TableFormat {
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "" | "segment_v2" | "segmentv2" | "segment" => Some(Self::SegmentV2),
            "vector" | "vector_flat" | "vectorflat" | "vector-arena" | "vector_arena"
            | "vectorarena" | "flat" => Some(Self::Vector {
                index_type: VectorIndexType::Flat,
            }),
            "vector_ivf" | "vectorivf" | "vector-ivf" | "ivf" => Some(Self::Vector {
                index_type: VectorIndexType::Ivf,
            }),
            "vector_hnsw" | "vectorhnsw" | "vector-hnsw" | "hnsw" => Some(Self::Vector {
                index_type: VectorIndexType::Hnsw,
            }),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::SegmentV2 => "segment_v2",
            Self::Vector { index_type } => match index_type {
                VectorIndexType::Flat => "vector_flat",
                VectorIndexType::Ivf => "vector_ivf",
                VectorIndexType::Hnsw => "vector_hnsw",
            },
        }
    }

    /// Numeric marker stored in `TableEntry::format`.
    pub fn code(self) -> u8 {
        match self {
            Self::SegmentV2 => TABLE_FORMAT_SEGMENT_V2,
            Self::Vector { index_type } => match index_type {
                VectorIndexType::Flat => TABLE_FORMAT_VECTOR_FLAT,
                VectorIndexType::Ivf => TABLE_FORMAT_VECTOR_IVF,
                VectorIndexType::Hnsw => TABLE_FORMAT_VECTOR_HNSW,
            },
        }
    }

    /// Decode a stored `TableEntry::format` marker.
    pub fn from_code(code: u8) -> Option<Self> {
        match code {
            TABLE_FORMAT_SEGMENT_V2 => Some(Self::SegmentV2),
            TABLE_FORMAT_VECTOR_FLAT => Some(Self::Vector {
                index_type: VectorIndexType::Flat,
            }),
            TABLE_FORMAT_VECTOR_IVF => Some(Self::Vector {
                index_type: VectorIndexType::Ivf,
            }),
            TABLE_FORMAT_VECTOR_HNSW => Some(Self::Vector {
                index_type: VectorIndexType::Hnsw,
            }),
            _ => None,
        }
    }
}

/// Default page size for new tables. Runtime page size remains immutable per db.
pub const TABLE_DEFAULT_PAGE_SIZE: u16 = 16 * 1024;
/// Page sizes currently supported at runtime.
pub const SUPPORTED_PAGE_SIZES: &[u16] = &[4 * 1024, 8 * 1024, 16 * 1024, 32 * 1024];

/// Table storage format markers stored in the TableDirectory BTree value.
pub const TABLE_FORMAT_SEGMENT_V2: u8 = 1;
pub const TABLE_FORMAT_VECTOR_FLAT: u8 = 2;
pub const TABLE_FORMAT_VECTOR_IVF: u8 = 3;
pub const TABLE_FORMAT_VECTOR_HNSW: u8 = 4;
/// Legacy alias for the old dual-layer arena table marker.
pub const TABLE_FORMAT_VECTOR_ARENA: u8 = TABLE_FORMAT_VECTOR_FLAT;
/// TableDirectory value: root vpid(8) + format(1) + page_size(2) + reserved(5).
pub const TABLE_ENTRY_V2_LEN: usize = 16;

/// Decoded TableDirectory entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableEntry {
    pub root_vpid: Vpid,
    pub format: u8,
    pub page_size: u16,
}

impl TableEntry {
    pub fn segment(root_vpid: Vpid, page_size: u16) -> Self {
        Self {
            root_vpid,
            format: TABLE_FORMAT_SEGMENT_V2,
            page_size,
        }
    }

    pub fn vector(root_vpid: Vpid, page_size: u16, index_type: VectorIndexType) -> Self {
        let format = TableFormat::Vector { index_type }.code();
        Self {
            root_vpid,
            format,
            page_size,
        }
    }

    pub fn vector_arena(root_vpid: Vpid, page_size: u16) -> Self {
        Self::vector(root_vpid, page_size, VectorIndexType::Flat)
    }

    pub fn table_format(&self) -> Option<TableFormat> {
        TableFormat::from_code(self.format)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut v = vec![0u8; TABLE_ENTRY_V2_LEN];
        v[0..8].copy_from_slice(&self.root_vpid.to_le_bytes());
        v[8] = self.format;
        v[9..11].copy_from_slice(&self.page_size.to_le_bytes());
        v
    }

    pub fn decode(v: &[u8]) -> Result<Self, TableDirError> {
        if v.len() != TABLE_ENTRY_V2_LEN {
            return Err(TableDirError::BadValueSize(v.len()));
        }
        let root_vpid = u64::from_le_bytes(v[0..8].try_into().unwrap());
        let format = v[8];
        let page_size = u16::from_le_bytes(v[9..11].try_into().unwrap());
        if TableFormat::from_code(format).is_none() {
            return Err(TableDirError::UnknownFormat(format));
        }
        if !is_supported_page_size(page_size as usize) {
            return Err(TableDirError::UnsupportedPageSize(page_size));
        }
        Ok(Self {
            root_vpid,
            format,
            page_size,
        })
    }
}

// =====================================================================
// TableDirectoryError
// =====================================================================

/// TableDirectory 操作错误类型.
#[derive(Debug, thiserror::Error)]
pub enum TableDirError {
    #[error("table already exists: {0}")]
    AlreadyExists(String),
    #[error("table not found: {0}")]
    NotFound(String),
    #[error("non-utf8 table name")]
    NonUtf8Name,
    #[error("table value should be 16 bytes, got {0}")]
    BadValueSize(usize),
    #[error("unknown table format: {0}")]
    UnknownFormat(u8),
    #[error("unsupported page size: {0} (supported: 4096, 8192, 16384, 32768 bytes)")]
    UnsupportedPageSize(u16),
    #[error("table directory page bad magic")]
    BadMagic,
    #[error("table directory page invalid vpid: expected {expected}, got {got}")]
    InvalidVpid { expected: u64, got: u64 },
    #[error("table directory page invalid page type: expected Leaf/Internal, got {got:?}")]
    InvalidPageType { got: PageType },
    #[error("page decode error: {0}")]
    PageDecode(String),
    #[error("page operation error: {0}")]
    PageOp(String),
    #[error("btree error: {0}")]
    BTree(#[from] BTreeError),
    #[error("io error: {0}")]
    Io(#[from] io::Error),
}

impl From<page::PageError> for TableDirError {
    fn from(e: page::PageError) -> Self {
        TableDirError::PageOp(format!("{:?}", e))
    }
}
