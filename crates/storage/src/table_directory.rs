//! TableDirectory: 每 db 一棵 BTree (table_name → table_root_vpid).
//!
//! Table values are 16-byte descriptors: root vpid + format + page size.
//! Ordinary KV tables use `segment_v2`; vector tables store their fixed
//! `VectorIndexType` in the format marker and point at a `VectorMeta` root
//! page rather than a per-vector B+Tree.

use std::collections::BTreeMap;
use std::io;
use std::marker::PhantomData;

use page::{
    ItemKind, PAGE_HEADER_SIZE, PageType, Vpid, decode_item, leaf_new_sized, page_check_magic,
    page_type,
};

use crate::btree::BTreeError;
use crate::pager::Pager;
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

// =====================================================================
// TableDirectory
// =====================================================================

pub struct TableDirectory {
    /// TableDirectory BTree 的 root vpid (对应一个 leaf page).
    pub root_vpid: Vpid,
    /// Immutable page size inherited from the owning db.
    pub page_size: u16,
    _not_send_sync: PhantomData<*mut Pager>,
}

impl TableDirectory {
    pub async fn create_new(pager: &mut Pager, page_size: u16) -> Result<Self, TableDirError> {
        if !is_supported_page_size(page_size as usize) {
            return Err(TableDirError::UnsupportedPageSize(page_size));
        }
        let page = leaf_new_sized(page_size as usize);
        let vpid = pager
            .create(crate::page_pool::PageBuf::from_vec(page))
            .await?;
        Ok(Self {
            root_vpid: vpid,
            page_size,
            _not_send_sync: PhantomData,
        })
    }

    pub async fn open(root_vpid: Vpid, pager: &mut Pager) -> Result<Self, TableDirError> {
        let page = pager.read(root_vpid).await?;
        page_check_magic(&page).map_err(|_| TableDirError::BadMagic)?;
        let v = page::page_vpid(&page);
        if v != root_vpid {
            return Err(TableDirError::InvalidVpid {
                expected: root_vpid,
                got: v,
            });
        }
        let pt = page_type(&page);
        if pt != PageType::Leaf && pt != PageType::Internal {
            return Err(TableDirError::InvalidPageType { got: pt });
        }
        let page_size = page.len() as u16;
        if !is_supported_page_size(page_size as usize) {
            return Err(TableDirError::UnsupportedPageSize(page_size));
        }
        Ok(Self {
            root_vpid,
            page_size,
            _not_send_sync: PhantomData,
        })
    }

    pub async fn create_table(
        &mut self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Vpid, TableDirError> {
        let page_size = self.page_size;
        self.create_table_segment(pager, name, page_size).await
    }

    pub async fn create_table_segment(
        &mut self,
        pager: &mut Pager,
        name: &str,
        page_size: u16,
    ) -> Result<Vpid, TableDirError> {
        self.create_table_with_format(pager, name, page_size, TableFormat::SegmentV2)
            .await
    }

    pub async fn create_table_vector(
        &mut self,
        pager: &mut Pager,
        name: &str,
        page_size: u16,
        index_type: VectorIndexType,
    ) -> Result<Vpid, TableDirError> {
        self.create_table_with_format(pager, name, page_size, TableFormat::Vector { index_type })
            .await
    }

    /// Legacy helper name retained for low-level tests.
    pub async fn create_table_vector_arena(
        &mut self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Vpid, TableDirError> {
        let page_size = self.page_size;
        self.create_table_vector(pager, name, page_size, VectorIndexType::Flat)
            .await
    }

    async fn create_table_with_format(
        &mut self,
        pager: &mut Pager,
        name: &str,
        page_size: u16,
        format: TableFormat,
    ) -> Result<Vpid, TableDirError> {
        use crate::btree::btree_insert;
        if !is_supported_page_size(page_size as usize) {
            return Err(TableDirError::UnsupportedPageSize(page_size));
        }
        if page_size != self.page_size {
            return Err(TableDirError::PageOp(format!(
                "table page size {page_size} does not match db page size {}",
                self.page_size
            )));
        }
        if self.get_table_entry(pager, name).await?.is_some() {
            return Err(TableDirError::AlreadyExists(name.to_string()));
        }
        let root_page = match format {
            TableFormat::SegmentV2 => leaf_new_sized(self.page_size as usize),
            TableFormat::Vector { index_type } => {
                crate::vector_table::initial_vector_meta_page(self.page_size as usize, index_type)
            }
        };
        let table_root_vpid = pager
            .create(crate::page_pool::PageBuf::from_vec(root_page))
            .await?;
        let entry = match format {
            TableFormat::SegmentV2 => TableEntry::segment(table_root_vpid, page_size),
            TableFormat::Vector { index_type } => {
                TableEntry::vector(table_root_vpid, page_size, index_type)
            }
        };
        if let Some(new_root) =
            btree_insert(pager, self.root_vpid, name.as_bytes(), &entry.encode()).await?
        {
            self.root_vpid = new_root;
        }
        Ok(table_root_vpid)
    }

    pub async fn drop_table(
        &mut self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<bool, TableDirError> {
        use crate::btree::btree_delete;
        let existed = btree_delete(pager, self.root_vpid, name.as_bytes()).await?;
        Ok(existed)
    }

    pub async fn get_table_entry(
        &self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Option<TableEntry>, TableDirError> {
        use crate::btree::btree_lookup;
        let value = btree_lookup(pager, self.root_vpid, name.as_bytes()).await?;
        match value {
            Some(v) => Ok(Some(TableEntry::decode(&v)?)),
            None => Ok(None),
        }
    }

    pub async fn get_table(
        &self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Option<Vpid>, TableDirError> {
        Ok(self
            .get_table_entry(pager, name)
            .await?
            .map(|e| e.root_vpid))
    }

    pub async fn update_table(
        &mut self,
        pager: &mut Pager,
        name: &str,
        new_root_vpid: Vpid,
    ) -> Result<bool, TableDirError> {
        use crate::btree::{btree_lookup, btree_update};
        let old = btree_lookup(pager, self.root_vpid, name.as_bytes()).await?;
        let Some(old_bytes) = old else {
            return Ok(false);
        };
        let mut entry = TableEntry::decode(&old_bytes)?;
        entry.root_vpid = new_root_vpid;
        let updated = btree_update(pager, self.root_vpid, name.as_bytes(), &entry.encode()).await?;
        Ok(updated)
    }

    /// Replace a complete table descriptor (format and root).
    pub async fn update_table_entry(
        &mut self,
        pager: &mut Pager,
        name: &str,
        entry: TableEntry,
    ) -> Result<bool, TableDirError> {
        use crate::btree::btree_update;
        Ok(btree_update(pager, self.root_vpid, name.as_bytes(), &entry.encode()).await?)
    }

    pub async fn list_tables(&self, pager: &mut Pager) -> Result<Vec<String>, TableDirError> {
        use crate::btree::btree_collect_leaves;
        let leaves = btree_collect_leaves(pager, self.root_vpid).await?;
        let mut tables = BTreeMap::new();
        for leaf_vpid in leaves {
            let page = pager.read(leaf_vpid).await?;
            let _idx = page::PageIndex::load(&page, ItemKind::Leaf)
                .map_err(|e| TableDirError::PageDecode(format!("PageIndex::load: {:?}", e)))?;
            let mut prev_key: Vec<u8> = Vec::new();
            let mut off = PAGE_HEADER_SIZE;
            let free = page::page_free_off(&page) as usize;
            let mut i = 0;
            while off < free {
                let (item, n) = decode_item(&page, off, ItemKind::Leaf)
                    .map_err(|e| TableDirError::PageDecode(format!("decode_item: {:?}", e)))?;
                let full = item.full_key(&prev_key)?;
                if i > 0 {
                    TableEntry::decode(item.value)?;
                    let name =
                        String::from_utf8(full.clone()).map_err(|_| TableDirError::NonUtf8Name)?;
                    tables.insert(name, ());
                }
                prev_key = full;
                off += n;
                i += 1;
            }
        }
        Ok(tables.into_keys().collect())
    }

    pub async fn table_count(&self, pager: &mut Pager) -> Result<usize, TableDirError> {
        Ok(self.list_tables(pager).await?.len())
    }

    pub async fn flush(&self, pager: &mut Pager) -> Result<(), TableDirError> {
        pager.flush().await?;
        Ok(())
    }
}

impl std::fmt::Debug for TableDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableDirectory")
            .field("root_vpid", &self.root_vpid)
            .field("page_size", &self.page_size)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_format_roundtrips_segment_and_vector_index_types() {
        assert_eq!(TableFormat::default(), TableFormat::SegmentV2);
        assert_eq!(
            TableFormat::parse("segment_v2"),
            Some(TableFormat::SegmentV2)
        );
        assert_eq!(
            TableFormat::parse("vector"),
            Some(TableFormat::Vector {
                index_type: VectorIndexType::Flat
            })
        );
        assert_eq!(
            TableFormat::parse("vector_ivf"),
            Some(TableFormat::Vector {
                index_type: VectorIndexType::Ivf
            })
        );
        assert_eq!(
            TableFormat::parse("hnsw"),
            Some(TableFormat::Vector {
                index_type: VectorIndexType::Hnsw
            })
        );
        assert_eq!(TableFormat::parse("legacy"), None);
        for format in [
            TableFormat::SegmentV2,
            TableFormat::Vector {
                index_type: VectorIndexType::Flat,
            },
            TableFormat::Vector {
                index_type: VectorIndexType::Ivf,
            },
            TableFormat::Vector {
                index_type: VectorIndexType::Hnsw,
            },
        ] {
            assert_eq!(TableFormat::from_code(format.code()), Some(format));
            assert_eq!(TableFormat::parse(format.as_str()), Some(format));
        }
        assert_eq!(TableFormat::from_code(0), None);
    }

    #[test]
    fn table_entry_roundtrip_and_rejects_unknown_values() {
        let entry = TableEntry::segment(42, 8192);
        let encoded = entry.encode();
        assert_eq!(encoded.len(), TABLE_ENTRY_V2_LEN);
        assert_eq!(TableEntry::decode(&encoded).unwrap(), entry);

        let vector_entry = TableEntry::vector(43, 8192, VectorIndexType::Ivf);
        let vector_encoded = vector_entry.encode();
        assert_eq!(vector_encoded[8], TABLE_FORMAT_VECTOR_IVF);
        assert_eq!(TableEntry::decode(&vector_encoded).unwrap(), vector_entry);

        assert!(matches!(
            TableEntry::decode(&42u64.to_le_bytes()),
            Err(TableDirError::BadValueSize(8))
        ));
        let mut unknown = encoded.clone();
        unknown[8] = 0;
        assert!(matches!(
            TableEntry::decode(&unknown),
            Err(TableDirError::UnknownFormat(0))
        ));
        let mut bad_size = encoded;
        bad_size[9..11].copy_from_slice(&0u16.to_le_bytes());
        assert!(matches!(
            TableEntry::decode(&bad_size),
            Err(TableDirError::UnsupportedPageSize(0))
        ));
    }
}
