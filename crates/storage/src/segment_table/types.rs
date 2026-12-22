use std::io;
use std::path::Path;

use page::Vpid;

use crate::handle_table::HandleTable;
use crate::segment_store::{GcStats, SegmentStore};
use crate::table_directory::TableFormat;
use crate::vector::VectorRef;

#[derive(Debug, thiserror::Error)]
pub enum SegmentError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("btree error: {0}")]
    BTree(#[from] crate::btree::BTreeError),
    #[error("vector value requires GETVEC")]
    VectorValueRequiresGetVec,
    #[error("corrupt segment table data: {0}")]
    Corrupt(String),
    #[error("table format {actual:?} does not support vector refs")]
    UnsupportedTableFormat { actual: TableFormat },
}

impl From<SegmentError> for crate::registry::RegistryError {
    fn from(e: SegmentError) -> Self {
        match e {
            SegmentError::Io(io) => crate::registry::RegistryError::Io(io),
            other => crate::registry::RegistryError::TableOp(other.to_string()),
        }
    }
}

/// vector value 需要 payload CRC，防止 f32/metadata 比特翻转后静默改变检索结果.
pub(crate) fn payload_crc_required(value: &[u8]) -> bool {
    value.first() == Some(&crate::types::KV_TAG_VEC)
}

pub struct SegmentBackend {
    pub handles: HandleTable,
    pub segments: SegmentStore,
}

impl SegmentBackend {
    pub fn open(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let handles = HandleTable::open(&dir.join("handles"))?;
        let segments = SegmentStore::open(&dir.join("segments"))?;
        Ok(Self { handles, segments })
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.segments.sync()?;
        self.handles.sync()?;
        Ok(())
    }

    pub fn gc(&mut self) -> io::Result<GcStats> {
        self.segments.gc(&mut self.handles)
    }

    pub fn next_seq(&self) -> u64 {
        self.handles.next_seq()
    }
}

pub struct SegPutResult {
    pub new_root: Option<Vpid>,
    pub existed: bool,
    pub data_id: u64,
    pub seq: u64,
}

pub(super) fn parse_data_id(v: &[u8]) -> Result<u64, SegmentError> {
    if v.len() == VECTOR_REF_VALUE_LEN {
        return Err(SegmentError::VectorValueRequiresGetVec);
    }
    if v.len() != 8 {
        return Err(SegmentError::Corrupt(format!(
            "index value should be 8B data_id, got {}",
            v.len()
        )));
    }
    Ok(u64::from_le_bytes(v.try_into().unwrap()))
}

/// Fixed B+Tree leaf value width for a VectorArena table.
pub const VECTOR_REF_VALUE_LEN: usize = 16;

pub(crate) fn parse_vector_ref(value: &[u8]) -> Result<VectorRef, SegmentError> {
    if value.len() != VECTOR_REF_VALUE_LEN {
        return Err(SegmentError::Corrupt(format!(
            "index value should be 16B VectorRef, got {}",
            value.len()
        )));
    }
    Ok(VectorRef {
        vector_id: u64::from_le_bytes(value[0..8].try_into().unwrap()),
        generation: u64::from_le_bytes(value[8..16].try_into().unwrap()),
    })
}

pub(crate) fn encode_vector_ref(vector_ref: VectorRef) -> [u8; VECTOR_REF_VALUE_LEN] {
    let mut value = [0u8; VECTOR_REF_VALUE_LEN];
    value[0..8].copy_from_slice(&vector_ref.vector_id.to_le_bytes());
    value[8..16].copy_from_slice(&vector_ref.generation.to_le_bytes());
    value
}

pub(super) fn require_vector_arena(format: TableFormat) -> Result<(), SegmentError> {
    if matches!(format, TableFormat::Vector { .. }) {
        Ok(())
    } else {
        Err(SegmentError::UnsupportedTableFormat { actual: format })
    }
}
