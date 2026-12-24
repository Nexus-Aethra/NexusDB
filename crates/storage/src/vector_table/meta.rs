//! Persistent metadata and block-catalog encoding for vector tables.

use std::collections::BTreeMap;

use crate::extent::ExtentRef;
use crate::vector::{self, VectorDtype, VectorMetric};
use crate::wal::crc32;

use super::error::VectorTableError;
use super::ivf::{IvfListRange, IvfMeta};

const META_BLOB_MAGIC: [u8; 4] = *b"NXBM";
const META_BLOB_VERSION: u16 = 3;
const META_BLOB_VERSION_V2: u16 = 2;
const META_BLOB_VERSION_V1: u16 = 1;

/// Index family fixed when a vector table is created.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub enum VectorIndexType {
    #[default]
    Flat = 1,
    Ivf = 2,
    Hnsw = 3,
}

impl VectorIndexType {
    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "" | "flat" | "vector_flat" | "vector-flat" => Some(Self::Flat),
            "ivf" | "vector_ivf" | "vector-ivf" => Some(Self::Ivf),
            "hnsw" | "vector_hnsw" | "vector-hnsw" => Some(Self::Hnsw),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Flat => "flat",
            Self::Ivf => "ivf",
            Self::Hnsw => "hnsw",
        }
    }

    pub fn code(self) -> u8 {
        self as u8
    }

    pub fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::Flat),
            2 => Some(Self::Ivf),
            3 => Some(Self::Hnsw),
            _ => None,
        }
    }
}

/// One immutable extent in the block catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExtentDescriptor {
    pub extent: ExtentRef,
    /// Committed byte length from the start of the extent (header page included).
    pub length: u32,
    pub record_count: u32,
    pub dead_count: u32,
}

impl ExtentDescriptor {
    pub fn dead_ratio_percent(&self) -> u32 {
        if self.record_count == 0 {
            return 0;
        }
        (self.dead_count.saturating_mul(100)) / self.record_count
    }
}

/// Persistent table metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorTableMeta {
    pub dim: u32,
    pub metric: Option<VectorMetric>,
    pub dtype: VectorDtype,
    pub layout_id: u16,
    pub index_type: VectorIndexType,
    pub next_vector_id: u64,
    pub epoch: u64,
    /// Highest WAL sequence already reflected in this persisted metadata.
    pub wal_seq: u64,
    pub generation: u64,
    pub next_extent_id: u64,
    pub extents: Vec<ExtentDescriptor>,
    /// vector_id -> highest deleted/superseded generation.
    pub tombstones: BTreeMap<u64, u64>,
    /// Runs reclaimed by compaction, reusable after metadata checkpoint.
    pub free_extents: Vec<ExtentRef>,
    /// Optional static IVF sidecar metadata (derived index).
    pub ivf: Option<IvfMeta>,
}

impl VectorTableMeta {
    pub fn new(index_type: VectorIndexType) -> Self {
        Self {
            dim: 0,
            metric: None,
            dtype: VectorDtype::F32,
            layout_id: vector::LAYOUT_ID_CODE,
            index_type,
            next_vector_id: 1,
            epoch: 0,
            wal_seq: 0,
            generation: 0,
            next_extent_id: 1,
            extents: Vec::new(),
            tombstones: BTreeMap::new(),
            free_extents: Vec::new(),
            ivf: None,
        }
    }
}

fn encode_metric(metric: Option<VectorMetric>) -> u8 {
    match metric {
        None => 0,
        Some(VectorMetric::L2) => 1,
        Some(VectorMetric::InnerProduct) => 2,
        Some(VectorMetric::Cosine) => 3,
    }
}

fn decode_metric(code: u8) -> Option<Option<VectorMetric>> {
    match code {
        0 => Some(None),
        1 => Some(Some(VectorMetric::L2)),
        2 => Some(Some(VectorMetric::InnerProduct)),
        3 => Some(Some(VectorMetric::Cosine)),
        _ => None,
    }
}

pub(crate) fn push_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn push_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn read_u16(bytes: &[u8], off: usize) -> Option<u16> {
    Some(u16::from_le_bytes(
        bytes.get(off..off + 2)?.try_into().ok()?,
    ))
}

pub(crate) fn read_u32(bytes: &[u8], off: usize) -> Option<u32> {
    Some(u32::from_le_bytes(
        bytes.get(off..off + 4)?.try_into().ok()?,
    ))
}

pub(crate) fn read_u64(bytes: &[u8], off: usize) -> Option<u64> {
    Some(u64::from_le_bytes(
        bytes.get(off..off + 8)?.try_into().ok()?,
    ))
}

fn encode_extent_descriptor(out: &mut Vec<u8>, descriptor: &ExtentDescriptor) {
    descriptor.extent.encode(out);
    push_u32(out, descriptor.length);
    push_u32(out, descriptor.record_count);
    push_u32(out, descriptor.dead_count);
}

fn decode_extent_descriptor(
    body: &[u8],
    off: &mut usize,
) -> Result<ExtentDescriptor, VectorTableError> {
    let extent = ExtentRef::decode(
        body.get(*off..)
            .ok_or_else(|| VectorTableError::Corrupt("meta extent truncated".into()))?,
    )
    .ok_or_else(|| VectorTableError::Corrupt("meta extent truncated".into()))?;
    *off += ExtentRef::SERIALIZED_LEN;
    let length = read_u32(body, *off)
        .ok_or_else(|| VectorTableError::Corrupt("meta extent truncated".into()))?;
    *off += 4;
    let record_count = read_u32(body, *off)
        .ok_or_else(|| VectorTableError::Corrupt("meta extent truncated".into()))?;
    *off += 4;
    let dead_count = read_u32(body, *off)
        .ok_or_else(|| VectorTableError::Corrupt("meta extent truncated".into()))?;
    *off += 4;
    Ok(ExtentDescriptor {
        extent,
        length,
        record_count,
        dead_count,
    })
}

/// Serialize table metadata into the COW blob stored inline or in a block chain.
pub fn encode_meta_blob(meta: &VectorTableMeta) -> Vec<u8> {
    let mut out = Vec::with_capacity(88 + meta.extents.len() * 34);
    out.extend_from_slice(&META_BLOB_MAGIC);
    out.extend_from_slice(&META_BLOB_VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    push_u32(&mut out, meta.dim);
    out.push(encode_metric(meta.metric));
    out.push(match meta.dtype {
        VectorDtype::F32 => 1,
    });
    out.extend_from_slice(&meta.layout_id.to_le_bytes());
    out.push(meta.index_type.code());
    out.extend_from_slice(&[0u8; 3]);
    push_u64(&mut out, meta.next_vector_id);
    push_u64(&mut out, meta.epoch);
    push_u64(&mut out, meta.generation);
    push_u64(&mut out, meta.next_extent_id);
    push_u64(&mut out, meta.wal_seq);
    push_u32(&mut out, meta.extents.len() as u32);
    push_u32(&mut out, meta.tombstones.len() as u32);
    push_u32(&mut out, meta.free_extents.len() as u32);
    push_u32(&mut out, 0);
    for extent in &meta.extents {
        extent.extent.encode(&mut out);
        push_u32(&mut out, extent.length);
        push_u32(&mut out, extent.record_count);
        push_u32(&mut out, extent.dead_count);
    }
    for (&vector_id, &generation) in &meta.tombstones {
        push_u64(&mut out, vector_id);
        push_u64(&mut out, generation);
    }
    for extent in &meta.free_extents {
        extent.encode(&mut out);
    }
    if let Some(ivf) = &meta.ivf {
        out.push(1);
        push_u32(&mut out, ivf.nlist);
        push_u32(&mut out, ivf.nprobe);
        push_u64(&mut out, ivf.trained_epoch);
        push_u64(&mut out, ivf.indexed_vectors);
        push_u64(&mut out, ivf.indexed_digest);
        encode_extent_descriptor(&mut out, &ivf.centroid);
        push_u32(&mut out, ivf.posting_extents.len() as u32);
        push_u32(&mut out, ivf.list_dir.len() as u32);
        for descriptor in &ivf.posting_extents {
            encode_extent_descriptor(&mut out, descriptor);
        }
        for range in &ivf.list_dir {
            push_u64(&mut out, range.extent_id);
            push_u32(&mut out, range.byte_offset);
            push_u32(&mut out, range.count);
        }
    } else {
        out.push(0);
    }
    let crc = crc32(&out);
    push_u32(&mut out, crc);
    out
}

pub fn decode_meta_blob(bytes: &[u8]) -> Result<VectorTableMeta, VectorTableError> {
    if bytes.len() < 8 {
        return Err(VectorTableError::Corrupt(
            "vector meta blob too short".into(),
        ));
    }
    let stored_crc = read_u32(bytes, bytes.len() - 4).unwrap_or(0);
    if crc32(&bytes[..bytes.len() - 4]) != stored_crc {
        return Err(VectorTableError::Corrupt(
            "vector meta blob crc mismatch".into(),
        ));
    }
    let body = &bytes[..bytes.len() - 4];
    if body.len() < 4 + 2 + 2 + 4 + 1 + 1 + 2 + 1 + 3 + 32 {
        return Err(VectorTableError::Corrupt(
            "vector meta blob truncated".into(),
        ));
    }
    if body[0..4] != META_BLOB_MAGIC {
        return Err(VectorTableError::Corrupt(
            "vector meta blob magic mismatch".into(),
        ));
    }
    let version = read_u16(body, 4);
    if !matches!(
        version,
        Some(META_BLOB_VERSION) | Some(META_BLOB_VERSION_V2) | Some(META_BLOB_VERSION_V1)
    ) {
        return Err(VectorTableError::Corrupt(
            "vector meta blob version mismatch".into(),
        ));
    }
    let dim = read_u32(body, 8).unwrap_or(0);
    let metric = decode_metric(body[12])
        .ok_or_else(|| VectorTableError::Corrupt("unknown vector metric code".into()))?;
    let dtype = match body[13] {
        1 => VectorDtype::F32,
        _ => {
            return Err(VectorTableError::Corrupt(
                "unknown vector dtype code".into(),
            ));
        }
    };
    let layout_id = read_u16(body, 14).unwrap_or(0);
    let index_type = VectorIndexType::from_code(body[16])
        .ok_or_else(|| VectorTableError::Corrupt("unknown vector index type".into()))?;
    let mut off = 20;
    let next_vector_id =
        read_u64(body, off).ok_or_else(|| VectorTableError::Corrupt("meta truncated".into()))?;
    off += 8;
    let epoch = read_u64(body, off).unwrap_or(0);
    off += 8;
    let generation = read_u64(body, off).unwrap_or(0);
    off += 8;
    let next_extent_id = read_u64(body, off).unwrap_or(0);
    off += 8;
    let wal_seq = if matches!(
        version,
        Some(META_BLOB_VERSION) | Some(META_BLOB_VERSION_V2)
    ) {
        let value = read_u64(body, off)
            .ok_or_else(|| VectorTableError::Corrupt("meta wal_seq truncated".into()))?;
        off += 8;
        value
    } else {
        0
    };
    let extent_count = read_u32(body, off).unwrap_or(0) as usize;
    off += 4;
    let tombstone_count = read_u32(body, off).unwrap_or(0) as usize;
    off += 4;
    let free_count = read_u32(body, off).unwrap_or(0) as usize;
    off += 8; // free_count + reserved
    let mut extents = Vec::with_capacity(extent_count.min(1 << 20));
    for _ in 0..extent_count {
        let extent = ExtentRef::decode(
            body.get(off..)
                .ok_or_else(|| VectorTableError::Corrupt("meta truncated".into()))?,
        )
        .ok_or_else(|| VectorTableError::Corrupt("meta extent truncated".into()))?;
        off += ExtentRef::SERIALIZED_LEN;
        let length = read_u32(body, off)
            .ok_or_else(|| VectorTableError::Corrupt("meta truncated".into()))?;
        off += 4;
        let record_count = read_u32(body, off)
            .ok_or_else(|| VectorTableError::Corrupt("meta truncated".into()))?;
        off += 4;
        let dead_count = read_u32(body, off)
            .ok_or_else(|| VectorTableError::Corrupt("meta truncated".into()))?;
        off += 4;
        extents.push(ExtentDescriptor {
            extent,
            length,
            record_count,
            dead_count,
        });
    }
    let mut tombstones = BTreeMap::new();
    for _ in 0..tombstone_count {
        let vector_id = read_u64(body, off)
            .ok_or_else(|| VectorTableError::Corrupt("meta tombstone truncated".into()))?;
        off += 8;
        let generation = read_u64(body, off)
            .ok_or_else(|| VectorTableError::Corrupt("meta tombstone truncated".into()))?;
        off += 8;
        tombstones
            .entry(vector_id)
            .and_modify(|old: &mut u64| *old = (*old).max(generation))
            .or_insert(generation);
    }
    let mut free_extents = Vec::with_capacity(free_count.min(1 << 20));
    for _ in 0..free_count {
        let extent = ExtentRef::decode(
            body.get(off..)
                .ok_or_else(|| VectorTableError::Corrupt("meta free extent truncated".into()))?,
        )
        .ok_or_else(|| VectorTableError::Corrupt("meta free extent truncated".into()))?;
        off += ExtentRef::SERIALIZED_LEN;
        free_extents.push(extent);
    }
    if off > body.len() {
        return Err(VectorTableError::Corrupt(
            "vector meta blob trailing truncation".into(),
        ));
    }
    let ivf = if version == Some(META_BLOB_VERSION) {
        let marker = *body
            .get(off)
            .ok_or_else(|| VectorTableError::Corrupt("meta ivf marker truncated".into()))?;
        off += 1;
        match marker {
            0 => None,
            1 => {
                let nlist = read_u32(body, off)
                    .ok_or_else(|| VectorTableError::Corrupt("meta ivf truncated".into()))?;
                off += 4;
                let nprobe = read_u32(body, off)
                    .ok_or_else(|| VectorTableError::Corrupt("meta ivf truncated".into()))?;
                off += 4;
                let trained_epoch = read_u64(body, off)
                    .ok_or_else(|| VectorTableError::Corrupt("meta ivf truncated".into()))?;
                off += 8;
                let indexed_vectors = read_u64(body, off)
                    .ok_or_else(|| VectorTableError::Corrupt("meta ivf truncated".into()))?;
                off += 8;
                let indexed_digest = read_u64(body, off)
                    .ok_or_else(|| VectorTableError::Corrupt("meta ivf truncated".into()))?;
                off += 8;
                let centroid = decode_extent_descriptor(body, &mut off)?;
                let posting_count = read_u32(body, off)
                    .ok_or_else(|| VectorTableError::Corrupt("meta ivf truncated".into()))?
                    as usize;
                off += 4;
                let list_count = read_u32(body, off)
                    .ok_or_else(|| VectorTableError::Corrupt("meta ivf truncated".into()))?
                    as usize;
                off += 4;
                let mut posting_extents = Vec::with_capacity(posting_count.min(1 << 20));
                for _ in 0..posting_count {
                    posting_extents.push(decode_extent_descriptor(body, &mut off)?);
                }
                let mut list_dir = Vec::with_capacity(list_count.min(1 << 20));
                for _ in 0..list_count {
                    let extent_id = read_u64(body, off).ok_or_else(|| {
                        VectorTableError::Corrupt("meta ivf list truncated".into())
                    })?;
                    off += 8;
                    let byte_offset = read_u32(body, off).ok_or_else(|| {
                        VectorTableError::Corrupt("meta ivf list truncated".into())
                    })?;
                    off += 4;
                    let count = read_u32(body, off).ok_or_else(|| {
                        VectorTableError::Corrupt("meta ivf list truncated".into())
                    })?;
                    off += 4;
                    list_dir.push(IvfListRange {
                        extent_id,
                        byte_offset,
                        count,
                    });
                }
                if off > body.len() {
                    return Err(VectorTableError::Corrupt("meta ivf truncated".into()));
                }
                Some(IvfMeta {
                    nlist,
                    nprobe,
                    trained_epoch,
                    indexed_vectors,
                    indexed_digest,
                    centroid,
                    posting_extents,
                    list_dir,
                })
            }
            _ => {
                return Err(VectorTableError::Corrupt("invalid meta ivf marker".into()));
            }
        }
    } else {
        None
    };
    Ok(VectorTableMeta {
        dim,
        metric,
        dtype,
        layout_id,
        index_type,
        next_vector_id,
        epoch,
        wal_seq,
        generation,
        next_extent_id,
        extents,
        tombstones,
        free_extents,
        ivf,
    })
}
