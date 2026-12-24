//! Extent codecs for IVF centroids and posting lists.

use std::collections::HashMap;
use std::path::Path;

use crate::extent::{
    EXTENT_BYTES, EXTENT_CHUNK_COUNT, EXTENT_DATA_OFFSET, ExtentAllocator, ExtentRef,
    read_extent_sync, write_extent_sync,
};
use crate::vector::VectorMetric;
use crate::vector_table::VectorTableError;
use crate::wal::crc32;

use super::super::extent_page::{build_extent_bytes, decode_extent_bytes};
use super::super::meta::{ExtentDescriptor, push_u16, push_u32, read_u16, read_u32};
use super::{
    IVF_CENTROID_HEADER_LEN, IVF_CENTROID_MAGIC, IVF_CENTROID_VERSION, IvfListRange, IvfMeta,
    IvfState,
};

fn encode_centroid_payload(state: &IvfState, metric: VectorMetric) -> Vec<u8> {
    let mut out = Vec::with_capacity(IVF_CENTROID_HEADER_LEN + state.centroids.len() * 4);
    out.extend_from_slice(&IVF_CENTROID_MAGIC);
    push_u16(&mut out, IVF_CENTROID_VERSION);
    push_u32(&mut out, state.dim);
    push_u32(&mut out, state.nlist);
    out.push(match metric {
        VectorMetric::L2 => 1,
        VectorMetric::InnerProduct => 2,
        VectorMetric::Cosine => 3,
    });
    out.extend_from_slice(&[0u8; 3]);
    for value in &state.centroids {
        out.extend_from_slice(&value.to_le_bytes());
    }
    let crc = crc32(&out);
    push_u32(&mut out, crc);
    out
}

fn decode_centroid_payload(
    bytes: &[u8],
    expected_dim: u32,
    expected_nlist: u32,
) -> Result<Vec<f32>, VectorTableError> {
    if bytes.len() < IVF_CENTROID_HEADER_LEN + 4 {
        return Err(VectorTableError::Corrupt(
            "ivf centroid payload truncated".into(),
        ));
    }
    let stored_crc = read_u32(bytes, bytes.len() - 4).unwrap_or(0);
    if crc32(&bytes[..bytes.len() - 4]) != stored_crc {
        return Err(VectorTableError::Corrupt(
            "ivf centroid payload crc mismatch".into(),
        ));
    }
    let body = &bytes[..bytes.len() - 4];
    if body[0..4] != IVF_CENTROID_MAGIC {
        return Err(VectorTableError::Corrupt(
            "ivf centroid magic mismatch".into(),
        ));
    }
    if read_u16(body, 4) != Some(IVF_CENTROID_VERSION) {
        return Err(VectorTableError::Corrupt(
            "ivf centroid version mismatch".into(),
        ));
    }
    let dim = read_u32(body, 6).unwrap_or(0);
    let nlist = read_u32(body, 10).unwrap_or(0);
    if dim != expected_dim || nlist != expected_nlist {
        return Err(VectorTableError::Corrupt(
            "ivf centroid schema mismatch".into(),
        ));
    }
    let count = nlist as usize * dim as usize;
    let start = IVF_CENTROID_HEADER_LEN;
    let end = start
        .checked_add(count * 4)
        .ok_or_else(|| VectorTableError::Corrupt("ivf centroid length overflow".into()))?;
    if end != body.len() {
        return Err(VectorTableError::Corrupt(
            "ivf centroid length mismatch".into(),
        ));
    }
    let mut values = Vec::with_capacity(count);
    for chunk in body[start..end].as_chunks::<4>().0 {
        values.push(f32::from_le_bytes(*chunk));
    }
    Ok(values)
}

/// Write centroid and posting extents and return the persisted metadata.
#[allow(clippy::too_many_arguments)]
pub fn write_ivf_extents(
    block_dir: &Path,
    allocator: &mut ExtentAllocator,
    next_extent_id: &mut u64,
    dim: u32,
    metric: VectorMetric,
    state: &IvfState,
) -> Result<IvfMeta, VectorTableError> {
    if state.dim != dim {
        return Err(VectorTableError::SchemaMismatch(
            "ivf centroid dimension mismatch".into(),
        ));
    }
    let centroid_payload = encode_centroid_payload(state, metric);
    if centroid_payload.len() > EXTENT_BYTES - EXTENT_DATA_OFFSET {
        return Err(VectorTableError::SchemaMismatch(
            "ivf centroid table exceeds one extent".into(),
        ));
    }
    // 在任何 alloc_extent 之前完成 posting 大小预检查, 保证错误路径零分配
    // (否则已分配但未提交的 extent 会永久泄漏).
    let capacity = EXTENT_BYTES - EXTENT_DATA_OFFSET;
    for bucket in &state.postings {
        if bucket.len() * 8 > capacity {
            return Err(VectorTableError::SchemaMismatch(
                "ivf posting list exceeds one extent; increase nlist".into(),
            ));
        }
    }
    let centroid_extent = alloc_extent(allocator, next_extent_id)?;
    let centroid_bytes = build_extent_bytes(&centroid_extent, &centroid_payload, state.nlist)
        .map_err(|error| VectorTableError::Corrupt(error.to_string()))?;
    write_extent_sync(block_dir, &centroid_extent, &centroid_bytes)?;
    let centroid = ExtentDescriptor {
        extent: centroid_extent,
        length: (EXTENT_DATA_OFFSET + centroid_payload.len()) as u32,
        record_count: state.nlist,
        dead_count: 0,
    };

    let mut posting_extents = Vec::new();
    let mut list_dir = Vec::with_capacity(state.nlist as usize);
    let mut current: Option<(ExtentRef, Vec<u8>, u32)> = None;
    for bucket in &state.postings {
        let bytes_len = bucket.len() * 8;
        if bytes_len > capacity {
            return Err(VectorTableError::SchemaMismatch(
                "ivf posting list exceeds one extent; increase nlist".into(),
            ));
        }
        if bytes_len == 0 {
            list_dir.push(IvfListRange {
                extent_id: 0,
                byte_offset: 0,
                count: 0,
            });
            continue;
        }
        let need_new = current
            .as_ref()
            .is_some_and(|(_, data, _)| data.len() + bytes_len > capacity);
        if need_new || current.is_none() {
            if let Some((extent, data, entries)) = current.take() {
                finish_posting_extent(block_dir, &mut posting_extents, extent, &data, entries)?;
            }
            let extent = alloc_extent(allocator, next_extent_id)?;
            current = Some((extent, Vec::new(), 0));
        }
        let (extent, data, entries) = current.as_mut().expect("posting extent exists");
        let byte_offset = data.len() as u32;
        for vector_id in bucket {
            data.extend_from_slice(&vector_id.to_le_bytes());
        }
        *entries += bucket.len() as u32;
        list_dir.push(IvfListRange {
            extent_id: extent.extent_id,
            byte_offset,
            count: bucket.len() as u32,
        });
    }
    if let Some((extent, data, entries)) = current.take() {
        finish_posting_extent(block_dir, &mut posting_extents, extent, &data, entries)?;
    }
    Ok(IvfMeta {
        nlist: state.nlist,
        nprobe: state.nprobe,
        trained_epoch: state.trained_epoch,
        indexed_vectors: state.indexed_vectors,
        indexed_digest: state.indexed_digest,
        centroid,
        posting_extents,
        list_dir,
    })
}

fn alloc_extent(
    allocator: &mut ExtentAllocator,
    next_extent_id: &mut u64,
) -> Result<ExtentRef, VectorTableError> {
    let extent_id = *next_extent_id;
    *next_extent_id = next_extent_id
        .checked_add(1)
        .ok_or_else(|| VectorTableError::Corrupt("ivf extent id overflow".into()))?;
    let mut extent = allocator.alloc(EXTENT_CHUNK_COUNT)?;
    extent.extent_id = extent_id;
    extent.generation = extent_id;
    Ok(extent)
}

fn finish_posting_extent(
    block_dir: &Path,
    posting_extents: &mut Vec<ExtentDescriptor>,
    extent: ExtentRef,
    data: &[u8],
    entries: u32,
) -> Result<(), VectorTableError> {
    let bytes = build_extent_bytes(&extent, data, entries)
        .map_err(|error| VectorTableError::Corrupt(error.to_string()))?;
    write_extent_sync(block_dir, &extent, &bytes)?;
    posting_extents.push(ExtentDescriptor {
        extent,
        length: (EXTENT_DATA_OFFSET + data.len()) as u32,
        record_count: entries,
        dead_count: 0,
    });
    Ok(())
}

pub(super) fn load_ivf_state(
    block_dir: &Path,
    meta: &IvfMeta,
    dim: u32,
) -> Result<IvfState, VectorTableError> {
    let centroid_bytes = read_extent_sync(block_dir, &meta.centroid.extent)?;
    let decoded_centroid = decode_extent_bytes(&centroid_bytes, &meta.centroid.extent)?;
    let centroids = decode_centroid_payload(decoded_centroid.data, dim, meta.nlist)?;
    let mut extent_data: HashMap<u64, Vec<u8>> = HashMap::new();
    for descriptor in &meta.posting_extents {
        let bytes = read_extent_sync(block_dir, &descriptor.extent)?;
        let decoded = decode_extent_bytes(&bytes, &descriptor.extent)?;
        extent_data.insert(descriptor.extent.extent_id, decoded.data.to_vec());
    }
    if meta.list_dir.len() != meta.nlist as usize {
        return Err(VectorTableError::Corrupt(
            "ivf list directory length mismatch".into(),
        ));
    }
    let mut postings = Vec::with_capacity(meta.nlist as usize);
    for range in &meta.list_dir {
        if range.count == 0 {
            postings.push(Vec::new());
            continue;
        }
        let data = extent_data.get(&range.extent_id).ok_or_else(|| {
            VectorTableError::Corrupt("ivf posting range references missing extent".into())
        })?;
        let start = range.byte_offset as usize;
        let end = start
            .checked_add(range.count as usize * 8)
            .ok_or_else(|| VectorTableError::Corrupt("ivf posting range overflow".into()))?;
        if end > data.len() {
            return Err(VectorTableError::Corrupt(
                "ivf posting range exceeds extent".into(),
            ));
        }
        let mut bucket = Vec::with_capacity(range.count as usize);
        for chunk in data[start..end].as_chunks::<8>().0 {
            bucket.push(u64::from_le_bytes(*chunk));
        }
        postings.push(bucket);
    }
    Ok(IvfState {
        nlist: meta.nlist,
        nprobe: meta.nprobe,
        trained_epoch: meta.trained_epoch,
        indexed_vectors: meta.indexed_vectors,
        indexed_digest: meta.indexed_digest,
        dim,
        centroids,
        postings,
        dirty: false,
    })
}
