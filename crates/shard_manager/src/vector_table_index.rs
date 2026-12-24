//! Search over a single-layer `VectorTableSnapshot`: exact Flat scan, or
//! static IVF probing when the table has a trained sidecar.
//!
//! Blocks are read as whole contiguous extents through the existing bounded
//! host cache and asynchronous reader pool.  Active-buffer records are read
//! directly from the snapshot's in-memory bytes.

use std::collections::{HashMap, HashSet};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use storage::file_at::FileAt;
use storage::vector::{self, ArenaLocation, VectorMetric, VectorRef};
use storage::vector_cache::HostVectorCache;
use storage::vector_table::{
    ExtentDescriptor, VectorIndexType, VectorSnapshotEntry, VectorTableSnapshot,
    payload_from_active, payload_from_extent, validate_extent_bytes,
};
use storage::vector_tier::{ShardVectorStore, VectorArenaReader, VectorDirectory};

use crate::vector_index::{Candidate, ComputeBackend, IndexError, IndexSearchRequest};

#[derive(Clone)]
struct TableSearchDirectory {
    snapshot: Arc<VectorTableSnapshot>,
}

impl VectorDirectory for TableSearchDirectory {
    fn locate(&self, vector: VectorRef) -> Result<ArenaLocation, storage::vector_cache::TierError> {
        let entry = self
            .snapshot
            .entries
            .iter()
            .find(|entry| entry.vector_ref == vector)
            .ok_or(storage::vector_cache::TierError::NotFound {
                chunk: vector.vector_id,
            })?;
        Ok(ArenaLocation {
            arena_id: 0,
            extent_id: entry.extent_id,
            offset: 0,
            slot: 0,
            len: entry.payload_len,
            generation: vector.generation,
            reserved: 0,
            crc32: 0,
        })
    }

    fn epoch(&self, _vector: VectorRef) -> Option<storage::vector_cache::CommitEpoch> {
        Some(self.snapshot.epoch)
    }

    fn extent_len(&self, extent_id: storage::vector::ExtentId) -> Option<u64> {
        self.snapshot
            .extents
            .get(&extent_id)
            .map(|descriptor| descriptor.extent.byte_len() as u64)
    }

    fn cache_namespace(&self) -> u64 {
        self.snapshot.cache_namespace
    }
}

#[derive(Clone)]
struct ExtentReader {
    block_dir: PathBuf,
    extents: HashMap<u64, ExtentDescriptor>,
}

impl VectorArenaReader for ExtentReader {
    fn read_extent_sync(
        &self,
        extent_id: storage::vector::ExtentId,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        let descriptor = self.extents.get(&extent_id).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "extent not in table catalog")
        })?;
        let path = storage::extent::extent_file_path(&self.block_dir, descriptor.extent.file_id);
        let file = std::fs::File::open(path)?;
        let mut bytes = vec![0u8; len];
        let base = storage::extent::extent_file_offset(&descriptor.extent);
        file.read_exact_at(&mut bytes, base + offset)?;
        validate_extent_bytes(&bytes, &descriptor.extent)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
        Ok(bytes)
    }
}

fn tier_error(error: storage::vector_cache::TierError) -> IndexError {
    IndexError::Arena(error.to_string())
}

fn arena_error(error: storage::vector_table::VectorTableError) -> IndexError {
    IndexError::Arena(error.to_string())
}

fn candidate_score(metric: VectorMetric, distance: f32) -> f32 {
    match metric {
        VectorMetric::L2 => distance,
        VectorMetric::InnerProduct => -distance,
        VectorMetric::Cosine => 1.0 - distance,
    }
}

fn insert_candidate(best: &mut Vec<Candidate>, candidate: Candidate, k: usize) {
    let position = best
        .iter()
        .position(|existing| {
            candidate
                .distance
                .partial_cmp(&existing.distance)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| candidate.key.cmp(&existing.key))
                == std::cmp::Ordering::Less
        })
        .unwrap_or(best.len());
    best.insert(position, candidate);
    if best.len() > k {
        best.pop();
    }
}

fn decode_batch(
    payloads: &[&[u8]],
    entries: &[&VectorSnapshotEntry],
    prefix: &[u8],
    request: &IndexSearchRequest,
    backend: &dyn ComputeBackend,
    best: &mut Vec<Candidate>,
) -> Result<(), IndexError> {
    let dim = request.query.len();
    let mut values = Vec::with_capacity(payloads.len() * dim);
    let mut valid_entries = Vec::with_capacity(entries.len());
    for (payload, entry) in payloads.iter().zip(entries.iter()) {
        let view =
            vector::decode(payload).map_err(|error| IndexError::InvalidCodec(error.to_string()))?;
        if view.meta.dim as usize != dim {
            return Err(IndexError::DimensionMismatch {
                expected: view.meta.dim as usize,
                actual: dim,
            });
        }
        if let Some(metric) = view.meta.metric
            && metric != request.metric
        {
            return Err(IndexError::MetricMismatch {
                expected: metric,
                actual: request.metric,
            });
        }
        if view.values().any(|value| !value.is_finite()) {
            return Err(IndexError::NonFiniteInput);
        }
        values.extend(view.values());
        let key = entry.key.strip_prefix(prefix).ok_or_else(|| {
            IndexError::SchemaMismatch("snapshot key is outside search scope".into())
        })?;
        valid_entries.push((entry, key.to_vec()));
    }
    if valid_entries.is_empty() {
        return Ok(());
    }
    let matches = backend.top_k(
        &request.query,
        &values,
        dim,
        valid_entries.len(),
        request.metric,
    )?;
    for matched in matches {
        let Some((entry, key)) = valid_entries.get(matched.candidate_index) else {
            return Err(IndexError::InvalidComputeRequest(
                "backend returned an out-of-range candidate index".into(),
            ));
        };
        if !matched.distance.is_finite() {
            return Err(IndexError::NonFiniteDistance);
        }
        insert_candidate(
            best,
            Candidate {
                vector_id: entry.vector_ref.vector_id,
                generation: entry.vector_ref.generation,
                key: key.clone(),
                distance: matched.distance,
                score: candidate_score(request.metric, matched.distance),
            },
            request.k,
        );
    }
    Ok(())
}

/// Select candidate vector ids by probing the static IVF sidecar.
///
/// Returns `None` when the table is not IVF or has no usable trained index, in
/// which case the caller falls back to the exact Flat scan.
fn select_ivf_candidates(
    snapshot: &VectorTableSnapshot,
    request: &IndexSearchRequest,
    backend: &dyn ComputeBackend,
) -> Result<Option<HashSet<u64>>, IndexError> {
    if snapshot.index_type != VectorIndexType::Ivf {
        return Ok(None);
    }
    let Some(ivf) = snapshot.ivf.as_ref() else {
        return Ok(None);
    };
    let dim = request.query.len();
    let nlist = ivf.nlist as usize;
    if nlist == 0 || ivf.postings.len() != nlist || ivf.centroids.len() != nlist.saturating_mul(dim)
    {
        return Ok(None);
    }
    let mut scored = Vec::with_capacity(nlist);
    for list in 0..nlist {
        let start = list * dim;
        let distance = backend.distance(
            &request.query,
            &ivf.centroids[start..start + dim],
            request.metric,
        )?;
        if !distance.is_finite() {
            return Err(IndexError::NonFiniteDistance);
        }
        scored.push((distance, list));
    }
    scored.sort_by(|left, right| {
        left.0
            .partial_cmp(&right.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| left.1.cmp(&right.1))
    });
    let nprobe = (ivf.nprobe.max(1) as usize).min(nlist);
    let mut ids = HashSet::new();
    for (_, list) in scored.into_iter().take(nprobe) {
        if let Some(bucket) = ivf.postings.get(list) {
            ids.extend(bucket.iter().copied());
        }
    }
    Ok(Some(ids))
}

/// Run Flat exact search or static IVF probing over a snapshot; caller handles
/// epoch stability.
pub(crate) async fn search_snapshot(
    snapshot: &VectorTableSnapshot,
    request: &IndexSearchRequest,
    backend: Arc<dyn ComputeBackend>,
    cache: HostVectorCache,
) -> Result<Vec<Candidate>, IndexError> {
    if request.k == 0 || snapshot.entries.is_empty() {
        return Ok(Vec::new());
    }
    if request.query.is_empty() {
        return Err(IndexError::InvalidQuery("query is empty".into()));
    }
    if snapshot.dim == 0 {
        return Ok(Vec::new());
    }
    if snapshot.dim as usize != request.query.len() {
        return Err(IndexError::DimensionMismatch {
            expected: snapshot.dim as usize,
            actual: request.query.len(),
        });
    }
    if let Some(metric) = snapshot.metric
        && metric != request.metric
    {
        return Err(IndexError::MetricMismatch {
            expected: metric,
            actual: request.metric,
        });
    }
    let ivf_candidates = select_ivf_candidates(snapshot, request, backend.as_ref())?;
    let prefix = format!("vec:{}:", request.scope).into_bytes();
    let mut active_entries: Vec<&VectorSnapshotEntry> = Vec::new();
    let mut by_extent: HashMap<u64, Vec<&VectorSnapshotEntry>> = HashMap::new();
    for entry in &snapshot.entries {
        if !entry.key.starts_with(&prefix) {
            continue;
        }
        if entry.extent_id != 0
            && ivf_candidates
                .as_ref()
                .is_some_and(|ids| !ids.contains(&entry.vector_ref.vector_id))
        {
            continue;
        }
        if entry.extent_id == 0 {
            active_entries.push(entry);
        } else {
            by_extent.entry(entry.extent_id).or_default().push(entry);
        }
    }
    let mut best: Vec<Candidate> = Vec::new();
    if !active_entries.is_empty() {
        let mut payload_storage: Vec<Vec<u8>> = Vec::with_capacity(active_entries.len());
        for entry in &active_entries {
            payload_storage.push(
                payload_from_active(&snapshot.active, entry)
                    .map_err(arena_error)?
                    .to_vec(),
            );
        }
        let payload_refs: Vec<&[u8]> = payload_storage.iter().map(Vec::as_slice).collect();
        decode_batch(
            &payload_refs,
            &active_entries,
            &prefix,
            request,
            backend.as_ref(),
            &mut best,
        )?;
    }
    if !by_extent.is_empty() {
        let directory = TableSearchDirectory {
            snapshot: Arc::new(snapshot.clone()),
        };
        let reader = Arc::new(ExtentReader {
            block_dir: snapshot.block_dir.clone(),
            extents: snapshot.extents.clone(),
        });
        let store = ShardVectorStore::new_with_cache(directory, reader, cache);
        let mut extent_ids: Vec<u64> = by_extent.keys().copied().collect();
        extent_ids.sort_unstable();
        for extent_id in extent_ids {
            let entries = by_extent.remove(&extent_id).unwrap_or_default();
            let Some(descriptor) = snapshot.extents.get(&extent_id) else {
                return Err(IndexError::Arena(
                    "snapshot references missing extent".into(),
                ));
            };
            let location = ArenaLocation {
                arena_id: 0,
                extent_id,
                offset: 0,
                slot: 0,
                len: descriptor.extent.byte_len() as u32,
                generation: descriptor.extent.generation,
                reserved: 0,
                crc32: 0,
            };
            let descriptor = store.chunk_descriptor(location, 0);
            let read = store.read(descriptor).map_err(tier_error)?;
            let handle = read.await.map_err(tier_error)?;
            let bytes = handle.as_slice();
            let mut payload_storage: Vec<Vec<u8>> = Vec::with_capacity(entries.len());
            for entry in &entries {
                payload_storage.push(
                    payload_from_extent(bytes, entry)
                        .map_err(arena_error)?
                        .to_vec(),
                );
            }
            let payload_refs: Vec<&[u8]> = payload_storage.iter().map(Vec::as_slice).collect();
            decode_batch(
                &payload_refs,
                &entries,
                &prefix,
                request,
                backend.as_ref(),
                &mut best,
            )?;
        }
    }
    Ok(best)
}
