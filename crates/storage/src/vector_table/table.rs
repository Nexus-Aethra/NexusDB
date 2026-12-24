//! Loaded single-layer vector table state machine.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use crate::extent::{EXTENT_DATA_OFFSET, read_extent_sync};
use crate::vector::{self, VectorDtype, VectorRef};

use super::error::VectorTableError;
use super::extent_page::{VECTOR_EXTENT_CAPACITY, decode_extent_bytes};
use super::ivf::IvfState;
use super::meta::{ExtentDescriptor, VectorTableMeta};
use super::record::{VECTOR_RECORD_HEADER_LEN, encode_record, parse_record};
use super::snapshot::{VectorSnapshotEntry, VectorTableSnapshot};

static NEXT_TABLE_INCARNATION: AtomicU64 = AtomicU64::new(1);

/// Fixed timestamp-independent identity of a loaded vector table for cache keys.
fn next_incarnation() -> u64 {
    NEXT_TABLE_INCARNATION.fetch_add(1, Ordering::Relaxed)
}

/// Location of one live record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveRecord {
    pub vector_ref: VectorRef,
    /// 0 = active in-memory buffer, otherwise an extent id.
    pub extent_id: u64,
    pub record_offset: u32,
    pub payload_offset: u32,
    pub payload_len: u32,
}

/// One loaded single-layer vector table.
pub struct VectorTable {
    pub root_vpid: u64,
    pub page_size: usize,
    pub meta: VectorTableMeta,
    pub live: HashMap<Vec<u8>, LiveRecord>,
    pub active: Arc<Vec<u8>>,
    pub active_record_count: u32,
    pub active_dead_count: u32,
    pub meta_dirty: bool,
    pub incarnation: u64,
    pub block_dir: PathBuf,
    /// Prefix of `meta.free_extents` that is covered by durable metadata.
    durable_free_extent_count: usize,
    /// Optional static IVF sidecar shared with search snapshots.
    pub ivf: Option<Arc<IvfState>>,
}

impl VectorTable {
    pub fn new_loaded(
        root_vpid: u64,
        page_size: usize,
        block_dir: PathBuf,
        meta: VectorTableMeta,
        live: HashMap<Vec<u8>, LiveRecord>,
    ) -> Self {
        let durable_free_extent_count = meta.free_extents.len();
        Self {
            root_vpid,
            page_size,
            meta,
            live,
            active: Arc::new(Vec::new()),
            active_record_count: 0,
            active_dead_count: 0,
            meta_dirty: false,
            incarnation: next_incarnation(),
            block_dir,
            durable_free_extent_count,
            ivf: None,
        }
    }

    pub fn extents_map(&self) -> HashMap<u64, ExtentDescriptor> {
        self.meta
            .extents
            .iter()
            .map(|descriptor| (descriptor.extent.extent_id, *descriptor))
            .collect()
    }

    pub fn remaining_capacity(&self) -> usize {
        VECTOR_EXTENT_CAPACITY.saturating_sub(self.active.len())
    }

    /// Mark all free extents in the current metadata as durably released.
    ///
    /// Callers must invoke this only after the pager checkpoint containing the
    /// metadata that released these extents has actually completed.
    pub fn mark_free_extents_durable(&mut self) {
        self.durable_free_extent_count = self.meta.free_extents.len();
    }

    pub(crate) fn durable_free_extent_count(&self) -> usize {
        self.durable_free_extent_count
            .min(self.meta.free_extents.len())
    }

    pub(crate) fn consume_durable_free_extent(&mut self) -> Option<crate::extent::ExtentRef> {
        if self.durable_free_extent_count() == 0 {
            return None;
        }
        self.durable_free_extent_count -= 1;
        Some(self.meta.free_extents.remove(0))
    }

    pub(crate) fn return_durable_free_extent(&mut self, extent: crate::extent::ExtentRef) {
        self.meta.free_extents.insert(0, extent);
        self.durable_free_extent_count = self
            .durable_free_extent_count
            .saturating_add(1)
            .min(self.meta.free_extents.len());
    }

    pub fn record_len_for(&self, key: &[u8], payload: &[u8]) -> usize {
        let raw = VECTOR_RECORD_HEADER_LEN + key.len() + payload.len();
        raw.div_ceil(8) * 8
    }

    pub fn would_fit(&self, key: &[u8], payload: &[u8]) -> bool {
        self.record_len_for(key, payload) <= self.remaining_capacity()
    }

    fn validate_payload<'a>(
        &mut self,
        payload: &'a [u8],
    ) -> Result<vector::VectorView<'a>, VectorTableError> {
        let view =
            vector::decode(payload).map_err(|error| VectorTableError::Codec(error.to_string()))?;
        if view.meta.dim == 0 {
            return Err(VectorTableError::SchemaMismatch(
                "dimension must be greater than zero".into(),
            ));
        }
        if view.meta.dtype != VectorDtype::F32 || self.meta.dtype != VectorDtype::F32 {
            return Err(VectorTableError::SchemaMismatch(
                "only f32 vectors are supported".into(),
            ));
        }
        if view.values().any(|value| !value.is_finite()) {
            return Err(VectorTableError::NonFiniteInput);
        }
        let metric = view
            .meta
            .metric
            .ok_or_else(|| VectorTableError::SchemaMismatch("vector metric is required".into()))?;
        if self.meta.dim == 0 {
            self.meta.dim = view.meta.dim;
            self.meta.metric = Some(metric);
            self.meta.layout_id = vector::LAYOUT_ID_CODE;
            self.meta_dirty = true;
        } else {
            if self.meta.dim != view.meta.dim {
                return Err(VectorTableError::DimensionMismatch {
                    expected: self.meta.dim as usize,
                    actual: view.meta.dim as usize,
                });
            }
            if let Some(existing) = self.meta.metric
                && existing != metric
            {
                return Err(VectorTableError::MetricMismatch {
                    expected: existing,
                    actual: metric,
                });
            }
            self.meta.metric = Some(metric);
        }
        Ok(view)
    }

    fn mark_location_dead(&mut self, old: &LiveRecord) {
        if old.extent_id == 0 {
            self.active_dead_count = self.active_dead_count.saturating_add(1);
        } else if let Some(descriptor) = self
            .meta
            .extents
            .iter_mut()
            .find(|descriptor| descriptor.extent.extent_id == old.extent_id)
        {
            descriptor.dead_count = descriptor.dead_count.saturating_add(1);
        }
    }

    fn append_record_inner(
        &mut self,
        key: &[u8],
        payload: &[u8],
        vector_ref: VectorRef,
    ) -> Result<LiveRecord, VectorTableError> {
        let encoded = encode_record(key, payload, vector_ref);
        if encoded.len() > self.remaining_capacity() {
            return Err(VectorTableError::ActiveFull);
        }
        let record_offset = self.active.len();
        let payload_offset = record_offset + VECTOR_RECORD_HEADER_LEN + key.len();
        Arc::make_mut(&mut self.active).extend_from_slice(&encoded);
        self.active_record_count = self.active_record_count.saturating_add(1);
        let location = LiveRecord {
            vector_ref,
            extent_id: 0,
            record_offset: record_offset as u32,
            payload_offset: payload_offset as u32,
            payload_len: payload.len() as u32,
        };
        self.live.insert(key.to_vec(), location.clone());
        self.meta.epoch = self.meta.epoch.saturating_add(1);
        self.meta_dirty = true;
        Ok(location)
    }

    /// Insert or replace one vector.  Returns the published ref and whether an
    /// old record was superseded (soft delete).
    pub fn put(
        &mut self,
        key: &[u8],
        payload: &[u8],
    ) -> Result<(VectorRef, bool), VectorTableError> {
        if self.record_len_for(key, payload) > self.remaining_capacity() {
            return Err(VectorTableError::ActiveFull);
        }
        let view = self.validate_payload(payload)?;
        let ivf_list = self.ivf.as_ref().and_then(|ivf| {
            let metric = self.meta.metric?;
            let values: Vec<f32> = view.values().collect();
            ivf.nearest_list(&values, metric)
        });
        let old = self.live.get(key).cloned();
        let vector_ref = match &old {
            Some(old) => VectorRef {
                vector_id: old.vector_ref.vector_id,
                generation: old.vector_ref.generation.checked_add(1).ok_or_else(|| {
                    VectorTableError::Corrupt("vector generation overflow".into())
                })?,
            },
            None => {
                let vector_id = self.meta.next_vector_id;
                self.meta.next_vector_id = self
                    .meta
                    .next_vector_id
                    .checked_add(1)
                    .ok_or_else(|| VectorTableError::Corrupt("vector id overflow".into()))?;
                VectorRef {
                    vector_id,
                    generation: 1,
                }
            }
        };
        self.append_record_inner(key, payload, vector_ref)?;
        if let Some(old) = &old {
            self.mark_location_dead(old);
        }
        if let Some(list) = ivf_list
            && let Some(ivf) = &mut self.ivf
        {
            let state = Arc::make_mut(ivf);
            if let Some(bucket) = state.postings.get_mut(list) {
                bucket.push(vector_ref.vector_id);
                state.dirty = true;
            }
        }
        self.meta.wal_seq = self.meta.wal_seq.saturating_add(1);
        Ok((vector_ref, old.is_some()))
    }

    /// Replay an exact WAL put (keeps the original id/generation).
    pub fn apply_replay_put(
        &mut self,
        key: &[u8],
        payload: &[u8],
        vector_ref: VectorRef,
    ) -> Result<(), VectorTableError> {
        // A delete/tombstone for this incarnation wins over any older WAL put.
        if self
            .meta
            .tombstones
            .get(&vector_ref.vector_id)
            .is_some_and(|&tombstone_gen| vector_ref.generation <= tombstone_gen)
        {
            return Ok(());
        }
        let view = self.validate_payload(payload)?;
        if let Some(old) = self.live.get(key).cloned() {
            match old.vector_ref.vector_id.cmp(&vector_ref.vector_id) {
                std::cmp::Ordering::Greater => return Ok(()),
                std::cmp::Ordering::Equal if old.vector_ref.generation >= vector_ref.generation => {
                    return Ok(());
                }
                _ => {}
            }
            self.mark_location_dead(&old);
        }
        let ivf_list = self.ivf.as_ref().and_then(|ivf| {
            let metric = self.meta.metric?;
            let values: Vec<f32> = view.values().collect();
            ivf.nearest_list(&values, metric)
        });
        self.append_record_inner(key, payload, vector_ref)?;
        if let Some(list) = ivf_list
            && let Some(ivf) = &mut self.ivf
        {
            let state = Arc::make_mut(ivf);
            if let Some(bucket) = state.postings.get_mut(list) {
                bucket.push(vector_ref.vector_id);
                state.dirty = true;
            }
        }
        if vector_ref.vector_id >= self.meta.next_vector_id {
            self.meta.next_vector_id = vector_ref
                .vector_id
                .checked_add(1)
                .ok_or_else(|| VectorTableError::Corrupt("vector id overflow".into()))?;
        }
        Ok(())
    }

    /// Soft-delete a key by publishing a tombstone.
    pub fn delete(&mut self, key: &[u8]) -> Option<VectorRef> {
        let old = self.live.remove(key)?;
        self.mark_location_dead(&old);
        self.meta
            .tombstones
            .entry(old.vector_ref.vector_id)
            .and_modify(|generation| *generation = (*generation).max(old.vector_ref.generation))
            .or_insert(old.vector_ref.generation);
        if let Some(ivf) = &mut self.ivf {
            Arc::make_mut(ivf).dirty = true;
        }
        self.meta.epoch = self.meta.epoch.saturating_add(1);
        self.meta.wal_seq = self.meta.wal_seq.saturating_add(1);
        self.meta_dirty = true;
        Some(old.vector_ref)
    }

    pub fn apply_replay_delete(&mut self, key: &[u8], expected: VectorRef) -> bool {
        let Some(current) = self.live.get(key) else {
            return false;
        };
        if current.vector_ref != expected {
            return false;
        }
        self.delete(key).is_some()
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, VectorTableError> {
        let Some(record) = self.live.get(key) else {
            return Ok(None);
        };
        if record.extent_id == 0 {
            let start = record.payload_offset as usize;
            let end = start + record.payload_len as usize;
            if end > self.active.len() {
                return Err(VectorTableError::Corrupt(
                    "active record out of bounds".into(),
                ));
            }
            return Ok(Some(self.active[start..end].to_vec()));
        }
        let descriptor = self
            .meta
            .extents
            .iter()
            .find(|descriptor| descriptor.extent.extent_id == record.extent_id)
            .ok_or_else(|| {
                VectorTableError::Corrupt("live record references missing extent".into())
            })?;
        let bytes = read_extent_sync(&self.block_dir, &descriptor.extent)?;
        let decoded = decode_extent_bytes(&bytes, &descriptor.extent)?;
        let parsed = parse_record(
            decoded.data,
            record.record_offset as usize - EXTENT_DATA_OFFSET,
        )?;
        if parsed.vector_ref != record.vector_ref || parsed.key != key {
            return Err(VectorTableError::Corrupt(
                "record does not match live directory".into(),
            ));
        }
        Ok(Some(parsed.payload.to_vec()))
    }

    pub fn snapshot(&self, prefix: &[u8]) -> VectorTableSnapshot {
        let entries = self
            .live
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, record)| VectorSnapshotEntry {
                key: key.clone(),
                vector_ref: record.vector_ref,
                extent_id: record.extent_id,
                record_offset: record.record_offset,
                payload_offset: record.payload_offset,
                payload_len: record.payload_len,
            })
            .collect();
        VectorTableSnapshot {
            dim: self.meta.dim,
            metric: self.meta.metric,
            dtype: self.meta.dtype,
            index_type: self.meta.index_type,
            epoch: self.meta.epoch,
            generation: self.meta.generation,
            cache_namespace: self.incarnation,
            block_dir: self.block_dir.clone(),
            extents: self.extents_map(),
            entries,
            active: Arc::clone(&self.active),
            ivf: self.ivf.clone(),
        }
    }
}
