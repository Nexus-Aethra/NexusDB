//! `VectorTable` integration for the static IVF sidecar.

use std::sync::Arc;

use crate::extent::{ExtentAllocator, read_extent_sync};
use crate::vector::{self, VectorMetric};

use super::super::error::VectorTableError;
use super::super::extent_page::decode_extent_bytes;
use super::super::record::parse_record;
use super::super::table::VectorTable;
use super::codec::{load_ivf_state, write_ivf_extents};
use super::kmeans::train_ivf;
use super::{IvfTrainSummary, live_digest};

impl VectorTable {
    /// Collect all live `(vector_id, values)` pairs from active and sealed extents.
    pub fn collect_live_vectors(&self) -> Result<Vec<(u64, Vec<f32>)>, VectorTableError> {
        let mut vectors = Vec::with_capacity(self.live.len());
        let mut offset = 0usize;
        while offset < self.active.len() {
            let record = parse_record(&self.active, offset)?;
            if self
                .live
                .get(record.key)
                .is_some_and(|live| live.vector_ref == record.vector_ref)
            {
                let view = vector::decode(record.payload)
                    .map_err(|error| VectorTableError::Codec(error.to_string()))?;
                vectors.push((record.vector_ref.vector_id, view.to_vec()));
            }
            offset += record.record_len;
        }
        for descriptor in &self.meta.extents {
            let bytes = read_extent_sync(&self.block_dir, &descriptor.extent)?;
            let decoded = decode_extent_bytes(&bytes, &descriptor.extent)?;
            let mut offset = 0usize;
            while offset < decoded.data.len() {
                let record = parse_record(decoded.data, offset)?;
                if self
                    .live
                    .get(record.key)
                    .is_some_and(|live| live.vector_ref == record.vector_ref)
                {
                    let view = vector::decode(record.payload)
                        .map_err(|error| VectorTableError::Codec(error.to_string()))?;
                    vectors.push((record.vector_ref.vector_id, view.to_vec()));
                }
                offset += record.record_len;
            }
        }
        Ok(vectors)
    }

    /// Load the persisted IVF sidecar after the live directory is built.
    pub fn load_ivf(&mut self) -> Result<(), VectorTableError> {
        let Some(ivf_meta) = self.meta.ivf.clone() else {
            self.ivf = None;
            return Ok(());
        };
        let dim = self.meta.dim;
        match load_ivf_state(&self.block_dir, &ivf_meta, dim) {
            Ok(mut state) => {
                let digest = live_digest(&self.live);
                if state.indexed_digest != digest || state.indexed_vectors != self.live.len() as u64
                {
                    let vectors = self.collect_live_vectors()?;
                    let metric = self.meta.metric.unwrap_or(VectorMetric::L2);
                    state.rebuild_postings(&vectors, metric);
                    state.indexed_vectors = self.live.len() as u64;
                    state.indexed_digest = digest;
                    self.meta_dirty = true;
                }
                self.ivf = Some(Arc::new(state));
            }
            Err(error @ VectorTableError::Io(_)) => {
                // 瞬时 IO 错误不能当成索引损坏: 保留 meta.ivf, 向上透传,
                // 避免下次 flush 将 ivf=None 永久落盘.
                return Err(error);
            }
            Err(_) => {
                // The index is derived: a corrupt/stale sidecar degrades to Flat.
                self.ivf = None;
                self.meta.ivf = None;
                self.meta_dirty = true;
            }
        }
        Ok(())
    }

    /// Train (or retrain) the static IVF index in memory and write its extents.
    pub fn train_ivf_in_place(
        &mut self,
        allocator: &mut ExtentAllocator,
        requested_nlist: u32,
        requested_nprobe: u32,
    ) -> Result<IvfTrainSummary, VectorTableError> {
        if self.meta.index_type != super::super::meta::VectorIndexType::Ivf {
            return Err(VectorTableError::SchemaMismatch(
                "table index_type is not ivf".into(),
            ));
        }
        let dim = self.meta.dim;
        let metric = self.meta.metric.ok_or_else(|| {
            VectorTableError::SchemaMismatch("vector schema is not initialized".into())
        })?;
        if dim == 0 {
            return Err(VectorTableError::SchemaMismatch(
                "vector dimension must be greater than zero".into(),
            ));
        }
        let vectors = self.collect_live_vectors()?;
        let mut state = train_ivf(
            &vectors,
            dim as usize,
            metric,
            requested_nlist,
            requested_nprobe,
        )?;
        state.trained_epoch = self.meta.epoch;
        state.indexed_vectors = self.live.len() as u64;
        state.indexed_digest = live_digest(&self.live);
        let mut next_extent_id = self.meta.next_extent_id;
        let new_meta = write_ivf_extents(
            &self.block_dir,
            allocator,
            &mut next_extent_id,
            dim,
            metric,
            &state,
        )?;
        if let Some(old) = self.meta.ivf.take() {
            self.meta.free_extents.push(old.centroid.extent);
            for descriptor in old.posting_extents {
                self.meta.free_extents.push(descriptor.extent);
            }
        }
        self.meta.next_extent_id = next_extent_id;
        self.meta.ivf = Some(new_meta);
        self.ivf = Some(Arc::new(state));
        self.meta_dirty = true;
        let summary = IvfTrainSummary {
            nlist: self.ivf.as_ref().map_or(0, |ivf| ivf.nlist),
            nprobe: self.ivf.as_ref().map_or(0, |ivf| ivf.nprobe),
            indexed_vectors: self.live.len() as u64,
        };
        Ok(summary)
    }

    /// Persist dirty posting lists before the meta blob is written.
    pub fn persist_ivf_if_dirty(
        &mut self,
        allocator: &mut ExtentAllocator,
    ) -> Result<bool, VectorTableError> {
        if self.meta.index_type != super::super::meta::VectorIndexType::Ivf {
            return Ok(false);
        }
        let dirty = self.ivf.as_ref().is_some_and(|ivf| ivf.dirty);
        if !dirty {
            return Ok(false);
        }
        let metric = self.meta.metric.unwrap_or(VectorMetric::L2);
        let dim = self.meta.dim;
        let live_ids = self.live.len() as u64;
        let digest = live_digest(&self.live);
        let state = Arc::make_mut(self.ivf.as_mut().expect("checked dirty"));
        state.prune_postings(&self.live);
        state.indexed_vectors = live_ids;
        state.indexed_digest = digest;
        let mut next_extent_id = self.meta.next_extent_id;
        let new_meta = write_ivf_extents(
            &self.block_dir,
            allocator,
            &mut next_extent_id,
            dim,
            metric,
            state,
        )?;
        if let Some(old) = self.meta.ivf.take() {
            self.meta.free_extents.push(old.centroid.extent);
            for descriptor in old.posting_extents {
                self.meta.free_extents.push(descriptor.extent);
            }
        }
        self.meta.next_extent_id = next_extent_id;
        self.meta.ivf = Some(new_meta);
        state.dirty = false;
        self.meta_dirty = true;
        Ok(true)
    }
}
