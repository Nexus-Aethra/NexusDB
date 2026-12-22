//! Incremental dead-block compaction for vector tables.

use crate::extent::{
    EXTENT_CHUNK_COUNT, EXTENT_DATA_OFFSET, ExtentAllocator, read_extent_sync, write_extent_sync,
};
use crate::vector::VectorRef;

use super::error::VectorTableError;
use super::extent_page::{VECTOR_EXTENT_CAPACITY, build_extent_bytes, decode_extent_bytes};
use super::meta::ExtentDescriptor;
use super::record::{VECTOR_RECORD_HEADER_LEN, encode_record, parse_record};
use super::table::{LiveRecord, VectorTable};

struct PendingRecord {
    key: Vec<u8>,
    vector_ref: VectorRef,
    encoded: Vec<u8>,
    payload_offset_in_record: u32,
    payload_len: u32,
}

struct PlacedRecord {
    key: Vec<u8>,
    vector_ref: VectorRef,
    record_offset: usize,
    payload_offset: u32,
    payload_len: u32,
}

/// Result of an incremental compaction pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VectorCompactionStats {
    pub extents_rewritten: usize,
    pub records_rewritten: usize,
    pub dead_records_removed: usize,
    pub bytes_reclaimed: u64,
}

impl VectorTable {
    pub fn needs_compaction(&self, threshold_percent: u32) -> bool {
        self.meta.extents.iter().any(|descriptor| {
            descriptor.dead_count > 0 && descriptor.dead_ratio_percent() >= threshold_percent
        })
    }

    /// Rewrite only extents whose dead ratio crosses the threshold.
    pub fn compact(
        &mut self,
        allocator: &mut ExtentAllocator,
        threshold_percent: u32,
    ) -> Result<VectorCompactionStats, VectorTableError> {
        if !self.active.is_empty() {
            self.seal_active(allocator)?;
        }
        let dirty_ids: Vec<u64> = self
            .meta
            .extents
            .iter()
            .filter(|descriptor| {
                descriptor.dead_count > 0
                    && (descriptor.dead_ratio_percent() >= threshold_percent
                        || descriptor.dead_count >= descriptor.record_count)
            })
            .map(|descriptor| descriptor.extent.extent_id)
            .collect();
        if dirty_ids.is_empty() {
            return Ok(VectorCompactionStats::default());
        }
        let mut stats = VectorCompactionStats::default();
        let mut pending: Vec<PendingRecord> = Vec::new();
        let mut removed_extents = Vec::new();
        for descriptor in self.meta.extents.clone() {
            if !dirty_ids.contains(&descriptor.extent.extent_id) {
                continue;
            }
            let bytes = read_extent_sync(&self.block_dir, &descriptor.extent)?;
            let decoded = decode_extent_bytes(&bytes, &descriptor.extent)?;
            let mut offset = 0usize;
            while offset < decoded.data.len() {
                let record = parse_record(decoded.data, offset)?;
                let live_here = self.live.get(record.key).is_some_and(|live| {
                    live.extent_id == descriptor.extent.extent_id
                        && live.vector_ref == record.vector_ref
                        && live.record_offset == (EXTENT_DATA_OFFSET + offset) as u32
                });
                if live_here {
                    let encoded = encode_record(record.key, record.payload, record.vector_ref);
                    let payload_offset = VECTOR_RECORD_HEADER_LEN + record.key.len();
                    pending.push(PendingRecord {
                        key: record.key.to_vec(),
                        vector_ref: record.vector_ref,
                        encoded,
                        payload_offset_in_record: payload_offset as u32,
                        payload_len: record.payload.len() as u32,
                    });
                } else {
                    stats.dead_records_removed += 1;
                }
                offset += record.record_len;
            }
            removed_extents.push(descriptor);
        }
        if removed_extents.is_empty() {
            return Ok(stats);
        }

        // Write live records into fresh extents while leaving the old metadata
        // authoritative until checkpoint.
        let mut cursor = 0usize;
        while cursor < pending.len() {
            let mut builder = Vec::new();
            let mut slice: Vec<PlacedRecord> = Vec::new();
            while cursor < pending.len() {
                let record_len = pending[cursor].encoded.len();
                if builder.len() + record_len > VECTOR_EXTENT_CAPACITY {
                    break;
                }
                let record_offset = EXTENT_DATA_OFFSET + builder.len();
                let payload_offset =
                    (record_offset as u32) + pending[cursor].payload_offset_in_record;
                builder.extend_from_slice(&pending[cursor].encoded);
                slice.push(PlacedRecord {
                    key: pending[cursor].key.clone(),
                    vector_ref: pending[cursor].vector_ref,
                    record_offset,
                    payload_offset,
                    payload_len: pending[cursor].payload_len,
                });
                cursor += 1;
            }
            if builder.is_empty() {
                return Err(VectorTableError::Corrupt(
                    "record larger than extent".into(),
                ));
            }
            let extent_id = self.meta.next_extent_id;
            self.meta.next_extent_id += 1;
            let mut extent = allocator.alloc(EXTENT_CHUNK_COUNT)?;
            extent.extent_id = extent_id;
            extent.generation = extent_id;
            let bytes = build_extent_bytes(&extent, &builder, slice.len() as u32)?;
            write_extent_sync(&self.block_dir, &extent, &bytes)?;
            let records_in_extent = slice.len() as u32;
            for placed in slice {
                self.live.insert(
                    placed.key,
                    LiveRecord {
                        vector_ref: placed.vector_ref,
                        extent_id,
                        record_offset: placed.record_offset as u32,
                        payload_offset: placed.payload_offset,
                        payload_len: placed.payload_len,
                    },
                );
                stats.records_rewritten += 1;
            }
            self.meta.extents.push(ExtentDescriptor {
                extent,
                length: (EXTENT_DATA_OFFSET + builder.len()) as u32,
                record_count: records_in_extent,
                dead_count: 0,
            });
        }
        for descriptor in removed_extents {
            stats.extents_rewritten += 1;
            stats.bytes_reclaimed += descriptor.extent.byte_len() as u64;
            self.meta
                .extents
                .retain(|entry| entry.extent.extent_id != descriptor.extent.extent_id);
            self.meta.free_extents.push(descriptor.extent);
        }
        self.meta.epoch = self.meta.epoch.saturating_add(1);
        self.meta.generation = self.meta.generation.saturating_add(1);
        self.meta_dirty = true;
        Ok(stats)
    }
}
