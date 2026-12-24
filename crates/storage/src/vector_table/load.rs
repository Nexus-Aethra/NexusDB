//! Loading a vector table from metadata pages and packed extents.

use std::collections::HashMap;
use std::path::Path;

use crate::extent::{EXTENT_DATA_OFFSET, read_extent_sync};
use crate::pager::Pager;

use super::error::VectorTableError;
use super::extent_page::decode_extent_bytes;
use super::meta::decode_meta_blob;
use super::pages;
use super::record::parse_record;
use super::table::{LiveRecord, VectorTable};

impl VectorTable {
    pub async fn load(
        pager: &mut Pager,
        root_vpid: u64,
        block_dir: &Path,
    ) -> Result<Self, VectorTableError> {
        let (page_size, blob) = pages::load_meta_blob(pager, root_vpid).await?;
        let mut meta = decode_meta_blob(&blob)?;

        let mut live: HashMap<Vec<u8>, LiveRecord> = HashMap::new();
        let mut sorted = meta.extents.clone();
        sorted.sort_by_key(|d| d.extent.extent_id);
        let mut recomputed_dead = Vec::with_capacity(sorted.len());
        for descriptor in &sorted {
            let bytes = read_extent_sync(block_dir, &descriptor.extent)?;
            let decoded_extent = decode_extent_bytes(&bytes, &descriptor.extent)?;
            let mut record_count = 0u32;
            let mut offset = 0usize;
            while offset < decoded_extent.data.len() {
                let record = parse_record(decoded_extent.data, offset)?;
                record_count += 1;
                let deleted = meta
                    .tombstones
                    .get(&record.vector_ref.vector_id)
                    .is_some_and(|&tomb_gen| record.vector_ref.generation <= tomb_gen);
                if !deleted {
                    live.insert(
                        record.key.to_vec(),
                        LiveRecord {
                            vector_ref: record.vector_ref,
                            extent_id: descriptor.extent.extent_id,
                            record_offset: (EXTENT_DATA_OFFSET + offset) as u32,
                            payload_offset: (EXTENT_DATA_OFFSET
                                + offset
                                + record.payload_offset_in_record)
                                as u32,
                            payload_len: record.payload.len() as u32,
                        },
                    );
                }
                offset += record.record_len;
            }
            if decoded_extent.record_count != record_count {
                // Trust the actual record stream but flag the catalog dirty.
                recomputed_dead.push((descriptor.extent.extent_id, record_count, None));
            } else {
                recomputed_dead.push((
                    descriptor.extent.extent_id,
                    record_count,
                    Some((descriptor.length, descriptor.dead_count)),
                ));
            }
        }
        // Recompute live counts per extent and repair catalog statistics.
        let mut live_per_extent: HashMap<u64, u32> = HashMap::new();
        for record in live.values() {
            if record.extent_id != 0 {
                *live_per_extent.entry(record.extent_id).or_insert(0) += 1;
            }
        }
        let mut statistics_dirty = false;
        for descriptor in &mut meta.extents {
            let live_count = live_per_extent
                .get(&descriptor.extent.extent_id)
                .copied()
                .unwrap_or(0);
            let actual_record_count = recomputed_dead
                .iter()
                .find(|(id, _, _)| *id == descriptor.extent.extent_id)
                .map(|(_, count, _)| *count)
                .unwrap_or(descriptor.record_count);
            let dead = actual_record_count.saturating_sub(live_count);
            if descriptor.record_count != actual_record_count || descriptor.dead_count != dead {
                descriptor.record_count = actual_record_count;
                descriptor.dead_count = dead;
                statistics_dirty = true;
            }
        }
        meta.epoch = meta.epoch.saturating_add(1);
        let mut table = Self::new_loaded(root_vpid, page_size, block_dir.to_path_buf(), meta, live);
        table.meta_dirty = statistics_dirty;
        table.load_ivf()?;
        Ok(table)
    }
}
