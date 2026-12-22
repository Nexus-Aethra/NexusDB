//! Active-buffer sealing and metadata checkpointing.

use std::sync::Arc;

use crate::extent::{EXTENT_CHUNK_COUNT, EXTENT_DATA_OFFSET, ExtentAllocator, write_extent_sync};
use crate::pager::Pager;

use super::error::VectorTableError;
use super::extent_page::build_extent_bytes;
use super::meta::{ExtentDescriptor, encode_meta_blob};
use super::pages;
use super::table::VectorTable;

impl VectorTable {
    pub fn seal_active(
        &mut self,
        allocator: &mut ExtentAllocator,
    ) -> Result<bool, VectorTableError> {
        if self.active.is_empty() {
            return Ok(false);
        }
        let extent_id = self.meta.next_extent_id;
        self.meta.next_extent_id = self
            .meta
            .next_extent_id
            .checked_add(1)
            .ok_or_else(|| VectorTableError::Corrupt("extent id overflow".into()))?;
        let extent = match self.consume_durable_free_extent() {
            Some(free) if free.chunk_count >= EXTENT_CHUNK_COUNT => {
                let mut extent = free;
                extent.extent_id = extent_id;
                extent.generation = extent_id;
                extent.chunk_count = extent.chunk_count.max(EXTENT_CHUNK_COUNT);
                extent
            }
            Some(free) => {
                // A durable free extent that is too small stays at the front so
                // its durability bookkeeping remains aligned; allocate fresh.
                self.return_durable_free_extent(free);
                let mut allocated = allocator.alloc(EXTENT_CHUNK_COUNT)?;
                allocated.extent_id = extent_id;
                allocated.generation = extent_id;
                allocated
            }
            None => {
                let mut allocated = allocator.alloc(EXTENT_CHUNK_COUNT)?;
                allocated.extent_id = extent_id;
                allocated.generation = extent_id;
                allocated
            }
        };
        let data = self.active.as_slice();
        let bytes = build_extent_bytes(&extent, data, self.active_record_count)?;
        write_extent_sync(&self.block_dir, &extent, &bytes)?;
        for record in self.live.values_mut() {
            if record.extent_id == 0 {
                record.extent_id = extent.extent_id;
                record.record_offset += EXTENT_DATA_OFFSET as u32;
                record.payload_offset += EXTENT_DATA_OFFSET as u32;
            }
        }
        let descriptor = ExtentDescriptor {
            extent,
            length: (EXTENT_DATA_OFFSET + data.len()) as u32,
            record_count: self.active_record_count,
            dead_count: self.active_dead_count,
        };
        self.meta.extents.push(descriptor);
        self.active = Arc::new(Vec::new());
        self.active_record_count = 0;
        self.active_dead_count = 0;
        self.meta.epoch = self.meta.epoch.saturating_add(1);
        self.meta_dirty = true;
        Ok(true)
    }

    /// Persist metadata into a COW page chain or inline root page.
    pub async fn persist_meta(&mut self, pager: &mut Pager) -> Result<(), VectorTableError> {
        let blob = encode_meta_blob(&self.meta);
        pages::write_meta_blob(pager, self.root_vpid, self.page_size, &blob).await?;
        self.meta_dirty = false;
        Ok(())
    }
}
