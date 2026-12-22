use crate::dprintln;
use crate::error::PageError;

use super::types::PageIndex;

impl PageIndex {
    /// 把 PageIndex 写回 page (cp array + header.key_count).
    pub fn write_back(&self, page: &mut [u8]) -> Result<(), PageError> {
        // 写 header.key_count
        crate::header::page_set_key_count(page, self.key_count as u16);

        // 写 cp header
        let cp_count = self.segments.len();
        dprintln!(index, "[WRITE_BACK] writing {} cp segments", cp_count);
        let hdr = crate::checkpoint::CheckpointHeader {
            checkpoint_count: cp_count as u16,
            ..Default::default()
        };
        crate::checkpoint::write_checkpoint_header(page, hdr);

        // 写每个 cp segment
        for (i, seg) in self.segments.iter().enumerate() {
            dprintln!(
                index,
                "[WRITE_BACK]   cp[{}] item_count={} first_off={}",
                i,
                seg.item_count,
                seg.first_item_off
            );
            crate::checkpoint::write_checkpoint(
                page,
                i,
                crate::checkpoint::Checkpoint {
                    item_count: seg.item_count,
                    first_item_off: seg.first_item_off,
                },
            );
        }

        Ok(())
    }
}
