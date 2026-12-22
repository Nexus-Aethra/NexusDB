use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::path::Path;

use super::codec::seg_file_name;
use super::helpers::read_best_header;
use super::types::{MAX_CACHED_INACTIVE_SEGMENTS, SegmentHeader};

pub(super) struct CachedInactiveSegment {
    pub(super) file: std::rc::Rc<File>,
    pub(super) header: Option<SegmentHeader>,
    pub(super) last_used: u64,
}

#[derive(Default)]
pub(super) struct InactiveSegmentCache {
    pub(super) entries: HashMap<u32, CachedInactiveSegment>,
    pub(super) clock: u64,
    #[cfg(test)]
    pub(super) open_count: u64,
}

impl InactiveSegmentCache {
    pub(super) fn get_or_open(
        &mut self,
        dir: &Path,
        segment_id: u32,
    ) -> io::Result<(std::rc::Rc<File>, Option<SegmentHeader>)> {
        self.clock = self.clock.wrapping_add(1);
        if let Some(entry) = self.entries.get_mut(&segment_id) {
            entry.last_used = self.clock;
            return Ok((std::rc::Rc::clone(&entry.file), entry.header));
        }

        let file = std::rc::Rc::new(File::open(dir.join(seg_file_name(segment_id)))?);
        let header = read_best_header(file.as_ref())?;
        if self.entries.len() >= MAX_CACHED_INACTIVE_SEGMENTS
            && let Some((&oldest_id, _)) =
                self.entries.iter().min_by_key(|(_, entry)| entry.last_used)
        {
            self.entries.remove(&oldest_id);
        }
        #[cfg(test)]
        {
            self.open_count += 1;
        }
        self.entries.insert(
            segment_id,
            CachedInactiveSegment {
                file,
                header,
                last_used: self.clock,
            },
        );
        Ok((
            std::rc::Rc::clone(&self.entries.get(&segment_id).unwrap().file),
            self.entries.get(&segment_id).unwrap().header,
        ))
    }

    pub(super) fn remove(&mut self, segment_id: u32) {
        self.entries.remove(&segment_id);
    }
}
