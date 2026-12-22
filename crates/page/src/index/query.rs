use super::types::{PageIndex, Segment};

impl PageIndex {
    /// 二分定位 key 应该插入的段. 返回段 idx (0-based).
    ///
    /// 语义: 找最后一个 first_full_key <= key 的段.
    /// 如果 key < segments[0].first_full_key (空), 返回 0.
    /// 如果 key >= 所有段的 first_full_key, 返回最后一个段.
    pub fn locate_segment(&self, key: &[u8]) -> usize {
        // `partition_point` would express this directly, but keeping the
        // search explicit avoids a version-dependent std API in this hot path.
        // `lo` ends one past the last segment whose first key is <= `key`.
        let mut lo = 0usize;
        let mut hi = self.segments.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.segments[mid].first_full_key.as_slice() <= key {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo.saturating_sub(1)
    }

    /// 哨兵段引用 (segments[0])
    pub fn sentinel_segment(&self) -> &Segment {
        &self.segments[0]
    }

    /// 真实 cp 段 (segments[1..])
    pub fn real_segments(&self) -> &[Segment] {
        if self.segments.len() > 1 {
            &self.segments[1..]
        } else {
            &[]
        }
    }

    /// 真实 cp 段数 (不含哨兵段)
    pub fn real_segment_count(&self) -> usize {
        if !self.segments.is_empty() {
            self.segments.len() - 1
        } else {
            0
        }
    }

    /// 根据字节偏移定位所在的段 idx.
    ///
    /// 找最后一个 `first_item_off <= off` 的段.
    /// 确保 off 落在该段的 item 范围内.
    pub fn find_segment_by_offset(&self, off: usize) -> usize {
        let mut lo = 0usize;
        let mut hi = self.segments.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.segments[mid].first_item_off as usize <= off {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo.saturating_sub(1)
    }
}
