//! PageIndex: 内存中的 cp array 镜像, 提供 O(log segments) 二分定位.
//!
//! ## 设计
//!
//! PageIndex 是从 page 字节构建的轻量快照, 持有:
//! - segments: Vec<Segment>, 每段 = { first_item_off, item_count, first_full_key }
//!
//! **关键**: cp[0] 段的第一个 item 是哨兵 (shared=0, key_unshared_len=0).
//! cp[0].item_count 包含哨兵 + 真实 items.
//! cp[0].first_item_off = PAGE_HEADER_SIZE (哨兵位置).
//!
//! segments[0] = cp[0] 段 (包含哨兵 + 真实 items, first_full_key = 空)
//! segments[1..] = cp[1..] 段 (真实 items)

mod load;
mod persist;
mod pre_split;
mod query;
#[cfg(test)]
mod tests;
mod types;

pub use pre_split::pre_split_segment;
pub(crate) use pre_split::{apply_pre_split, plan_pre_split, pre_split_fits};
pub use types::{PageIndex, Segment};
