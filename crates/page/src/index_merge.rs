//! PageIndex 段合并逻辑 (拆自 index.rs).
//!
//! `pre_merge_segment` / `pre_merge_segment_steal` 决定段是否可合并/借项,
//! `apply_pre_merge` / `apply_pre_merge_steal` 执行物理合并与 PageIndex 增量更新.

mod decide;
mod merge;
mod steal;
#[cfg(test)]
mod tests;

#[allow(unused_imports)]
pub use decide::{pre_merge_segment, pre_merge_segment_steal};
pub use merge::apply_pre_merge;
pub use steal::apply_pre_merge_steal;
