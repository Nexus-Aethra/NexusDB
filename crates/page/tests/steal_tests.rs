//! pre_merge 借调 (Steal/Rebalance) 的集成测试.
//!
//! 触发条件:
//! - 删除后, target_seg.item_count < MIN_PER_CHECKPOINT
//! - 有右邻
//! - total > MAX_PER_CHECKPOINT (即 left+right 超过 32)
//!
//! 测试策略: 用 `leaf_insert` / `internal_insert` 构造一个含多段的正常 page,
//! 然后在左侧段大量删除, 直到触发 steal. 验证:
//! 1. steal 确实被触发 (apply_pre_merge_steal 返回 true)
//! 2. 借调后所有 keys 仍能正确读出
//! 3. PageIndex 与 page 字节一致 (load 通过)

use page::{
    ItemKind, PageError, PageIndex, apply_pre_merge_steal, internal_delete, internal_insert,
    internal_new, leaf_delete, leaf_get, leaf_insert, leaf_new, page_free_off, page_key_count,
    page_set_vpid,
};

/// 验证 page 的 PageIndex 与字节一致: load 必须成功.
pub(crate) fn assert_page_index_loadable(page: &[u8], kind: ItemKind) {
    PageIndex::load(page, kind).expect("PageIndex::load should succeed");
}

#[path = "steal_tests/chaos_and_internal.rs"]
mod chaos_and_internal;
#[path = "steal_tests/leaf_scenarios.rs"]
mod leaf_scenarios;
#[path = "steal_tests/unit_steal.rs"]
mod unit_steal;
