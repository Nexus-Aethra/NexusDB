// Leaf Page 操作: get / insert / delete / split.
// 2026-12: 按职责拆分为子模块, 根模块保留公开 re-export.

mod create;
mod delete;
mod get;
mod insert;
mod push_back;
mod update;

pub(crate) use create::init_sentinel;
pub use create::{leaf_new, leaf_new_sized};
pub use delete::leaf_delete;
pub(crate) use get::reconstruct_key_before;
pub use get::{leaf_get, leaf_get_with, leaf_scan_from};
pub use insert::leaf_insert;
pub use push_back::leaf_push_back;
pub use update::{leaf_update, leaf_update_with};
