// Internal Page 操作: child 导航 + 插入 + 删除 + 分裂.
// 2026-12: 按职责拆分为子模块, 根模块保留公开 re-export.

mod create;
mod delete;
mod insert;
mod lookup;
mod split;
mod update;

pub use create::{internal_new, internal_new_sized};
pub use delete::internal_delete;
pub use insert::{internal_insert, internal_insert_or_update};
pub use lookup::{internal_child, internal_child_with_bounds};
pub use split::internal_split;
pub use update::{internal_push_back, internal_update};
