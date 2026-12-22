//! T9 MetaPage: chunk 0 page 0 的 catalog 根节点.
//!
//! ## 设计 (来自 plan §Task 9)
//!
//! - **MetaPage 固定位置**: chunk 0 page 0 (vpid 0), 整个 catalog 树的根
//! - **存储内容**: db_name (UTF-8) → table_dir_root_vpid (u64) 的 BTree
//! - **复用 page crate 的 leaf item 编码** (key=value 字节), `page_type = Leaf`
//!   这样可以直接用 `leaf_insert` / `leaf_get` / `leaf_delete` API
//! - **整页重写 flush**: db 数量少 (< 100) 时整页重写性能可接受
//! - **BTreeMap 镜像**: 内存 `BTreeMap<String, u64>` 是事实源, flush 时序列化
//!
//! ## ⭐ T12.14 MetaPage 布局: page header + DbNameResolver 段 + item 区
//!
//! ```text
//! [0..40]            page header (magic + type + key_count + free_off + vpid ...)
//! [40..104]          DbNameResolver 序列化段 (固定 64B, T12.14 新增)
//! [104..PAGE_SIZE-16] item 区 (leaf BTree items, 从 offset 104 开始)
//! [PAGE_SIZE-16..]   page footer (16B, magic + version + checksum)
//! ```
//!
//! **为什么 resolver 在 [40..104]**: 必须在 page header 之后, item 区之前.
//! free_off 起点设为 104, item 编码自动从 104 开始.
//!
//! ## 单线程使用
//!
//! 沿用 `Pager` / `MetaCache` 契约, per-shard thread 单线程使用, 无锁.
//!
//! ## PageWriteBatch 集成
//!
//! MetaPage 的所有写 (add_db / remove_db / flush) **必须**走 `PageWriteBatch::submit`
//! (T9 plan 强调), 即使是单 page 修改. 实施细节在 `DbRegistry` (T11) 里统一处理,
//! 此模块只提供纯逻辑接口.

mod format;
mod page_impl;

#[cfg(test)]
mod tests;

pub use crate::types::{META_PID, META_VPID};
pub use format::{DB_ENTRY_V2_LEN, DbEntry, MetaError};
pub use page_impl::MetaPage;
