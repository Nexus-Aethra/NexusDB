//! T15 多层 BTree 路由: travel + insert + split propagation.
//!
//! ## 设计 (来自 plan `2026-07-20-multi-level-btree.md`)
//!
//! 升级 Table BTree 和 TableDirectory 从单 leaf page 到完整多层 B+Tree.
//! MetaPage 保持单 leaf page (DESIGN 文档明说 db < 100 够用).
//!
//! ## 路由流程
//!
//! 1. `travel_to_leaf(root_vpid, key)`: 从 root 一路 travel 到 leaf, 沿途记录
//!    `TravelPath` (栈式 `Vec<TravelStep>`). 每条 step 记录走到下一层时用的
//!    `sep_key` 和选中的 `child_vpid`. 供 split 传播时按 key 重定位.
//! 2. `btree_insert(root_vpid, key, value)`:
//!    a. travel 到 leaf
//!    b. 调 `leaf_insert` 尝试插入
//!    c. 成功 → 写回 leaf (PageWriteBatch), 返回 None (无 root split)
//!    d. `PageFull` → 调 `leaf_split` 切两半 → 创建 right vpid (`Pager::create`)
//!    e. 把 (left, right) + parent update 一次性 add 到 PageWriteBatch
//!    f. parent 满 → 继续 split, 沿 TravelPath 向上传播
//!    g. root 满 → 切 root + 创建新 root (返回 Some(new_root_vpid))
//!
//! ## PageWriteBatch 原子性 (DESIGN §3.0.5)
//!
//! 整个 split 流程 (left + right + parent update [+ grandparent + new_root])
//! 必须在**同一个** `PageWriteBatch` 内 add 完, 然后一次 submit. 防止 split
//! 半完成状态 (e.g., left split 了但 parent 没 update, 路径断裂).
//!
//! ## Travel Key Path 协议 (DESIGN §3.0.1)
//!
//! split 传播时: 用 `sep_key` 找到原 child_vpid 所在 internal entry, update
//! 其 child_vpid 为 new_right_vpid. 避免 vpid-based stack 失效 (split 后原
//! vpid 仍指向 left, 但 parent 该指向 right).
//!
//! ## 单线程假设
//!
//! 与 Pager 契约一致: BTree 路由假设 caller 串行使用 Pager (per-shard single-threaded).
//! 并发 split 由 caller 端的 TravelTree 解决 (本文件暂不直接用 TravelTree).

mod insert;
mod query;
mod scan;
mod travel;
mod types;

#[cfg(test)]
mod tests;

pub use insert::*;
pub use query::*;
pub use scan::*;
pub use travel::*;
pub use types::*;
