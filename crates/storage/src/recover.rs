//! T7 recover: 启动时从 .block 扫描重建 MetaCache + Allocator 状态 (DESIGN §4.7).
//!
//! 流程 (DESIGN §3.0.3 union 语义):
//! 1. **加载 page.mate** 进 MetaCache 作为初值 (可能 stale).
//! 2. **扫描 .block 文件** (按 file_id 升序), 对每个 page 读 header 找 vpid.
//! 3. 把找到的 (vpid, pid) 写入 MetaCache (覆盖 mate 同 vpid 条目).
//! 4. 推导 alloc 状态: max_vpid, last_pid (max file_id/chunk_idx/page_idx).
//!
//! ## page header layout (DESIGN §4.2.3)
//!
//! - [0x00..0x04] magic "LCBP"
//! - [0x04]       page_type (1=Meta, 2=Internal, 3=Leaf)
//! - [0x14..0x18] version (4B LE)
//! - [0x18..0x20] vpid (8B LE)
//!
//! recover 扫 .block 时跳过:
//! - 无 magic 的 page (空 page 或损坏)
//! - page_type 越界的 page (corrupted)
//!
//! 遇到第一个 invalid page 停止扫描该 block (TDD 简化, T11 polish 加 union 容错).
//!
//! ## 单线程使用
//!
//! recover 调用方保证单线程使用 (per-shard thread), 沿用 MetaCache 契约.

mod driver;
mod scan;
mod types;

#[cfg(test)]
mod tests;

pub use driver::{
    recover, recover_for_shard, recover_for_shard_with_log, recover_with_log, shard_dir_path,
};
pub use types::RecoveredState;
