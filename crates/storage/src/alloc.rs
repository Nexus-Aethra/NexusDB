//! Allocator 模块: VpidAllocator + PidAllocator + FreePageQueue.
//!
//! 设计 (用户敲定 2026-07-18):
//! - **单线程使用** (per-shard thread, 与 scheduler crate 同约束)
//! - 用 `Cell<u64>` / `Cell<u32>` / `Cell<u8>` / 内部 `Vec` 即可, 无需 Atomic / Mutex
//! - 调用方保证**同一时刻只有一个线程**使用 (内部 `Cell` 是 `!Sync`, 跨线程共享
//!   引用编译期即被拒; 但独占移动不会报错 — 语义上的 per-shard 所有权靠约定)
//!
//! 设计原则 (来自 plan §3.3):
//! - **Vpid 永不重用**: 一旦分配永不回收. free list 仅复用"曾经分配过"的 vpid, 不让 next_vpid 自减.
//! - **COW 重映射由 meta_cache 完成**, 而不是 vpid 被分配新值.
//! - PidAllocator 在 chunk 满 (== 64) 时返回 None, caller (ChunkWriter) 触发 rotate.
//! - PidAllocator **不**做持久化, 启动时由 recover (T7) 重建.
//!
//! ⚠️ PidAllocator 的 file_id / chunk_idx 状态**会随 rotate 改变**, 但 next_vpid 不变.
//! VpidAllocator 的 free list **不持久化** (运行期内 in-memory, 重启归零由 recover 重建).

mod free_queue;
mod pid;
mod vpid;

#[cfg(test)]
mod tests;

pub use free_queue::FreePageQueue;
pub use pid::PidAllocator;
pub use vpid::VpidAllocator;
