//! ⭐ G1: chunk/block 活性统计 (GC 基础).
//!
//! 设计 (2026-07-27, GC plan G1):
//! - **纯内存**: 每 chunk 1B 活页计数 (0..=PAGES_PER_CHUNK) 平坦数组 +
//!   按 file_id 聚合的 block 活跃 chunk 计数. 不持久化.
//! - **重启反推**: `rebuild_from_meta` 遍历全量平坦 meta (v3), 按 pid 聚合
//!   重建 live count / free_chunks — 与持久化 system table 相比零一致性负担.
//! - **延迟释放**: compact 提交后 src chunk 先进 `pending_free`, meta window
//!   确认落盘 (`complete_meta_flush` 全确认点) 才 `promote` 到 `free_chunks`
//!   可复用 — 封死 "meta 落后窗口内 chunk 被复用" 的 recover 窗口.
//! - 维护点在写路径 (COW/delete/compact); 读 page 不影响活性.

mod free_list;
mod picker;
mod state;

#[cfg(test)]
mod tests;

pub use state::ChunkLiveness;
