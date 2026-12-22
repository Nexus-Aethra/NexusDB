//! T4 三层架构核心: NowChunks + WriteQueue + ChunkWriter.
//!
//! 设计 (DESIGN §4.4 + §3.2/§3.3):
//! - **NowChunks** (LSM 写缓冲): 维护一个 `HashMap<PageKey, ChunkBuf>`, 每个 ChunkBuf = 1MB 字节.
//!   `write_page(key, page_idx, data)` 把 16KB page memcpy 到 ChunkBuf 对应偏移.
//!   满了 (1MB) 或显式 `drain_dirty` 时整 chunk 移到 WriteQueue.
//! - **WriteQueue**: 排队等待落盘的 chunks. `enqueue` / `peek_pending` / `mark_completed` /
//!   `drain_completed`. 完成后调 `chunk_list.insert_from_write_queue` (T5 chunk_list).
//! - **ChunkWriter**: 持有 .block fd, 把 WriteQueue 的 chunk 用 writev + fsync 落盘.
//!   第一版用同步 std::fs IO (DESIGN §4.4 注释允许 TDD 简化). T11 polish 接 io_uring.
//!
//! **数据流**: page data → NowChunks (in-memory) → WriteQueue (pending IO) → .block on disk →
//!   chunk_list (read cache). 唯一: never NowChunks → 直接 chunk_list (写不修改旧数据, LSM).
//!

mod chunk_buf;
mod now_chunks;
mod queue;
mod writer;
mod writer_io;

#[cfg(test)]
mod tests;

pub(crate) use chunk_buf::diag_enabled;
pub use now_chunks::NowChunks;
pub use queue::{WriteHandle, WriteQueue};
pub use writer::ChunkWriter;
