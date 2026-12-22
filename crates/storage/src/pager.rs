//! T6 Pager: read / create / write_batch / flush 派发器.
//!
//! 设计 (DESIGN §4.5 + plan §3.0/§3.0.4/§3.0.5):
//! - **三源查找**: `read` 按 `nowchunks > WriteQueue > chunk_list > disk` 顺序找 page.
//! - **写路径**: `create` / `take_page_for_write` / `new_write_batch().submit` 走 nowchunks
//!   (LSM 写缓冲), flush 触发落盘 + meta_cache flush.
//! - **COW**: `take_page_for_write` 拿独立 owned bytes, 修改不影响 chunk_list 旧值.
//! - **PageWriteBatch**: 一次提交多个 page 到 nowchunks, 返回 vpid→pid mappings.
//!
//! **T16 (2026-07-21)**: IO 走 `PagerIo` 抽象层, 支持 StdFs / IoUring 后端切换.
//! Pager 不再直接调 `std::fs::File::read_exact_at` / `write_all_at`, 改为
//! `self.io.read_page_chunk()` / `write_page_chunk()` / `fsync_block()`.
//!
//! **单线程使用**: per-shard thread, 与 scheduler crate 契约一致.

mod accessors;
mod construct;
mod jobs;
mod read;
mod types;
mod write;

#[cfg(test)]
mod tests;

pub use crate::pager_tree::{TravelTree, TravelTreeGuard};
pub use crate::pager_write::{MAX_BATCH_PAGES, PageWriteBatch};
#[allow(unused_imports)]
pub(crate) use jobs::{
    BLOCK_DRAIN_ACTIVE_THRESHOLD, COMPACT_LIVE_THRESHOLD, COMPACT_MIN_INTERVAL_MS,
    GC_DEBT_MIN_EXTRA_CHUNKS, GC_DEBT_RATIO, MAX_INFLIGHT_CHUNKS, META_LOG_DRAIN_INTERVAL_MS,
    META_LOG_MERGE_BYTES, META_LOG_MERGE_INTERVAL_MS, count_valid_pages, gc_debug, next_bump_chunk,
    parse_page_vpid,
};
pub use jobs::{
    ChunkPromotionJob, CompactLayout, CompactReadDone, CompactReadJob, CompactWriteJob, FlushBatch,
    GcStats, MetaFlushBatch, MetaLogDoneBundle, MetaLogJob, MetaMergePart,
};
pub use types::{Pager, PagerPathTrace, TaskId};
