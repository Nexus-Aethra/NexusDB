//! MetaCache v3: 全量平坦数组 + dirty window (T-meta-async).
//!
//! 设计 (2026-07-27, 取代 v2 LFU):
//! - **全量缓存**: `Vec<PidLocation>` 按 vpid 直接索引 (meta:data = 1:2048,
//!   1TB 数据 → 512MB/shard-db, 平坦数组无 HashMap 3-4× 膨胀).
//!   open 时整读 page.mate, read 纯内存索引, **不再有 pread miss 路径**.
//! - **dirty window**: 1MB/window = 128K slot, 写按 **8KB 子区** (128 子区/窗)
//!   标脏 (O2, 2026-10-20): 快照/写/确认的粒度从整窗收窄到连续脏子区,
//!   热窗单槽重写的落盘放大从 1MB 降到 ≤8KB.
//! - **异步刷盘支持**: `take_dirty_subrange_snapshots` 取连续脏子区快照
//!   (清 dirty + 标 in-flight 去重), 由 Pager/协程走 io_uring 批量写 + 单次 fsync;
//!   `complete_subrange_flush` 收割 (失败重标 dirty 下轮重试).
//! - `flush_dirty` 保留为**同步全量路径** (flush()/close 契约):
//!   逐脏子区 `write_at` + 单次 `sync_all`. **前提: 无 in-flight 快照**
//!   (caller 先 drain 异步 backlog, 否则旧快照可能乱序覆盖新数据).
//!
//! **vpid 单空间**: 持久化 off = vpid×8 从 v1 起就不区分 db (Pager 已按
//! db 目录物理隔离, 每 db 独立 mate 文件), v3 的 db-aware API 仅保留签名
//! (db 参数忽略), 内存语义与持久化语义一致.
//!
//! **磁盘格式零变化**: 子区只是窗口 1MB 区间内的偏移段 (write_at),
//! 与整窗重写字节级兼容.
//!
//! **多线程契约**: 所有方法 `&mut self`/`&self`, 单线程使用.

mod bits;
mod cache;
mod dirty;
mod log;
mod types;

#[cfg(test)]
mod tests;

pub use cache::MetaCache;
pub use types::{
    META_LOG_BATCH_ENTRIES, META_WINDOW_SIZE, MetaLogBatch, MetaLogDone, MetaLogState,
    MetaMergeBatch, MetaMergeDone, MetaWindowItem, SLOTS_PER_WINDOW, SUB_SIZE, SUB_SLOTS,
    SUBRANGES_PER_WINDOW,
};
