//! T17 StorageEngine: 全 async 高层 facade.
//!
//! ## 职责
//!
//! 把 `Pager` + `MetaCache` + `recover` 串起来, 提供对用户友好的:
//! - `open(opts) -> StorageEngine`: 走 recover 重建状态适
//! - `put(data) -> vpid`: 分配新 vpid, 写入 page (走 nowchunks)
//! - `get(vpid) -> data`: 三源查找 (nowchunks > chunk_list > disk)
//! - `flush()`: 显式持久化 (写盘 + fsync + meta flush)
//! - `close()`: 隐式 flush, 然后 drop
//!
//! ## T17 (2026-07-21)
//!
//! - 全部 API 改为 `async fn`, 在 Scheduler 协程上下文中运行.
//! - `OpenOptions.io_backend` 控制 StdFs / IoUring 后端.
//! - Pager 走 `PagerIo` 抽象层, 所有 IO 直接 await, 无 daemon 线程.
//!
//! ## 单线程使用
//!
//! 沿用 `Pager` / `MetaCache` 契约, per-shard thread 单线程使用.
//! 所有 `async fn` 必须在 Scheduler 的 `run()` 循环中调用.

mod catalog;
mod io;
mod open;
mod replay;
mod state;
mod types;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod fault_tests;

#[allow(unused_imports)]
pub(crate) use catalog::ensure_segment_table_for_kv;
#[allow(unused_imports)]
pub(crate) use types::SchemaSlot;
pub use types::{OpenOptions, PutPathTrace, StorageEngine, StorageError};
