//! Pager 异步落盘 + compact 后台方法 (拆自 pager.rs).
//!
//! flush 组: 收割 WriteQueue / meta window 异步落盘作业 (`FlushBatch`/`MetaFlushBatch`),
//! compact 组: chunk 垃圾回收 (`start_compact` → `analyze_compact_read` → `complete_compact`),
//! 以及 block 排空 (`request_block_drain`).

mod compact_finish;
mod compact_start;
mod env;
mod flush;
mod gc;
mod meta;
