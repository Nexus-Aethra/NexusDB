//! ⭐ G2: chunk compact 集成测试 (死槽填充 + CAS 提交 + 延迟释放).
//!
//! 直接驱动三阶段状态机 (start_compact → analyze_compact_read →
//! complete_compact), IO 段在测试内 await 执行 (StdFs 后端).
//! 生产路径由 manager.rs drive_async_flush b3/收割段接线, 语义相同.

use std::io::Write;

use storage::alloc::{PidAllocator, VpidAllocator};
use storage::chunk_lru::ChunkList;
use storage::chunk_writer::{ChunkWriter, NowChunks};
use storage::pager::{CompactReadDone, CompactReadJob, CompactWriteJob, PageWriteBatch, Pager};
use storage::{MetaCache, PAGE_SIZE};

mod common;

use common::run_async;

#[path = "compact_tests/helpers.rs"]
mod helpers;

#[path = "compact_tests/compact_roundtrip.rs"]
mod compact_roundtrip;

#[path = "compact_tests/compact_restart_cas.rs"]
mod compact_restart_cas;

#[path = "compact_tests/compact_reclaim.rs"]
mod compact_reclaim;

#[path = "compact_tests/compact_drain_internal.rs"]
mod compact_drain_internal;
