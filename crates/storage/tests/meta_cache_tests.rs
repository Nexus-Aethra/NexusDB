//! MetaCache v3 测试: 全量平坦数组 + dirty window + flush.
//!
//! 设计 (2026-07-27):
//! - open 整读 page.mate 进平坦数组 (全量缓存, 无 miss 路径)
//! - write 懒扩容 + 按 1MB window (128K slot) 粒度标脏
//! - flush_dirty 整 window write_at + 单次 sync_all (同步全量路径)
//! - take/complete 快照状态机由 meta_cache.rs 单测覆盖, 这里覆盖持久化行为

use std::io::{Read, Seek, Write};
use std::os::unix::fs::FileExt;

use storage::test_support::{MetaCache, PidLocation};
use storage::{PID_ALIVE, SLOTS_PER_WINDOW};

mod common;

use common::run_async;

#[path = "meta_cache_tests/helpers.rs"]
mod helpers;

#[path = "meta_cache_tests/meta_cache_basic.rs"]
mod meta_cache_basic;

#[path = "meta_cache_tests/meta_cache_flush_reopen.rs"]
mod meta_cache_flush_reopen;

#[path = "meta_cache_tests/meta_cache_db_aware.rs"]
mod meta_cache_db_aware;

#[path = "meta_cache_tests/meta_cache_snapshots.rs"]
mod meta_cache_snapshots;
