//! T7 recover 集成测试 (DESIGN §4.7 + plan §3.0.3 + T7 实施).
//!
//! 设计要点:
//! - recover 启动时调用, 扫描 block_dir 内所有 `.block` 文件.
//! - 流程: 加载 page.mate → MetaCache 初值 (可能 stale) → scan .block (权威) →
//!   meta_cache.write(vpid, pid) 覆盖 mate 同 vpid 条目 (MetaCache union 语义).
//! - 推导 `next_vpid` = max(seen vpid) + 1.
//! - 推导 `next_file_id` = max(seen file_id) + 1.
//! - 推导 `pid_alloc` 状态: 活跃 block 的最后一个 chunk + page_idx.
//! - skip invalid pages (无 magic 或 page_type 越界).
//!
//! 详见 `docs/superpowers/plans/2026-07-18-storage-crate.md` T7 + §3.0.3.

use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::Path;

use page::{PAGE_MAGIC, PageType};
use storage::PAGE_SIZE;
use storage::alloc::VpidAllocator;
use storage::recover::{recover, recover_for_shard};

mod common;

use common::run_async;

#[path = "recover_tests/helpers.rs"]
mod helpers;

#[path = "recover_tests/recover_block_scan.rs"]
mod recover_block_scan;

#[path = "recover_tests/recover_meta_mate.rs"]
mod recover_meta_mate;

#[path = "recover_tests/recover_pid_alloc.rs"]
mod recover_pid_alloc;
