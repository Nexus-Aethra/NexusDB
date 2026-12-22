//! Catalog 一致性测试 (DESIGN §4.5 + §4.6 + plan §Task 9-11).
//!
//! ## 测试目标
//!
//! 验证 MetaPage + TableDirectory + table BTree 三层目录在各种边界场景下的
//! 持久化一致性 (close → reopen 后数据完整).
//!
//! ## 关键场景
//!
//! 1. **多 page 写回原子性**: MetaPage + TableDirectory 多 page 写回必须一致
//! 2. **崩溃恢复一致性**: close 中途 (未 fsync) 也能 recover 到上一次 flush 状态
//! 3. **catalog 写回崩在中间**: 创建 db/table 中途模拟 crash, 验证部分写入不破坏 BTree
//! 4. **跨进程一致性**: close → reopen → 所有 catalog 操作正常
//! 5. **db / table 重命名场景** (留 polish): 当前不实现 rename
//!
//! 详见 `docs/superpowers/plans/2026-07-18-storage-crate.md` §Task 11.

use std::collections::HashSet;

use storage::OpenOptions;
use storage::StorageEngine;
use storage::{IoBackend, IoBackendConfig};

mod common;

use common::run_async;

#[path = "catalog_consistency_tests/helpers.rs"]
mod helpers;

#[path = "catalog_consistency_tests/catalog_writeback_recovery.rs"]
mod catalog_writeback_recovery;

#[path = "catalog_consistency_tests/catalog_multi_db.rs"]
mod catalog_multi_db;

#[path = "catalog_consistency_tests/catalog_cache_edge.rs"]
mod catalog_cache_edge;
