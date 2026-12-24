//! T11 DbRegistry 端到端测试 (DESIGN §4.6 + plan §Task 11).
//!
//! 设计要点:
//! - 多 db / 多表: 通过 DbRegistry write-through 缓存管理
//! - MetaPage (db_name → table_dir_root_vpid) + TableDirectory (table_name → table_root_vpid) + table BTree
//! - 端到端 create_db → create_table → put → get → close → reopen → 验证
//! - 验证 db 隔离 (不同 db 的同名 table 不应混淆)
//! - 验证 drop_table / drop_db 持久化
//!
//! 详见 `docs/superpowers/plans/2026-07-18-storage-crate.md` §Task 11.

use storage::OpenOptions;
use storage::StorageEngine;
use storage::{IoBackend, IoBackendConfig};

mod common;

use common::run_async;

#[path = "registry_e2e/helpers.rs"]
mod helpers;

#[path = "registry_e2e/registry_basic.rs"]
mod registry_basic;

#[path = "registry_e2e/registry_persistence.rs"]
mod registry_persistence;

#[path = "registry_e2e/registry_errors_and_handle.rs"]
mod registry_errors_and_handle;

#[path = "registry_e2e/registry_table_dir_split.rs"]
mod registry_table_dir_split;
