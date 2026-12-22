//! T10 TableDirectory 集成测试 (DESIGN §4.5 + plan §Task 10).
//!
//! 设计要点:
//! - TableDirectory 是单 leaf page BTree, key=table_name, value=8B u64 LE
//! - 复用 page crate leaf API (insert / get / delete)
//! - 所有写走 Pager::write_page (PageWriteBatch)
//! - 第一次 leaf_insert 触发 init_sentinel
//! - flush + close + reopen 后数据持久化
//!
//! **测试用例** (来自 plan):
//! 1. create_new 返回非零 root_vpid, list 为空
//! 2. create_table 后 get_table / list_tables 正确
//! 3. drop_table 后 list 不再包含
//! 4. flush + reopen 持久化
//!
//! 详见 `docs/superpowers/plans/2026-07-18-storage-crate.md` §Task 10.

use storage::table_directory::TableDirError;
use storage::{IoBackend, IoBackendConfig};
use storage::{OpenOptions, StorageEngine};

mod common;

use common::run_async;

#[path = "table_directory_tests/helpers.rs"]
mod helpers;

#[path = "table_directory_tests/table_directory_basic.rs"]
mod table_directory_basic;

#[path = "table_directory_tests/table_directory_drop_persist.rs"]
mod table_directory_drop_persist;

#[path = "table_directory_tests/table_directory_validation.rs"]
mod table_directory_validation;
