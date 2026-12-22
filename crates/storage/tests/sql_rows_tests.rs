//! ⭐ Q4: SQL row 表 + 本地二级索引 引擎层测试.

use std::sync::Arc;

use storage::engine::OpenOptions;
use storage::row::ColValue;
use storage::schema::{ColType, Column, TableSchema};
use storage::{IoBackend, IoBackendConfig, StorageEngine};

mod common;

use common::run_async;

#[path = "sql_rows_tests/helpers.rs"]
mod helpers;

#[path = "sql_rows_tests/sql_schema_crud.rs"]
mod sql_schema_crud;

#[path = "sql_rows_tests/sql_index_scans.rs"]
mod sql_index_scans;

#[path = "sql_rows_tests/sql_durability_constraints.rs"]
mod sql_durability_constraints;
