//! Phase 2 integration tests: SQL rows/secondary indexes, collections,
//! transactional staging (WAL v2 TxnCommit), background maintenance, drop db.

use std::sync::Arc;

use storage::engine::OpenOptions;
use storage::row::{ColValue, SetVal};
use storage::schema::{ColType, Column, TableSchema};
use storage::segment_txn::TxnWriteOp;
use storage::wal::WalMode;
use storage::{IoBackend, IoBackendConfig, StorageEngine};

mod common;
use common::run_async;

#[path = "segment_phase2_tests/helpers.rs"]
mod helpers;

#[path = "segment_phase2_tests/sql_and_collections.rs"]
mod sql_and_collections;

#[path = "segment_phase2_tests/transactions.rs"]
mod transactions;

#[path = "segment_phase2_tests/maintenance_and_staged_txn.rs"]
mod maintenance_and_staged_txn;
