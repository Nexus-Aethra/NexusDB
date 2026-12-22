//! In-process SQL sessions for the embedded API.
//!
//! Public types are protocol-independent. The executor is implemented on top
//! of the existing SQL parser and ShardManager task API.
//!
//! Transactions buffer writes and provide read-your-writes through an overlay.
//! Commit applies one `TxnApply` batch per shard; this is not distributed 2PC,
//! so a failure after another shard has committed can leave partial effects.
//! `SERIALIZABLE` is rejected because read-set validation is not implemented.
//!
//! The embedded executor currently targets single-table CRUD and queries:
//! `CREATE DATABASE/TABLE`, `INSERT`, `SELECT`, `UPDATE`, `DELETE`, `DROP TABLE`,
//! `USE`, `DESCRIBE`, parameter binding, ordering/pagination, and `COUNT`.
//! JOINs, subqueries, derived tables, `GROUP BY`/`HAVING`, `DISTINCT`, general
//! expression projections, `ALTER TABLE`, `CREATE INDEX`, and system-catalog
//! queries are not supported here and return [`SqlError::Unsupported`].
//! `COUNT(DISTINCT column)` is supported, but `SELECT DISTINCT` is not.
//! `REPEATABLE READ` maps to `SERIALIZABLE` in the parser and is rejected too.
//! Multi-row autocommit INSERT preflights existing primary keys, but concurrent
//! conflicts or cross-shard I/O failures can still leave earlier rows committed;
//! it is not a distributed transaction.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};

use network::protocol::sql as parser;
use network::protocol::sql::{AggFn, CmpOp, Cond, Pred, ScalarExpr, SqlStmt};
use shard_manager::{BatchOp, BatchResult, ShardError, ShardManager};
use storage::row::{ColValue, RowArith, RowExpr, SetVal, decode_row, encode_row, eval_row_expr};
use storage::schema::{ColDefault, ColType, TableSchema};

pub use network::protocol::sql::TxnIso;

mod convert;
mod dml;
mod pred;
mod query;
mod row_build;
mod session;
mod support;
#[cfg(test)]
mod tests;
mod types;

pub use session::SqlSession;
pub use types::*;

use convert::*;
use pred::*;
use row_build::*;
use support::*;
