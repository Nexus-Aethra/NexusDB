//! Phase 2: staged transactional apply for segment-format tables.
//!
//! TxnApply operations are staged in memory against an overlay; WAL v2 records
//! plus a `TxnCommit` decision are appended and fsynced BEFORE handle mappings
//! and B+Tree index entries are published. Crash recovery replays only
//! committed transactions, so uncommitted tagged records are ignored.

mod apply;
mod row_stage;
mod stage;
mod types;
mod wal;

pub use types::TxnWriteOp;
pub use wal::wal_record_committed;
