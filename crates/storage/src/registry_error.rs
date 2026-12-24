//! Catalog error type shared by `DbRegistry` and its helpers.

use std::io;

use crate::btree::BTreeError;
use crate::meta_page::MetaError;
use crate::table_directory::TableDirError;

/// DbRegistry 操作错误类型. 统一 catalog 相关错误.
#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("meta page error: {0}")]
    Meta(#[from] MetaError),
    #[error("table directory error: {0}")]
    TableDir(#[from] TableDirError),
    #[error("btree error: {0}")]
    BTree(#[from] BTreeError),
    #[error("db not found: {0}")]
    DbNotFound(String),
    #[error("db already exists: {0}")]
    DbAlreadyExists(String),
    #[error("table not found: {0}.{1}")]
    TableNotFound(String, String),
    #[error("bad catalog value size: got {0}")]
    BadValueSize(usize),
    #[error("table operation error: {0}")]
    TableOp(String),
    #[error("non-utf8 name")]
    NonUtf8Name,
    /// ⭐ Phase H: key 已以另一种数据类型存在 (Redis WRONGTYPE 语义).
    /// 消息文本与 Redis 一致, 协议层 encode_error 直接透传.
    #[error("WRONGTYPE Operation against a key holding the wrong kind of value")]
    WrongType,
    /// ⭐ Q4 (SQL 索引): schema / row 编解码错误 (类型不符/截断/无 schema).
    #[error("schema error: {0}")]
    Schema(String),
    /// A staged transaction's TxnCommit record is already durable, but
    /// publishing its segment/index changes failed. Recovery replays the whole
    /// transaction, so callers must not treat this as an aborted commit.
    #[error("transaction {txn_id} committed but publish failed (replay will apply it): {detail}")]
    TxnCommittedButPublishFailed { txn_id: u64, detail: String },
    /// Publish failed with WAL disabled: no TxnCommit exists, so replay cannot
    /// complete the transaction and the already-published prefix stays visible.
    #[error(
        "transaction {txn_id} partially applied with WAL disabled (no replay can complete it): {detail}"
    )]
    TxnPartiallyApplied { txn_id: u64, detail: String },
    /// A committed write set (transaction publish or catalog write-back)
    /// failed part-way and still needs WAL replay or reconciliation. Mutations
    /// are refused because the in-memory state may already be ahead of the
    /// durable image; reopen to reconcile.
    #[error(
        "storage engine must be reopened: a committed write set needs replay or reconciliation"
    )]
    ReplayRequired,
}

impl From<page::PageError> for RegistryError {
    fn from(e: page::PageError) -> Self {
        RegistryError::TableOp(format!("{:?}", e))
    }
}
