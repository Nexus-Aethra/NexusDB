use std::collections::{BTreeMap, HashMap};

use crate::registry::RegistryError;
use crate::row::{ColValue, SetVal};
use crate::segment_store::RecordLoc;
use crate::table_directory::TableEntry;

/// Storage-level transaction write op (converted from shard_manager::BatchOp).
#[derive(Clone, Debug)]
pub enum TxnWriteOp {
    Put {
        db: String,
        table: String,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        db: String,
        table: String,
        key: Vec<u8>,
    },
    RowPut {
        db: String,
        table: String,
        pk: Vec<u8>,
        values: Vec<ColValue>,
    },
    RowInsert {
        db: String,
        table: String,
        pk: Vec<u8>,
        values: Vec<ColValue>,
    },
    RowDelete {
        db: String,
        table: String,
        pk: Vec<u8>,
    },
    RowUpdate {
        db: String,
        table: String,
        pk: Vec<u8>,
        sets: Vec<(u16, SetVal)>,
    },
    RowUnset {
        db: String,
        table: String,
        pk: Vec<u8>,
        cols: Vec<u16>,
    },
    RowSetNx {
        db: String,
        table: String,
        pk: Vec<u8>,
        col: u16,
        val: ColValue,
    },
    RowPatchUpsert {
        db: String,
        table: String,
        pk: Vec<u8>,
        sets: Vec<(u16, SetVal)>,
        insert_values: Vec<ColValue>,
    },
    RowIncr {
        db: String,
        table: String,
        pk: Vec<u8>,
        col: u16,
        delta: crate::sql_rows::RowIncrDelta,
    },
}

impl TxnWriteOp {
    pub(super) fn locator(&self) -> (&str, &str) {
        match self {
            TxnWriteOp::Put { db, table, .. }
            | TxnWriteOp::Delete { db, table, .. }
            | TxnWriteOp::RowPut { db, table, .. }
            | TxnWriteOp::RowInsert { db, table, .. }
            | TxnWriteOp::RowDelete { db, table, .. }
            | TxnWriteOp::RowUpdate { db, table, .. }
            | TxnWriteOp::RowUnset { db, table, .. }
            | TxnWriteOp::RowSetNx { db, table, .. }
            | TxnWriteOp::RowPatchUpsert { db, table, .. }
            | TxnWriteOp::RowIncr { db, table, .. } => (db, table),
        }
    }
}

pub(super) struct StagedTable {
    pub(super) entry: TableEntry,
    /// physical key -> final logical value (None = deleted)
    pub(super) overlay: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

pub(super) struct TxnStage {
    pub(super) tables: BTreeMap<(String, String), StagedTable>,
    pub(super) row_delta: HashMap<(String, String), i64>,
    /// staged unique claims: (db, table, iid, encoded index value) -> pk
    pub(super) unique_claims: HashMap<(String, String, u32, Vec<u8>), Vec<u8>>,
    /// index values written by this txn (fed to bloom after publish)
    pub(super) bloom_feeds: Vec<(String, String, u32, Vec<u8>)>,
}

impl TxnStage {
    pub(super) fn new() -> Self {
        Self {
            tables: BTreeMap::new(),
            row_delta: HashMap::new(),
            unique_claims: HashMap::new(),
            bloom_feeds: Vec::new(),
        }
    }
}

pub(super) enum PrepAction {
    Put {
        data_id: u64,
        seq: u64,
        loc: RecordLoc,
        is_new: bool,
    },
    Delete {
        data_id: u64,
        seq: u64,
        loc: RecordLoc,
    },
}

pub(super) struct Prepared {
    pub(super) db: String,
    pub(super) table: String,
    pub(super) pkey: Vec<u8>,
    pub(super) value: Option<Vec<u8>>,
    pub(super) action: PrepAction,
}

pub(super) fn schema_err(e: impl std::fmt::Display) -> RegistryError {
    RegistryError::Schema(e.to_string())
}
