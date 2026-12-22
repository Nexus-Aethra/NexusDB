//! Phase 2: staged transactional apply for segment-format tables.
//!
//! TxnApply operations are staged in memory against an overlay; WAL v2 records
//! plus a `TxnCommit` decision are appended and fsynced BEFORE handle mappings
//! and B+Tree index entries are published. Crash recovery replays only
//! committed transactions, so uncommitted tagged records are ignored.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;
use crate::row::{self, ColValue, SetVal};
use crate::schema::{ColType, TableSchema};
use crate::segment_store::{REC_KIND_TOMBSTONE, RecordLoc};
use crate::table_directory::TableEntry;
use crate::wal::WalRecord;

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
    fn locator(&self) -> (&str, &str) {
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

struct StagedTable {
    entry: TableEntry,
    /// physical key -> final logical value (None = deleted)
    overlay: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

struct TxnStage {
    tables: BTreeMap<(String, String), StagedTable>,
    row_delta: HashMap<(String, String), i64>,
    /// staged unique claims: (db, table, iid, encoded index value) -> pk
    unique_claims: HashMap<(String, String, u32, Vec<u8>), Vec<u8>>,
    /// index values written by this txn (fed to bloom after publish)
    bloom_feeds: Vec<(String, String, u32, Vec<u8>)>,
}

impl TxnStage {
    fn new() -> Self {
        Self {
            tables: BTreeMap::new(),
            row_delta: HashMap::new(),
            unique_claims: HashMap::new(),
            bloom_feeds: Vec::new(),
        }
    }
}

enum PrepAction {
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

struct Prepared {
    db: String,
    table: String,
    pkey: Vec<u8>,
    value: Option<Vec<u8>>,
    action: PrepAction,
}

fn schema_err(e: impl std::fmt::Display) -> RegistryError {
    RegistryError::Schema(e.to_string())
}

impl StorageEngine {
    pub(crate) fn alloc_txn_id(&mut self) -> u64 {
        let id = self.next_txn_id;
        self.next_txn_id = self.next_txn_id.wrapping_add(1).max(1);
        id
    }

    async fn stage_read(
        &mut self,
        stage: &TxnStage,
        db: &str,
        table: &str,
        pkey: &[u8],
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        if let Some(st) = stage.tables.get(&(db.to_string(), table.to_string()))
            && let Some(v) = st.overlay.get(pkey)
        {
            return Ok(v.clone());
        }
        self.get_physical(db, table, pkey).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn stage_row_put(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        values: &[ColValue],
        count_delta: bool,
        insert_only: bool,
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let new_bytes = row::encode_row(&schema, values).map_err(schema_err)?;
        let rk = ks::encode_string(pk);
        let old = self.stage_read(stage, db, table, &rk).await?;
        if insert_only && old.is_some() {
            return Err(schema_err("duplicate primary key"));
        }
        let old_values = match &old {
            Some(bytes) if bytes.first() == Some(&row::TAG_ROW) => {
                Some(row::decode_row(&schema, bytes).map_err(schema_err)?)
            }
            Some(_) => return Err(RegistryError::WrongType),
            None => None,
        };

        // Staged unique claims (within-transaction conflicts).
        for idx in schema.indexes.iter().filter(|i| i.unique) {
            let new_iv = crate::sql_rows::index_vals_bytes(&schema, idx, values);
            let old_iv = old_values
                .as_ref()
                .and_then(|ov| crate::sql_rows::index_vals_bytes(&schema, idx, ov));
            if new_iv == old_iv {
                continue;
            }
            if let Some(ov) = &old_iv {
                let key = (db.to_string(), table.to_string(), idx.iid, ov.clone());
                if stage
                    .unique_claims
                    .get(&key)
                    .is_some_and(|p| p.as_slice() == pk)
                {
                    stage.unique_claims.remove(&key);
                }
            }
            if let Some(nv) = &new_iv {
                let key = (db.to_string(), table.to_string(), idx.iid, nv.clone());
                if let Some(prev) = stage.unique_claims.get(&key)
                    && prev.as_slice() != pk
                {
                    return Err(schema_err(format!(
                        "duplicate key on unique column '{}' (within transaction)",
                        schema.columns[idx.col as usize].name
                    )));
                }
                stage.unique_claims.insert(key, pk.to_vec());
            }
        }

        // Committed unique values held by *other* rows, excluding rows that
        // this transaction has already deleted or changed in the staged view.
        for idx in schema.indexes.iter().filter(|i| i.unique) {
            let Some(nv) = crate::sql_rows::index_vals_bytes(&schema, idx, values) else {
                continue;
            };
            let Some(root) = self.open_table(db, table).await? else {
                continue;
            };
            let prefix = ks::index_value_prefix(idx.iid, &nv);
            let mut candidates: Vec<Vec<u8>> = Vec::new();
            {
                let mut visit = |k: &[u8], _v: &[u8]| {
                    if let Some((_, other_pk)) = ks::split_index_val(&k[5..])
                        && other_pk != pk
                    {
                        candidates.push(other_pk.to_vec());
                    }
                    std::ops::ControlFlow::Continue(())
                };
                self.table_scan_prefix_engine(db, table, root, &prefix, &mut visit)
                    .await?;
            }
            for other_pk in candidates {
                let other_rk = ks::encode_string(&other_pk);
                let Some(other_row) = self.stage_read(stage, db, table, &other_rk).await? else {
                    continue;
                };
                if other_row.first() != Some(&row::TAG_ROW) {
                    continue;
                }
                let other_values = row::decode_row(&schema, &other_row).map_err(schema_err)?;
                if crate::sql_rows::index_vals_bytes(&schema, idx, &other_values).as_deref()
                    == Some(nv.as_slice())
                {
                    let colnames = if idx.cols.len() == 1 {
                        schema.columns[idx.cols[0] as usize].name.clone()
                    } else {
                        idx.cols
                            .iter()
                            .map(|&c| schema.columns[c as usize].name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    };
                    return Err(schema_err(format!(
                        "duplicate key on unique columns ({colnames})"
                    )));
                }
            }
        }

        let mut feeds: Vec<(u32, Vec<u8>)> = Vec::new();
        for idx in &schema.indexes {
            if let Some(nv) = crate::sql_rows::index_vals_bytes(&schema, idx, values) {
                feeds.push((idx.iid, nv));
            }
        }
        for (iid, nv) in &feeds {
            stage
                .bloom_feeds
                .push((db.to_string(), table.to_string(), *iid, nv.clone()));
        }
        let st = stage
            .tables
            .get_mut(&(db.to_string(), table.to_string()))
            .expect("staged table exists");
        st.overlay.insert(rk, Some(new_bytes));
        for idx in &schema.indexes {
            let new_iv = crate::sql_rows::index_vals_bytes(&schema, idx, values);
            let old_iv = old_values
                .as_ref()
                .and_then(|ov| crate::sql_rows::index_vals_bytes(&schema, idx, ov));
            if old_iv == new_iv {
                continue;
            }
            if let Some(ov) = old_iv {
                st.overlay
                    .insert(ks::encode_index_entry(idx.iid, &ov, pk), None);
            }
            if let Some(nv) = new_iv {
                st.overlay
                    .insert(ks::encode_index_entry(idx.iid, &nv, pk), Some(Vec::new()));
            }
        }
        if count_delta && old.is_none() {
            *stage
                .row_delta
                .entry((db.to_string(), table.to_string()))
                .or_insert(0) += 1;
        }
        Ok(())
    }

    async fn stage_row_delete(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let old = self.stage_read(stage, db, table, &rk).await?;
        let Some(old_bytes) = old else {
            return Ok(());
        };
        if old_bytes.first() == Some(&row::TAG_ROW) {
            let old_values = row::decode_row(&schema, &old_bytes).map_err(schema_err)?;
            for idx in schema.indexes.iter().filter(|i| i.unique) {
                if let Some(ov) = crate::sql_rows::index_vals_bytes(&schema, idx, &old_values) {
                    let key = (db.to_string(), table.to_string(), idx.iid, ov);
                    if stage
                        .unique_claims
                        .get(&key)
                        .is_some_and(|p| p.as_slice() == pk)
                    {
                        stage.unique_claims.remove(&key);
                    }
                }
            }
            let st = stage
                .tables
                .get_mut(&(db.to_string(), table.to_string()))
                .expect("staged table exists");
            for idx in &schema.indexes {
                if let Some(ov) = crate::sql_rows::index_vals_bytes(&schema, idx, &old_values) {
                    st.overlay
                        .insert(ks::encode_index_entry(idx.iid, &ov, pk), None);
                }
            }
            st.overlay.insert(rk, None);
        } else {
            let st = stage
                .tables
                .get_mut(&(db.to_string(), table.to_string()))
                .expect("staged table exists");
            st.overlay.insert(rk, None);
        }
        *stage
            .row_delta
            .entry((db.to_string(), table.to_string()))
            .or_insert(0) -= 1;
        Ok(())
    }

    async fn stage_row_update(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        sets: &[(u16, SetVal)],
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let Some(old) = self.stage_read(stage, db, table, &rk).await? else {
            return Ok(()); // row_update on missing row is a no-op
        };
        let mut values = row::decode_row(&schema, &old).map_err(schema_err)?;
        for (col, sv) in sets {
            let i = *col as usize;
            if i >= values.len() || i == schema.pk_col as usize {
                return Err(schema_err(format!("bad update column {col}")));
            }
            values[i] = match sv {
                SetVal::Val(v) => v.clone(),
                SetVal::Expr(e) => row::eval_row_expr(e, &values),
            };
        }
        self.stage_row_put(stage, db, table, pk, &values, false, false)
            .await
    }

    async fn stage_row_unset(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        cols: &[u16],
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let Some(old) = self.stage_read(stage, db, table, &rk).await? else {
            return Ok(());
        };
        let mut values = row::decode_row(&schema, &old).map_err(schema_err)?;
        let mut changed = false;
        for col in cols {
            let i = *col as usize;
            if i >= values.len() || i == schema.pk_col as usize || !schema.columns[i].nullable {
                return Err(schema_err(format!("bad nullable unset column {col}")));
            }
            if !matches!(values[i], ColValue::Null) {
                values[i] = ColValue::Null;
                changed = true;
            }
        }
        if changed {
            self.stage_row_put(stage, db, table, pk, &values, false, false)
                .await?;
        }
        Ok(())
    }

    async fn stage_row_set_nx(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        col: u16,
        val: &ColValue,
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let old = self
            .stage_read(stage, db, table, &rk)
            .await?
            .ok_or_else(|| {
                schema_err("SQL row does not exist; HSETNX adapter does not create partial rows")
            })?;
        let i = col as usize;
        if i >= schema.columns.len() || i == schema.pk_col as usize {
            return Err(schema_err(format!("bad conditional update column {col}")));
        }
        let mut values = row::decode_row(&schema, &old).map_err(schema_err)?;
        if !matches!(values[i], ColValue::Null) {
            return Ok(());
        }
        values[i] = val.clone();
        self.stage_row_put(stage, db, table, pk, &values, false, false)
            .await
    }

    async fn stage_row_patch_upsert(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        sets: &[(u16, SetVal)],
        insert_values: &[ColValue],
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let Some(old) = self.stage_read(stage, db, table, &rk).await? else {
            return self
                .stage_row_put(stage, db, table, pk, insert_values, true, false)
                .await;
        };
        let mut values = row::decode_row(&schema, &old).map_err(schema_err)?;
        for (col, sv) in sets {
            let i = *col as usize;
            if i >= values.len() || i == schema.pk_col as usize {
                return Err(schema_err(format!("bad update column {col}")));
            }
            values[i] = match sv {
                SetVal::Val(v) => v.clone(),
                SetVal::Expr(e) => row::eval_row_expr(e, &values),
            };
        }
        self.stage_row_put(stage, db, table, pk, &values, false, false)
            .await
    }

    async fn stage_row_incr(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        col: u16,
        delta: &crate::sql_rows::RowIncrDelta,
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let old = self
            .stage_read(stage, db, table, &rk)
            .await?
            .ok_or_else(|| schema_err("SQL row does not exist"))?;
        let mut values = row::decode_row(&schema, &old).map_err(schema_err)?;
        let i = col as usize;
        if i >= values.len() || i == schema.pk_col as usize {
            return Err(schema_err(format!("bad increment column {col}")));
        }
        let next = match (schema.columns[i].ty, &values[i], delta) {
            (ColType::I64, ColValue::I64(v), crate::sql_rows::RowIncrDelta::Int(d)) => {
                ColValue::I64(
                    v.checked_add(*d)
                        .ok_or_else(|| schema_err("integer increment overflow"))?,
                )
            }
            (ColType::F64, ColValue::F64(v), crate::sql_rows::RowIncrDelta::Float(d)) => {
                let n = *v + d;
                if n.is_finite() {
                    ColValue::F64(n)
                } else {
                    return Err(schema_err("float increment overflow"));
                }
            }
            (ColType::F64, ColValue::F64(v), crate::sql_rows::RowIncrDelta::Int(d)) => {
                let n = *v + *d as f64;
                if n.is_finite() {
                    ColValue::F64(n)
                } else {
                    return Err(schema_err("float increment overflow"));
                }
            }
            (ColType::I64, _, crate::sql_rows::RowIncrDelta::Float(_)) => {
                return Err(schema_err("HINCRBYFLOAT requires a double column"));
            }
            (_, ColValue::Null, _) => return Err(schema_err("cannot increment NULL SQL column")),
            _ => return Err(schema_err("increment requires a numeric SQL column")),
        };
        values[i] = next;
        self.stage_row_put(stage, db, table, pk, &values, false, false)
            .await
    }

    /// Apply a transaction atomically for segment-format tables.
    ///
    /// Returns `Ok(Some(n))` after the staged segment transaction (WAL v2 +
    /// TxnCommit barrier before publishing). The Option is retained for caller
    /// compatibility; this implementation never returns `None`.
    pub async fn apply_segment_txn(
        &mut self,
        ops: &[TxnWriteOp],
    ) -> Result<Option<u64>, RegistryError> {
        if ops.is_empty() {
            return Ok(Some(0));
        }
        let mut stage = TxnStage::new();
        let mut needed: Vec<(String, String)> = Vec::new();
        for op in ops {
            let (db, table) = op.locator();
            let key = (db.to_string(), table.to_string());
            if !needed.contains(&key) {
                needed.push(key);
            }
        }
        for (db, table) in needed {
            let entry = self
                .table_entry(&db, &table)
                .await?
                .ok_or_else(|| RegistryError::TableNotFound(db.clone(), table.clone()))?;
            stage.tables.insert(
                (db, table),
                StagedTable {
                    entry,
                    overlay: BTreeMap::new(),
                },
            );
        }

        // Stage all ops against the overlay.
        for op in ops {
            match op {
                TxnWriteOp::Put {
                    db,
                    table,
                    key,
                    value,
                } => {
                    let pkey = ks::encode_string(key);
                    let old = self.stage_read(&stage, db, table, &pkey).await?;
                    if old.is_none() {
                        *stage
                            .row_delta
                            .entry((db.clone(), table.clone()))
                            .or_insert(0) += 1;
                    }
                    stage
                        .tables
                        .get_mut(&(db.clone(), table.clone()))
                        .unwrap()
                        .overlay
                        .insert(pkey, Some(value.clone()));
                }
                TxnWriteOp::Delete { db, table, key } => {
                    let pkey = ks::encode_string(key);
                    let old = self.stage_read(&stage, db, table, &pkey).await?;
                    if old.is_some() {
                        *stage
                            .row_delta
                            .entry((db.clone(), table.clone()))
                            .or_insert(0) -= 1;
                    }
                    stage
                        .tables
                        .get_mut(&(db.clone(), table.clone()))
                        .unwrap()
                        .overlay
                        .insert(pkey, None);
                }
                TxnWriteOp::RowPut {
                    db,
                    table,
                    pk,
                    values,
                } => {
                    self.stage_row_put(&mut stage, db, table, pk, values, true, false)
                        .await?;
                }
                TxnWriteOp::RowInsert {
                    db,
                    table,
                    pk,
                    values,
                } => {
                    self.stage_row_put(&mut stage, db, table, pk, values, true, true)
                        .await?;
                }
                TxnWriteOp::RowDelete { db, table, pk } => {
                    self.stage_row_delete(&mut stage, db, table, pk).await?;
                }
                TxnWriteOp::RowUpdate {
                    db,
                    table,
                    pk,
                    sets,
                } => {
                    self.stage_row_update(&mut stage, db, table, pk, sets)
                        .await?;
                }
                TxnWriteOp::RowUnset {
                    db,
                    table,
                    pk,
                    cols,
                } => {
                    self.stage_row_unset(&mut stage, db, table, pk, cols)
                        .await?;
                }
                TxnWriteOp::RowSetNx {
                    db,
                    table,
                    pk,
                    col,
                    val,
                } => {
                    self.stage_row_set_nx(&mut stage, db, table, pk, *col, val)
                        .await?;
                }
                TxnWriteOp::RowPatchUpsert {
                    db,
                    table,
                    pk,
                    sets,
                    insert_values,
                } => {
                    self.stage_row_patch_upsert(&mut stage, db, table, pk, sets, insert_values)
                        .await?;
                }
                TxnWriteOp::RowIncr {
                    db,
                    table,
                    pk,
                    col,
                    delta,
                } => {
                    self.stage_row_incr(&mut stage, db, table, pk, *col, delta)
                        .await?;
                }
            }
        }

        let txn_id = self.alloc_txn_id();
        let mut prepared: Vec<Prepared> = Vec::new();

        // Prepare: resolve data_ids and append segment records (not yet
        // published in handle mappings or B+Tree).
        for ((db, table), st) in &stage.tables {
            let root = st.entry.root_vpid;
            self.ensure_segment_backend(db)?;
            let Self {
                pager,
                segment_backends,
                ..
            } = self;
            let backend = segment_backends.get_mut(db).unwrap();
            let mut next_seq = backend.handles.next_seq();
            for (pkey, val_opt) in &st.overlay {
                let existing = crate::segment_table::lookup_data_id(pager, root, pkey).await?;
                match val_opt {
                    Some(val) => {
                        let (data_id, is_new) = match existing {
                            Some(id) => (id, false),
                            None => (backend.handles.alloc()?, true),
                        };
                        let seq = next_seq;
                        next_seq += 1;
                        let loc = backend.segments.write_value(
                            data_id,
                            txn_id,
                            seq,
                            val,
                            crate::segment_table::payload_crc_required(val),
                        )?;
                        prepared.push(Prepared {
                            db: db.clone(),
                            table: table.clone(),
                            pkey: pkey.clone(),
                            value: Some(val.clone()),
                            action: PrepAction::Put {
                                data_id,
                                seq,
                                loc,
                                is_new,
                            },
                        });
                    }
                    None => {
                        if let Some(id) = existing
                            && matches!(backend.handles.lookup(id)?, Some(e) if e.flags() == crate::handle_table::HANDLE_ALIVE)
                        {
                            let seq = next_seq;
                            next_seq += 1;
                            let loc = backend.segments.append_record(
                                REC_KIND_TOMBSTONE,
                                id,
                                txn_id,
                                seq,
                                &[],
                                false,
                            )?;
                            prepared.push(Prepared {
                                db: db.clone(),
                                table: table.clone(),
                                pkey: pkey.clone(),
                                value: None,
                                action: PrepAction::Delete {
                                    data_id: id,
                                    seq,
                                    loc,
                                },
                            });
                        }
                    }
                }
            }
        }

        if prepared.is_empty() {
            return Ok(Some(ops.len() as u64));
        }

        // WAL v2 records + TxnCommit decision, then fsync barrier BEFORE publish.
        let last_seq = prepared
            .iter()
            .map(|p| match p.action {
                PrepAction::Put { seq, .. } | PrepAction::Delete { seq, .. } => seq,
            })
            .max()
            .unwrap_or(0);
        let first_db = prepared[0].db.clone();
        let first_table = prepared[0].table.clone();
        if let Some(w) = self.wal.as_mut() {
            for p in &prepared {
                match (&p.action, &p.value) {
                    (PrepAction::Put { data_id, seq, .. }, Some(v)) => {
                        w.append_put_v2(&p.db, &p.table, &p.pkey, v, *data_id, txn_id, *seq)?;
                    }
                    (PrepAction::Delete { data_id, seq, .. }, _) => {
                        w.append_del_v2(&p.db, &p.table, &p.pkey, *data_id, txn_id, *seq)?;
                    }
                    _ => {}
                }
            }
            w.append_txn_commit(&first_db, &first_table, txn_id, last_seq + 1)?;
        }
        self.wal_barrier().await?;

        // Publish phase: handle mappings + B+Tree inserts (idempotent on replay).
        let mut grouped: BTreeMap<(String, String), Vec<usize>> = BTreeMap::new();
        for (i, p) in prepared.iter().enumerate() {
            grouped
                .entry((p.db.clone(), p.table.clone()))
                .or_default()
                .push(i);
        }
        for ((db, table), idxs) in grouped {
            let mut cur_root = stage.tables[&(db.clone(), table.clone())].entry.root_vpid;
            let mut changed = false;
            self.ensure_segment_backend(&db)?;
            let Self {
                pager,
                segment_backends,
                registry,
                commit_epoch,
                ..
            } = self;
            let backend = segment_backends.get_mut(&db).unwrap();
            for idx in idxs {
                let p = &prepared[idx];
                match &p.action {
                    PrepAction::Put {
                        data_id,
                        seq,
                        loc,
                        is_new,
                    } => {
                        backend.handles.put(*data_id, *loc, *seq)?;
                        if *is_new
                            && let Some(nr) = crate::btree::btree_insert(
                                pager,
                                cur_root,
                                &p.pkey,
                                &data_id.to_le_bytes(),
                            )
                            .await?
                        {
                            cur_root = nr;
                            changed = true;
                        }
                    }
                    PrepAction::Delete { data_id, seq, loc } => {
                        backend.handles.tombstone(*data_id, *loc, *seq)?;
                    }
                }
                // 每个成功发布的操作都是一次逻辑变更. 逐 op 推进可覆盖部分失败,
                // 避免事务后段失败时前段已发布但快照仍判稳定.
                commit_epoch.advance();
            }
            if changed {
                let db_handle = registry.open_db(&db)?;
                db_handle
                    .table_dir_mut()
                    .update_table(pager, &table, cur_root)
                    .await?;
                let db_handle = registry.open_db(&db)?;
                db_handle.update_table_root(&table, cur_root);
            }
        }

        // Feed index bloom filters (only-add; false positives harmless).
        for (db, table, iid, val) in &stage.bloom_feeds {
            self.bloom_entry(db, table, *iid).insert(val);
        }

        // Approximate row-count maintenance.
        for ((db, table), delta) in &stage.row_delta {
            if *delta == 0 {
                continue;
            }
            let c = self
                .row_counts
                .entry((db.clone(), table.clone()))
                .or_insert(0);
            *c = if *delta > 0 {
                c.saturating_add(*delta as u64)
            } else {
                c.saturating_sub(delta.unsigned_abs())
            };
        }
        Ok(Some(ops.len() as u64))
    }
}

/// Helper for WAL replay: is this record part of a committed transaction?
pub fn wal_record_committed(rec: &WalRecord, committed: &std::collections::HashSet<u64>) -> bool {
    matches!(
        rec.kind,
        crate::wal::WalRecordKind::VectorPut | crate::wal::WalRecordKind::VectorDelete
    ) || rec.txn_id == 0
        || committed.contains(&rec.txn_id)
}
