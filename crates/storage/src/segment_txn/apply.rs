use std::collections::BTreeMap;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;
use crate::segment_store::REC_KIND_TOMBSTONE;

use super::types::{PrepAction, Prepared, StagedTable, TxnStage, TxnWriteOp};

impl StorageEngine {
    pub(crate) fn alloc_txn_id(&mut self) -> u64 {
        let id = self.next_txn_id;
        self.next_txn_id = self.next_txn_id.wrapping_add(1).max(1);
        id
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
        // WAL off means no TxnCommit exists, so a publish failure can never be
        // repaired by replay; the two cases must not share one error.
        let wal_enabled = self.wal.is_some();

        // Publish phase: handle mappings + B+Tree inserts (idempotent on replay).
        let publish_result: Result<(), RegistryError> = async {
            let mut grouped: BTreeMap<(String, String), Vec<usize>> = BTreeMap::new();
            for (i, p) in prepared.iter().enumerate() {
                grouped
                    .entry((p.db.clone(), p.table.clone()))
                    .or_default()
                    .push(i);
            }
            for ((db, table), idxs) in grouped {
                let mut cur_root = stage.tables[&(db.clone(), table.clone())].entry.root_vpid;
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
                                // Persist per split so a later op in the same
                                // transaction cannot strand the right half.
                                registry
                                    .persist_table_root(pager, &db, &table, cur_root)
                                    .await?;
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
            }
            Ok(())
        }
        .await;
        if let Err(e) = publish_result {
            if wal_enabled {
                // The TxnCommit record is durable, so recovery applies the whole
                // transaction. Keep WAL segments alive until that happens (see
                // txn_replay_required guards in close/watermark drop) and tell
                // the caller the commit exists instead of implying an abort.
                self.txn_replay_required = true;
                return Err(RegistryError::TxnCommittedButPublishFailed {
                    txn_id,
                    detail: e.to_string(),
                });
            }
            return Err(RegistryError::TableOp(format!(
                "transaction {txn_id} partially applied with WAL disabled: {e}"
            )));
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
