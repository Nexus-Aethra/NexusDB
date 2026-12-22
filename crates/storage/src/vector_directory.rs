//! Canonical 16B VectorRef directory operations on StorageEngine.
//!
//! Vector refs live directly in B+Tree leaf values. Ordinary KV entries keep
//! their existing 8B segment data_id representation, so both forms may coexist
//! in a SegmentV2 table under the reserved `vec:` key namespace.

use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace::{KIND_STRING, encode_string, split_string};
use crate::registry::RegistryError;
use crate::segment_table::{
    delete_vector_ref_raw, encode_vector_ref, lookup_vector_ref_raw, parse_vector_ref,
    put_vector_ref_raw, scan_vector_refs_mixed,
};
use crate::vector::VectorRef;
use crate::wal::{WalRecord, WalRecordKind};

impl StorageEngine {
    /// Inserts or replaces a canonical 16B VectorRef in the table B+Tree.
    pub async fn put_vector_ref(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        vector_ref: VectorRef,
    ) -> Result<(), RegistryError> {
        let pkey = encode_string(key);
        let root = self.vector_table_root(db, table).await?;
        let old_ref = lookup_vector_ref_raw(&mut self.pager, root, &pkey).await?;
        let new_root = put_vector_ref_raw(&mut self.pager, root, &pkey, vector_ref).await?;
        self.commit_epoch.advance();
        if let Some(wal) = self.wal.as_mut()
            && let Err(error) = wal.append_vector_put(
                db,
                table,
                &pkey,
                &encode_vector_ref(vector_ref),
                vector_ref.vector_id,
                new_root,
                self.commit_epoch.get(),
            )
        {
            let active_root = new_root.unwrap_or(root);
            let rollback = match old_ref {
                Some(old) => put_vector_ref_raw(&mut self.pager, active_root, &pkey, old).await,
                None => delete_vector_ref_raw(&mut self.pager, active_root, &pkey)
                    .await
                    .map(|_| None),
            };
            if let Err(rollback_error) = rollback {
                return Err(RegistryError::TableOp(format!(
                    "{error}; vector directory rollback failed: {rollback_error}"
                )));
            }
            if let Some(new_root) = new_root {
                self.update_table_root(db, table, new_root).await?;
            }
            return Err(RegistryError::TableOp(error.to_string()));
        }
        if let Some(new_root) = new_root {
            self.update_table_root(db, table, new_root).await?;
        }
        Ok(())
    }

    /// Looks up a canonical 16B VectorRef in the table B+Tree.
    pub async fn get_vector_ref(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<VectorRef>, RegistryError> {
        let pkey = encode_string(key);
        let root = self.vector_table_root(db, table).await?;
        Ok(lookup_vector_ref_raw(&mut self.pager, root, &pkey).await?)
    }

    /// Deletes a canonical 16B VectorRef from the table B+Tree.
    pub async fn delete_vector_ref(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<bool, RegistryError> {
        let pkey = encode_string(key);
        let root = self.vector_table_root(db, table).await?;
        let old_ref = lookup_vector_ref_raw(&mut self.pager, root, &pkey).await?;
        let existed = delete_vector_ref_raw(&mut self.pager, root, &pkey).await?;
        if existed {
            self.commit_epoch.advance();
            if let Some(wal) = self.wal.as_mut()
                && let Err(error) = wal.append_vector_del(
                    db,
                    table,
                    &pkey,
                    old_ref.map(|reference| reference.vector_id).unwrap_or(0),
                    old_ref.map(|reference| reference.generation).unwrap_or(0),
                    self.commit_epoch.get(),
                )
            {
                if let Some(old) = old_ref {
                    put_vector_ref_raw(&mut self.pager, root, &pkey, old).await?;
                }
                return Err(RegistryError::TableOp(error.to_string()));
            }
        }
        Ok(existed)
    }

    /// Scans canonical VectorRefs whose logical user key starts with `prefix`.
    /// Ordinary 8B segment entries are skipped.
    pub async fn scan_vector_refs(
        &mut self,
        db: &str,
        table: &str,
        prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, VectorRef)>, RegistryError> {
        let root = self.vector_table_root(db, table).await?;
        let mut out = Vec::new();
        scan_vector_refs_mixed(&mut self.pager, root, &[KIND_STRING], &mut |pkey, value| {
            if let Some(key) = split_string(pkey)
                && key.starts_with(prefix)
            {
                out.push((key.to_vec(), value));
            }
            ControlFlow::Continue(())
        })
        .await?;
        Ok(out)
    }

    pub(crate) async fn replay_vector_wal_record(
        &mut self,
        record: &WalRecord,
    ) -> Result<(), RegistryError> {
        let mut root = self.vector_table_root(&record.db, &record.table).await?;
        match record.kind {
            WalRecordKind::VectorPut => {
                let value = record.value.as_ref().ok_or_else(|| {
                    RegistryError::TableOp("vector WAL put is missing its ref".into())
                })?;
                let vector_ref = parse_vector_ref(value)?;
                if record.txn_id != 0 && self.pager.read(record.txn_id).await.is_ok() {
                    root = record.txn_id;
                    self.update_table_root(&record.db, &record.table, root)
                        .await?;
                }
                let new_root =
                    put_vector_ref_raw(&mut self.pager, root, &record.pkey, vector_ref).await?;
                if let Some(new_root) = new_root {
                    self.update_table_root(&record.db, &record.table, new_root)
                        .await?;
                }
            }
            WalRecordKind::VectorDelete => {
                if let Some(current) =
                    lookup_vector_ref_raw(&mut self.pager, root, &record.pkey).await?
                    && current.vector_id == record.data_id
                    && current.generation == record.txn_id
                {
                    delete_vector_ref_raw(&mut self.pager, root, &record.pkey).await?;
                }
            }
            _ => return Err(RegistryError::TableOp("not a vector WAL record".into())),
        }
        Ok(())
    }

    async fn vector_table_root(&mut self, db: &str, table: &str) -> Result<u64, RegistryError> {
        let db_handle = self.registry.open_db(db)?;
        db_handle
            .open_table_entry(&mut self.pager, table)
            .await?
            .map(|entry| entry.root_vpid)
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))
    }

    async fn update_table_root(
        &mut self,
        db: &str,
        table: &str,
        new_root: u64,
    ) -> Result<(), RegistryError> {
        // Publish the in-memory root first. If the subsequent directory write
        // fails, the VectorPut WAL still carries new_root for crash recovery.
        let db_handle = self.registry.open_db(db)?;
        db_handle.update_table_root(table, new_root);
        let db_handle = self.registry.open_db(db)?;
        db_handle
            .table_dir_mut()
            .update_table(&mut self.pager, table, new_root)
            .await?;
        Ok(())
    }
}
