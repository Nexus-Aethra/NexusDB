//! WAL replay for single-layer vector tables.

use crate::engine::StorageEngine;
use crate::registry::RegistryError;
use crate::vector::VectorRef;
use crate::vector_table::VectorIndexType;
use crate::wal::{WalRecord, WalRecordKind};

use super::map_table_op;

impl StorageEngine {
    pub(crate) async fn replay_vector_wal_record(
        &mut self,
        record: &WalRecord,
    ) -> Result<(), RegistryError> {
        let key = Self::vector_key(&record.db, &record.table);
        match record.kind {
            WalRecordKind::VectorPut => {
                let payload = record.value.as_ref().ok_or_else(|| {
                    RegistryError::TableOp("vector WAL put is missing payload".into())
                })?;
                self.ensure_vector_table_loaded(&record.db, &record.table, VectorIndexType::Flat)
                    .await?;
                if let Some(table) = self.vector_tables.get(&key)
                    && record.seq != 0
                    && record.seq <= table.meta.wal_seq
                {
                    return Ok(());
                }
                self.seal_vector_table_if_needed(&key, &record.pkey, payload)
                    .await?;
                let vector_ref = VectorRef {
                    vector_id: record.data_id,
                    generation: record.txn_id,
                };
                let Self { vector_tables, .. } = self;
                let table = vector_tables
                    .get_mut(&key)
                    .ok_or_else(|| RegistryError::TableOp("vector table not loaded".into()))?;
                table
                    .apply_replay_put(&record.pkey, payload, vector_ref)
                    .map_err(map_table_op)?;
                if record.seq > table.meta.wal_seq {
                    table.meta.wal_seq = record.seq;
                    table.meta_dirty = true;
                }
            }
            WalRecordKind::VectorDelete => {
                // A stale delete for a dropped/never-persisted table must not
                // materialize a new vector table during replay.
                if !self.vector_tables.contains_key(&key) {
                    let existing = {
                        let db_handle = self.registry.open_db(&record.db)?;
                        db_handle
                            .open_table_entry(&mut self.pager, &record.table)
                            .await?
                    };
                    let Some(entry) = existing else {
                        return Ok(());
                    };
                    if !matches!(
                        entry.table_format(),
                        Some(crate::table_directory::TableFormat::Vector { .. })
                    ) {
                        return Ok(());
                    }
                    self.load_vector_table_entry(&record.db, &record.table, entry)
                        .await?;
                }
                let Self { vector_tables, .. } = self;
                if let Some(table) = vector_tables.get_mut(&key) {
                    if record.seq != 0 && record.seq <= table.meta.wal_seq {
                        return Ok(());
                    }
                    table.apply_replay_delete(
                        &record.pkey,
                        VectorRef {
                            vector_id: record.data_id,
                            generation: record.txn_id,
                        },
                    );
                    if record.seq > table.meta.wal_seq {
                        table.meta.wal_seq = record.seq;
                        table.meta_dirty = true;
                    }
                }
            }
            _ => return Err(RegistryError::TableOp("not a vector WAL record".into())),
        }
        Ok(())
    }
}
