//! Point mutations and async-search snapshots for vector tables.

use crate::engine::StorageEngine;
use crate::registry::RegistryError;
use crate::table_directory::TableFormat;
use crate::vector::VectorRef;
use crate::vector_table::{VectorIndexType, VectorTableSnapshot};

use super::map_table_op;

impl StorageEngine {
    pub(super) async fn seal_vector_table_if_needed(
        &mut self,
        key: &(String, String),
        key_bytes: &[u8],
        payload: &[u8],
    ) -> Result<(), RegistryError> {
        let need_seal = match self.vector_tables.get(key) {
            Some(table) => !table.would_fit(key_bytes, payload),
            None => return Err(RegistryError::TableOp("vector table not loaded".into())),
        };
        if !need_seal {
            return Ok(());
        }
        let record_len = self
            .vector_tables
            .get(key)
            .map(|table| table.record_len_for(key_bytes, payload))
            .unwrap_or(0);
        if record_len > crate::vector_table::VECTOR_EXTENT_CAPACITY {
            return Err(RegistryError::TableOp(
                "vector record exceeds extent capacity".into(),
            ));
        }
        if self
            .vector_tables
            .get(key)
            .is_some_and(|table| table.active.is_empty())
        {
            return Err(RegistryError::TableOp(
                "vector active extent cannot fit record".into(),
            ));
        }
        {
            let Self {
                vector_tables,
                extent_allocator,
                ..
            } = self;
            let table = vector_tables.get_mut(key).expect("checked above");
            table.seal_active(extent_allocator).map_err(map_table_op)?;
        }
        {
            let Self {
                vector_tables,
                pager,
                ..
            } = self;
            let table = vector_tables.get_mut(key).expect("checked above");
            table.persist_meta(pager).await.map_err(map_table_op)?;
        }
        Ok(())
    }

    /// Insert/replace one vector in a single-layer vector table.
    pub async fn vector_table_put(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        payload: &[u8],
    ) -> Result<VectorRef, RegistryError> {
        self.ensure_vector_table_loaded(db, table, VectorIndexType::Flat)
            .await?;
        let tkey = Self::vector_key(db, table);
        self.seal_vector_table_if_needed(&tkey, key, payload)
            .await?;
        let (vector_ref, epoch) = {
            let vector_table = self.vector_tables.get_mut(&tkey).expect("loaded above");
            let (vector_ref, _replaced) = vector_table.put(key, payload).map_err(map_table_op)?;
            (vector_ref, vector_table.meta.epoch)
        };
        if let Some(wal) = self.wal.as_mut() {
            wal.append_vector_put(
                db,
                table,
                key,
                payload,
                vector_ref.vector_id,
                Some(vector_ref.generation),
                epoch,
            )
            .map_err(RegistryError::Io)?;
        }
        self.commit_epoch.advance();
        Ok(vector_ref)
    }

    /// Read one vector payload by full logical key.
    pub async fn vector_table_get(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        let tkey = Self::vector_key(db, table);
        if !self.vector_tables.contains_key(&tkey) {
            let existing = {
                let db_handle = self.registry.open_db(db)?;
                db_handle.open_table_entry(&mut self.pager, table).await?
            };
            let Some(entry) = existing else {
                return Ok(None);
            };
            if !matches!(entry.table_format(), Some(TableFormat::Vector { .. })) {
                return Ok(None);
            }
            self.load_vector_table_entry(db, table, entry).await?;
        }
        let vector_table = self.vector_tables.get(&tkey).expect("loaded above");
        vector_table.get(key).map_err(map_table_op)
    }

    /// Soft-delete one vector key.  Returns the deleted ref when it existed.
    pub async fn vector_table_delete(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<VectorRef>, RegistryError> {
        // Attempt to load an existing vector table; missing table is a no-op delete.
        let tkey = Self::vector_key(db, table);
        if !self.vector_tables.contains_key(&tkey) {
            let existing = {
                let db_handle = self.registry.open_db(db)?;
                db_handle.open_table_entry(&mut self.pager, table).await?
            };
            let Some(entry) = existing else {
                return Ok(None);
            };
            if !matches!(entry.table_format(), Some(TableFormat::Vector { .. })) {
                return Ok(None);
            }
            self.load_vector_table_entry(db, table, entry).await?;
        }
        let (deleted, epoch) = {
            let vector_table = self.vector_tables.get_mut(&tkey).expect("loaded above");
            let deleted = vector_table.delete(key);
            if deleted.is_some() {
                vector_table.meta.epoch = vector_table.meta.epoch.saturating_add(1);
            }
            (deleted, vector_table.meta.epoch)
        };
        if let Some(old) = deleted {
            if let Some(wal) = self.wal.as_mut() {
                wal.append_vector_del(db, table, key, old.vector_id, old.generation, epoch)
                    .map_err(RegistryError::Io)?;
            }
            self.commit_epoch.advance();
        }
        Ok(deleted)
    }

    /// Snapshot live entries matching `prefix` for async Flat search.
    pub async fn vector_table_snapshot(
        &mut self,
        db: &str,
        table: &str,
        prefix: &[u8],
    ) -> Result<Option<VectorTableSnapshot>, RegistryError> {
        let tkey = Self::vector_key(db, table);
        if !self.vector_tables.contains_key(&tkey) {
            let existing = {
                let db_handle = self.registry.open_db(db)?;
                db_handle.open_table_entry(&mut self.pager, table).await?
            };
            let Some(entry) = existing else {
                return Ok(None);
            };
            if !matches!(entry.table_format(), Some(TableFormat::Vector { .. })) {
                return Ok(None);
            }
            self.load_vector_table_entry(db, table, entry).await?;
        }
        Ok(self
            .vector_tables
            .get(&tkey)
            .map(|table| table.snapshot(prefix)))
    }

    pub fn vector_table_extent_count(&self, db: &str, table: &str) -> Option<usize> {
        self.vector_tables
            .get(&Self::vector_key(db, table))
            .map(|table| table.meta.extents.len())
    }

    pub fn vector_table_live_count(&self, db: &str, table: &str) -> Option<usize> {
        self.vector_tables
            .get(&Self::vector_key(db, table))
            .map(|table| table.live.len())
    }

    pub fn vector_table_meta(
        &self,
        db: &str,
        table: &str,
    ) -> Option<&crate::vector_table::VectorTableMeta> {
        self.vector_tables
            .get(&Self::vector_key(db, table))
            .map(|table| &table.meta)
    }
}
