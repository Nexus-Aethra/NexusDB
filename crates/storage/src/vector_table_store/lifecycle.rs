//! Vector table catalog lifecycle: create, lazy load and catalog scan.

use crate::engine::StorageEngine;
use crate::registry::RegistryError;
use crate::table_directory::{TableEntry, TableFormat};
use crate::vector_table::{VectorIndexType, VectorTable, initial_vector_meta_page};

use super::map_table_op;

impl StorageEngine {
    async fn segment_root_is_empty(&mut self, root_vpid: u64) -> Result<bool, RegistryError> {
        let page = self
            .pager
            .read(root_vpid)
            .await
            .map_err(RegistryError::Io)?;
        Ok(page::page_type(&page) == page::PageType::Leaf && page::page_key_count(&page) == 0)
    }

    pub(super) async fn load_vector_table_entry(
        &mut self,
        db: &str,
        table: &str,
        entry: TableEntry,
    ) -> Result<(), RegistryError> {
        let key = Self::vector_key(db, table);
        let block_dir = self.pager.block_dir.clone();
        let loaded = VectorTable::load(&mut self.pager, entry.root_vpid, &block_dir)
            .await
            .map_err(map_table_op)?;
        self.vector_tables.insert(key, loaded);
        Ok(())
    }

    /// Create a dedicated vector table with a fixed index family.
    pub async fn create_vector_table(
        &mut self,
        db: &str,
        table: &str,
        index_type: VectorIndexType,
    ) -> Result<u64, RegistryError> {
        self.ensure_writable()?;
        let page_size = self
            .registry
            .db_page_size(db)
            .ok_or_else(|| RegistryError::DbNotFound(db.to_string()))?;
        let existing = {
            let db_handle = self.registry.open_db(db)?;
            db_handle.open_table_entry(&mut self.pager, table).await?
        };
        if let Some(entry) = existing {
            return match entry.table_format() {
                Some(TableFormat::Vector {
                    index_type: existing_index,
                }) if existing_index == index_type => {
                    if !self
                        .vector_tables
                        .contains_key(&Self::vector_key(db, table))
                    {
                        self.load_vector_table_entry(db, table, entry).await?;
                    }
                    Ok(entry.root_vpid)
                }
                Some(TableFormat::Vector {
                    index_type: existing_index,
                }) => Err(RegistryError::TableOp(format!(
                    "vector table {db}.{table} is fixed to index_type {} (requested {})",
                    existing_index.as_str(),
                    index_type.as_str()
                ))),
                _ => Err(RegistryError::TableOp(format!(
                    "table {db}.{table} already exists with a non-vector format"
                ))),
            };
        }
        let root = self
            .registry
            .create_table_vector(&mut self.pager, db, table, page_size, index_type)
            .await?;
        let entry = TableEntry::vector(root, page_size, index_type);
        self.commit_epoch.advance();
        self.load_vector_table_entry(db, table, entry).await?;
        Ok(root)
    }

    /// Load an existing vector table, lazily upgrading an empty segment_v2
    /// table so legacy create_table + PUTVEC callers keep working.
    pub async fn ensure_vector_table_loaded(
        &mut self,
        db: &str,
        table: &str,
        default_index_type: VectorIndexType,
    ) -> Result<(), RegistryError> {
        self.ensure_vector_table_loaded_inner(db, table, default_index_type, true)
            .await
    }

    /// Read/search/delete accessor that never converts an existing segment_v2
    /// table into a vector table. Only PUTVEC (or explicit create_vector_table)
    /// may upgrade an empty legacy table.
    pub async fn ensure_vector_table_loaded_read_only(
        &mut self,
        db: &str,
        table: &str,
        default_index_type: VectorIndexType,
    ) -> Result<(), RegistryError> {
        self.ensure_vector_table_loaded_inner(db, table, default_index_type, false)
            .await
    }

    async fn ensure_vector_table_loaded_inner(
        &mut self,
        db: &str,
        table: &str,
        default_index_type: VectorIndexType,
        allow_segment_upgrade: bool,
    ) -> Result<(), RegistryError> {
        let key = Self::vector_key(db, table);
        if self.vector_tables.contains_key(&key) {
            return Ok(());
        }
        let existing = {
            let db_handle = self.registry.open_db(db)?;
            db_handle.open_table_entry(&mut self.pager, table).await?
        };
        let Some(entry) = existing else {
            if !allow_segment_upgrade {
                return Ok(());
            }
            self.create_vector_table(db, table, default_index_type)
                .await?;
            return Ok(());
        };
        match entry.table_format() {
            Some(TableFormat::Vector { .. }) => {
                self.load_vector_table_entry(db, table, entry).await?;
                Ok(())
            }
            Some(TableFormat::SegmentV2) => {
                if !self.segment_root_is_empty(entry.root_vpid).await? {
                    return Err(RegistryError::TableOp(format!(
                        "table {db}.{table} contains non-vector segment data"
                    )));
                }
                if !allow_segment_upgrade {
                    return Ok(());
                }
                self.ensure_writable()?;
                let page = initial_vector_meta_page(entry.page_size as usize, default_index_type);
                let new_root = self
                    .pager
                    .create(crate::page_pool::PageBuf::from_vec(page))
                    .await
                    .map_err(RegistryError::Io)?;
                let new_entry = TableEntry::vector(new_root, entry.page_size, default_index_type);
                {
                    let db_handle = self.registry.open_db(db)?;
                    let replaced = match db_handle
                        .replace_table_entry(&mut self.pager, table, new_entry)
                        .await
                    {
                        Ok(replaced) => replaced,
                        Err(e) => {
                            self.registry.replay_required = true;
                            return Err(e);
                        }
                    };
                    if !replaced {
                        self.registry.replay_required = true;
                        return Err(RegistryError::TableNotFound(
                            db.to_string(),
                            table.to_string(),
                        ));
                    }
                }
                self.vector_tables.remove(&key);
                self.load_vector_table_entry(db, table, new_entry).await?;
                Ok(())
            }
            None => Err(RegistryError::TableOp(format!(
                "table {db}.{table} has an unknown format"
            ))),
        }
    }

    /// Load every vector table from the catalog (used by shard rebuild).
    pub async fn load_all_vector_tables(&mut self) -> Result<(), RegistryError> {
        let dbs = self.list_dbs();
        let mut wanted: Vec<(String, String, TableEntry)> = Vec::new();
        for db in dbs {
            let tables = self.list_tables(&db)?;
            for table in tables {
                if let Some(entry) = self.table_entry(&db, &table).await?
                    && matches!(entry.table_format(), Some(TableFormat::Vector { .. }))
                {
                    wanted.push((db.clone(), table, entry));
                }
            }
        }
        for (db, table, entry) in wanted {
            if !self
                .vector_tables
                .contains_key(&Self::vector_key(&db, &table))
            {
                self.load_vector_table_entry(&db, &table, entry).await?;
            }
        }
        Ok(())
    }
}
