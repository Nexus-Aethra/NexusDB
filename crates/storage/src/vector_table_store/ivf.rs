//! Static IVF training entry point on the storage engine.

use crate::engine::StorageEngine;
use crate::registry::RegistryError;
use crate::table_directory::TableFormat;
use crate::vector_table::{IvfTrainSummary, VectorIndexType};

use super::map_table_op;

impl StorageEngine {
    /// Train (or retrain) a static IVF index over the live vectors of `db.table`.
    ///
    /// `nlist == 0` selects a default list count from the live vector count;
    /// `nprobe == 0` selects a default probe count from `nlist`.
    pub async fn train_vector_ivf(
        &mut self,
        db: &str,
        table: &str,
        nlist: u32,
        nprobe: u32,
    ) -> Result<IvfTrainSummary, RegistryError> {
        self.ensure_writable()?;
        let key = Self::vector_key(db, table);
        if !self.vector_tables.contains_key(&key) {
            let existing = {
                let db_handle = self.registry.open_db(db)?;
                db_handle.open_table_entry(&mut self.pager, table).await?
            };
            let Some(entry) = existing else {
                return Err(RegistryError::TableOp(format!(
                    "vector table {db}.{table} not found"
                )));
            };
            match entry.table_format() {
                Some(TableFormat::Vector {
                    index_type: VectorIndexType::Ivf,
                }) => {
                    self.load_vector_table_entry(db, table, entry).await?;
                }
                Some(TableFormat::Vector { .. }) => {
                    return Err(RegistryError::TableOp(format!(
                        "vector table {db}.{table} is not an ivf table"
                    )));
                }
                _ => {
                    return Err(RegistryError::TableOp(format!(
                        "table {db}.{table} is not a vector table"
                    )));
                }
            }
        }
        let summary = {
            let Self {
                vector_tables,
                extent_allocator,
                ..
            } = self;
            let vt = vector_tables
                .get_mut(&key)
                .ok_or_else(|| RegistryError::TableOp("vector table not loaded".into()))?;
            if vt.meta.index_type != VectorIndexType::Ivf {
                return Err(RegistryError::TableOp(format!(
                    "vector table {db}.{table} is not an ivf table"
                )));
            }
            vt.train_ivf_in_place(extent_allocator, nlist, nprobe)
                .map_err(map_table_op)?
        };
        {
            let Self {
                vector_tables,
                pager,
                ..
            } = self;
            let table = vector_tables.get_mut(&key).expect("loaded above");
            table.persist_meta(pager).await.map_err(map_table_op)?;
        }
        self.commit_epoch.advance();
        Ok(summary)
    }
}
