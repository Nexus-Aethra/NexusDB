//! Write-back of a TableDirectory root that moved when the directory btree
//! split.
//!
//! A `TableDirectory` is a real btree: once enough tables exist its root leaf
//! splits and the btree adopts a new internal root. That new root lives only in
//! `DbHandle::table_dir` unless it is written back to the MetaPage, so a reopen
//! would start at the old (now left-half) leaf and silently lose every table in
//! the right half of the catalog.

use page::Vpid;

use crate::meta_page::META_VPID;
use crate::pager::Pager;
use crate::registry::{DbRegistry, RegistryError};
use crate::vector_table::VectorIndexType;

impl DbRegistry {
    /// Persist `db`'s table-directory root when the directory btree grew a new
    /// root since the MetaPage was last written.
    ///
    /// The new page image is built without touching the in-memory mirror and
    /// the mirror is only advanced after `write_page` succeeds, so a failed
    /// write leaves the old recorded root in place and can be retried.
    pub async fn persist_table_dir_root(
        &mut self,
        pager: &mut Pager,
        db: &str,
    ) -> Result<bool, RegistryError> {
        let root = self.open_db(db)?.table_dir.root_vpid;
        let Some(recorded) = self.meta.get_db_entry(db) else {
            return Err(RegistryError::DbNotFound(db.to_string()));
        };
        if recorded.root_vpid == root {
            return Ok(false);
        }
        let Some(meta_page) = self.meta.flush_with_db_root(db, root) else {
            return Err(RegistryError::DbNotFound(db.to_string()));
        };
        pager.write_page(META_VPID, meta_page).await?;
        self.meta.update_db_root(db, root);
        Ok(true)
    }

    /// Persist every db whose table-directory root moved since the last
    /// write-back. Called before flushing the pager so a previously failed
    /// write-back is retried even without another catalog mutation.
    pub async fn persist_all_table_dir_roots(
        &mut self,
        pager: &mut Pager,
    ) -> Result<bool, RegistryError> {
        let names: Vec<String> = self.dbs.keys().cloned().collect();
        let mut changed = false;
        for name in names {
            changed |= self.persist_table_dir_root(pager, &name).await?;
        }
        Ok(changed)
    }

    /// Compensate a failed create: remove the table from the catalog and try
    /// once more to persist the directory root, which may already have moved.
    async fn rollback_table_create(&mut self, pager: &mut Pager, db: &str, table: &str) {
        if let Ok(handle) = self.open_db(db) {
            let _ = handle.drop_table(pager, table).await;
        }
        let _ = self.persist_table_dir_root(pager, db).await;
    }

    /// Create a segment table through the registry so a directory root split
    /// is persisted to the MetaPage. On write-back failure the new table is
    /// rolled back so callers never observe a half-committed catalog.
    pub async fn create_table_segment(
        &mut self,
        pager: &mut Pager,
        db: &str,
        table: &str,
        page_size: u16,
    ) -> Result<Vpid, RegistryError> {
        let root = self
            .open_db(db)?
            .create_table_segment(pager, table, page_size)
            .await?;
        if let Err(err) = self.persist_table_dir_root(pager, db).await {
            self.rollback_table_create(pager, db, table).await;
            return Err(err);
        }
        Ok(root)
    }

    /// Create a vector table through the registry so a directory root split
    /// is persisted to the MetaPage. On write-back failure the new table is
    /// rolled back so callers never observe a half-committed catalog.
    pub async fn create_table_vector(
        &mut self,
        pager: &mut Pager,
        db: &str,
        table: &str,
        page_size: u16,
        index_type: VectorIndexType,
    ) -> Result<Vpid, RegistryError> {
        let root = self
            .open_db(db)?
            .create_table_vector(pager, table, page_size, index_type)
            .await?;
        if let Err(err) = self.persist_table_dir_root(pager, db).await {
            self.rollback_table_create(pager, db, table).await;
            return Err(err);
        }
        Ok(root)
    }
}
