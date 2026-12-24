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
    pub async fn persist_table_dir_root(
        &mut self,
        pager: &mut Pager,
        db: &str,
    ) -> Result<(), RegistryError> {
        let root = self.open_db(db)?.table_dir.root_vpid;
        let recorded = self.meta.get_db_entry(db).map(|entry| entry.root_vpid);
        if recorded == Some(root) {
            return Ok(());
        }
        if !self.meta.update_db_root(db, root) {
            return Err(RegistryError::DbNotFound(db.to_string()));
        }
        let meta_page = self.meta.flush();
        pager.write_page(META_VPID, meta_page).await?;
        Ok(())
    }

    /// Create a segment table through the registry so a directory root split
    /// is persisted to the MetaPage.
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
        self.persist_table_dir_root(pager, db).await?;
        Ok(root)
    }

    /// Create a vector table through the registry so a directory root split
    /// is persisted to the MetaPage.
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
        self.persist_table_dir_root(pager, db).await?;
        Ok(root)
    }
}
