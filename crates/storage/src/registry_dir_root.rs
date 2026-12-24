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

    /// Persist one table's new root and refresh the in-memory mirrors.
    ///
    /// `TableDirectory::update_table` reports `Ok(false)` when the table is
    /// absent. Ignoring that would leave the catalog pointing at the pre-split
    /// root while the btree already split, so every key moved into the right
    /// half would be unreachable after reopen. Treat it as an error instead.
    ///
    /// The directory entry is updated first (a leaf update never splits), then
    /// the live cache is mirrored, and only then is the directory root written
    /// back. Mirroring before that write matters: if it fails, the process must
    /// still read through the new root instead of the stale pre-split one.
    pub async fn persist_table_root(
        &mut self,
        pager: &mut Pager,
        db: &str,
        table: &str,
        root_vpid: Vpid,
    ) -> Result<(), RegistryError> {
        let updated = self
            .update_table_recorded(pager, db, table, root_vpid)
            .await;
        match updated {
            Ok(true) => {}
            Ok(false) => {
                self.open_db(db)?.update_table_root(table, root_vpid);
                self.replay_required = true;
                return Err(RegistryError::TableNotFound(
                    db.to_string(),
                    table.to_string(),
                ));
            }
            Err(e) => {
                // The directory page may already be written before the batch
                // failed, so keep in-process reads on the new root instead of
                // the stale pre-split one.
                self.open_db(db)?.update_table_root(table, root_vpid);
                // Retry once: the update is an idempotent in-place value write,
                // and a transient batch failure would otherwise leave the
                // directory entry on disk pointing at the pre-split root.
                let retry = self
                    .update_table_recorded(pager, db, table, root_vpid)
                    .await;
                match retry {
                    Ok(true) => {}
                    Ok(false) => {
                        self.replay_required = true;
                        return Err(RegistryError::TableNotFound(
                            db.to_string(),
                            table.to_string(),
                        ));
                    }
                    Err(_) => {
                        self.replay_required = true;
                        return Err(e);
                    }
                }
            }
        }
        // The directory entry now points at the new root, so mirror it in the
        // live cache first: a failed MetaPage write below must not leave the
        // process reading through the stale pre-split root.
        self.open_db(db)?.update_table_root(table, root_vpid);
        // A directory leaf update never splits, but the recorded root can still
        // lag behind if an earlier write-back failed. The table entry already
        // moved, so a failed write-back here cannot be left behind by a close
        // that purges the WAL: mark the registry for replay-on-reopen instead.
        if let Err(e) = self.persist_table_dir_root(pager, db).await {
            self.replay_required = true;
            return Err(e);
        }
        Ok(())
    }

    async fn update_table_recorded(
        &mut self,
        pager: &mut Pager,
        db: &str,
        table: &str,
        root_vpid: Vpid,
    ) -> Result<bool, RegistryError> {
        #[cfg(test)]
        if self.fail_table_root_updates > 0 {
            self.fail_table_root_updates -= 1;
            return Err(RegistryError::TableDir(
                crate::table_directory::TableDirError::PageOp(
                    "injected update_table failure".into(),
                ),
            ));
        }
        Ok(self
            .open_db(db)?
            .table_dir_mut()
            .update_table(pager, table, root_vpid)
            .await?)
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
            match self.persist_table_dir_root(pager, &name).await {
                Ok(c) => changed |= c,
                Err(e) => {
                    self.replay_required = true;
                    return Err(e);
                }
            }
        }
        Ok(changed)
    }

    /// Compensate a failed create: remove the table from the catalog and try
    /// once more to persist the directory root, which may already have moved.
    async fn rollback_table_create(
        &mut self,
        pager: &mut Pager,
        db: &str,
        table: &str,
    ) -> Result<(), RegistryError> {
        let dropped = match self.open_db(db)?.drop_table(pager, table).await {
            Ok(dropped) => dropped,
            Err(e) => {
                self.replay_required = true;
                return Err(e);
            }
        };
        if dropped {
            // Inserting the table may have split the directory btree; the old
            // MetaPage root then points at the left half only. A failed
            // write-back here must fail-stop until reopen (close retries the
            // root write-back before retaining the WAL).
            if let Err(e) = self.persist_table_dir_root(pager, db).await {
                self.replay_required = true;
                return Err(e);
            }
        }
        Ok(())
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
            return match self.rollback_table_create(pager, db, table).await {
                // A failed compensation is surfaced alongside the original
                // error: the catalog is then inconsistent and callers must not
                // treat the create as merely "not durable".
                Ok(()) => Err(err),
                Err(rollback) => Err(RegistryError::TableOp(format!(
                    "create {db}.{table} could not persist the directory root ({err}); \
                     compensating drop also failed ({rollback}); the catalog is inconsistent"
                ))),
            };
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
            return match self.rollback_table_create(pager, db, table).await {
                Ok(()) => Err(err),
                Err(rollback) => Err(RegistryError::TableOp(format!(
                    "create {db}.{table} could not persist the directory root ({err}); \
                     compensating drop also failed ({rollback}); the catalog is inconsistent"
                ))),
            };
        }
        Ok(root)
    }
}
