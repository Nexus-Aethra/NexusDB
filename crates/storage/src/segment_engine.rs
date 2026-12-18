//! StorageEngine integration for the segment-format data store (Phase 1).

use std::io;
use std::ops::ControlFlow;
use std::path::PathBuf;

use page::Vpid;

use crate::engine::StorageEngine;
use crate::registry::RegistryError;
use crate::segment_store::GcStats;
use crate::segment_table::SegmentBackend;
use crate::table_directory::{TABLE_FORMAT_SEGMENT_V2, TableEntry};
use crate::wal::WalRecord;

fn db_dir_name(db: &str) -> String {
    let mut s = String::from("db_");
    for b in db.as_bytes() {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Per-(shard, db) segment store observability snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentStoreStats {
    pub db: String,
    pub segments: usize,
    pub committed_bytes: u64,
    pub records: u64,
    pub alive_handles: usize,
    pub tombstone_handles: usize,
    pub free_handles: usize,
    pub pending_tombstones: usize,
    pub clean: bool,
}

impl StorageEngine {
    pub(crate) fn segment_db_dir(&self, db: &str) -> PathBuf {
        self.pager.block_dir.join("segments").join(db_dir_name(db))
    }

    pub(crate) fn ensure_segment_backend(&mut self, db: &str) -> Result<(), RegistryError> {
        if !self.segment_backends.contains_key(db) {
            let dir = self.segment_db_dir(db);
            let backend = SegmentBackend::open(&dir)?;
            self.segment_backends.insert(db.to_string(), backend);
        }
        Ok(())
    }

    /// Create a new segment-format table. The index page size must match the
    /// owning db's immutable 4/8/16/32 KiB page size.
    pub async fn create_segment_table(
        &mut self,
        db: &str,
        table: &str,
        page_size: u16,
    ) -> Result<u64, RegistryError> {
        let db_handle = self.registry.open_db(db)?;
        db_handle
            .create_table_segment(&mut self.pager, table, page_size)
            .await
    }

    pub async fn table_entry(
        &mut self,
        db: &str,
        table: &str,
    ) -> Result<Option<TableEntry>, RegistryError> {
        let db_handle = self.registry.open_db(db)?;
        db_handle.open_table_entry(&mut self.pager, table).await
    }

    pub(crate) async fn is_segment_table(
        &mut self,
        db: &str,
        table: &str,
    ) -> Result<bool, RegistryError> {
        Ok(self
            .table_entry(db, table)
            .await?
            .is_some_and(|e| e.format == TABLE_FORMAT_SEGMENT_V2))
    }

    pub fn sync_segment_backends(&mut self) -> io::Result<()> {
        for b in self.segment_backends.values_mut() {
            b.sync()?;
        }
        Ok(())
    }

    pub fn segments_clean(&self) -> bool {
        self.segment_backends
            .values()
            .all(|b| b.handles.is_clean() && b.segments.is_clean())
    }

    /// (segment file count, free handle count, all clean) for tests/observability.
    pub async fn segment_stats(&mut self, db: &str) -> Result<(usize, usize, bool), RegistryError> {
        self.ensure_segment_backend(db)?;
        let Self {
            segment_backends, ..
        } = self;
        let b = segment_backends.get_mut(db).unwrap();
        Ok((
            b.segments.segment_count(),
            b.handles.free_count(),
            b.handles.is_clean() && b.segments.is_clean(),
        ))
    }

    /// Read-only observability snapshot for segment stores (one row per db).
    ///
    /// Only inspects stores already opened or present on disk; never materializes
    /// an empty store for legacy-only databases.
    pub fn segment_stats_all(
        &mut self,
        db_filter: Option<&str>,
    ) -> Result<Vec<SegmentStoreStats>, RegistryError> {
        let dbs: Vec<String> = match db_filter {
            Some(db) => {
                if self.list_dbs().iter().any(|d| d == db) {
                    vec![db.to_string()]
                } else {
                    Vec::new()
                }
            }
            None => self.list_dbs(),
        };
        let mut out = Vec::new();
        for db in dbs {
            if !self.segment_backends.contains_key(&db) {
                let dir = self.segment_db_dir(&db);
                if !dir.exists() {
                    continue;
                }
                let backend = crate::segment_table::SegmentBackend::open(&dir)?;
                self.segment_backends.insert(db.clone(), backend);
            }
            let pending_tombstones: usize = self
                .segment_tombstone_counts
                .iter()
                .filter(|((d, _), _)| d == &db)
                .map(|(_, n)| *n)
                .sum();
            let (
                segments,
                committed_bytes,
                records,
                alive_handles,
                tombstone_handles,
                free_handles,
                clean,
            ) = {
                let Self {
                    segment_backends, ..
                } = self;
                let b = segment_backends.get_mut(&db).unwrap();
                let segments = b.segments.segment_count();
                let committed_bytes = b.segments.total_committed_bytes()?;
                let records = b.segments.total_record_count()?;
                let live = b.handles.collect_live()?;
                let alive_handles = live.iter().filter(|(_, e)| e.is_alive()).count();
                let tombstone_handles = live.iter().filter(|(_, e)| e.is_tombstone()).count();
                let free_handles = b.handles.free_count();
                let clean = b.handles.is_clean() && b.segments.is_clean();
                (
                    segments,
                    committed_bytes,
                    records,
                    alive_handles,
                    tombstone_handles,
                    free_handles,
                    clean,
                )
            };
            out.push(SegmentStoreStats {
                db,
                segments,
                committed_bytes,
                records,
                alive_handles,
                tombstone_handles,
                free_handles,
                pending_tombstones,
                clean,
            });
        }
        out.sort_by(|a, b| a.db.cmp(&b.db));
        Ok(out)
    }

    /// Background maintenance: purge tombstones for tables with enough
    /// accumulated deletes, and compact segment stores with multiple segments.
    /// Throttled to at most once per second.
    pub async fn maybe_segment_maintenance(&mut self) -> Result<(), RegistryError> {
        if self.last_segment_maint.elapsed() < std::time::Duration::from_millis(1000) {
            return Ok(());
        }
        self.last_segment_maint = std::time::Instant::now();
        self.run_segment_maintenance().await
    }

    /// Run tombstone purge + segment compaction immediately (bypasses the
    /// once-per-second throttle; exposed for maintenance/tests).
    pub async fn run_segment_maintenance(&mut self) -> Result<(), RegistryError> {
        let to_purge: Vec<(String, String)> = self
            .segment_tombstone_counts
            .iter()
            .filter(|(_, n)| **n >= 64)
            .map(|(k, _)| k.clone())
            .collect();
        for (db, table) in to_purge {
            let purged = self.purge_segment_tombstones(&db, &table).await?;
            let c = self
                .segment_tombstone_counts
                .entry((db.clone(), table.clone()))
                .or_insert(0);
            *c = c.saturating_sub(purged);
        }
        let dbs: Vec<String> = self.segment_backends.keys().cloned().collect();
        for db in dbs {
            let should_gc = self
                .segment_backends
                .get(&db)
                .is_some_and(|b| b.segments.segment_count() >= 3);
            if should_gc {
                let _ = self.compact_segment_store(&db).await?;
            }
        }
        Ok(())
    }

    pub async fn compact_segment_store(&mut self, db: &str) -> Result<GcStats, RegistryError> {
        self.ensure_segment_backend(db)?;
        let Self {
            segment_backends, ..
        } = self;
        let backend = segment_backends.get_mut(db).unwrap();
        Ok(backend.gc()?)
    }

    pub async fn purge_segment_tombstones(
        &mut self,
        db: &str,
        table: &str,
    ) -> Result<usize, RegistryError> {
        let Some(entry) = self.table_entry(db, table).await? else {
            return Err(RegistryError::TableNotFound(
                db.to_string(),
                table.to_string(),
            ));
        };
        if entry.format != TABLE_FORMAT_SEGMENT_V2 {
            return Ok(0);
        }
        self.ensure_segment_backend(db)?;
        let Self {
            pager,
            segment_backends,
            ..
        } = self;
        let backend = segment_backends.get_mut(db).unwrap();
        Ok(crate::segment_table::purge_tombstones(pager, entry.root_vpid, backend).await?)
    }

    pub(crate) async fn drop_segment_table_cleanup(
        &mut self,
        db: &str,
        table: &str,
    ) -> Result<usize, RegistryError> {
        let Some(entry) = self.table_entry(db, table).await? else {
            return Ok(0);
        };
        if entry.format != TABLE_FORMAT_SEGMENT_V2 {
            return Ok(0);
        }
        self.ensure_segment_backend(db)?;
        let Self {
            pager,
            segment_backends,
            ..
        } = self;
        let backend = segment_backends.get_mut(db).unwrap();
        Ok(
            crate::segment_table::drop_segment_table_cleanup(pager, entry.root_vpid, backend)
                .await?,
        )
    }

    pub(crate) fn drop_segment_db_cleanup(&mut self, db: &str) {
        if let Some(mut b) = self.segment_backends.remove(db) {
            let _ = b.sync();
        }
        let dir = self.pager.block_dir.join("segments").join(db_dir_name(db));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Route a physical-key prefix scan through the segment store when the
    /// table uses the new format; otherwise use the legacy registry scan.
    pub async fn table_scan_prefix_engine<F>(
        &mut self,
        db: &str,
        table: &str,
        root: Vpid,
        prefix: &[u8],
        f: &mut F,
    ) -> Result<(), RegistryError>
    where
        F: FnMut(&[u8], &[u8]) -> ControlFlow<()>,
    {
        if self.is_segment_table(db, table).await? {
            self.ensure_segment_backend(db)?;
            let Self {
                pager,
                segment_backends,
                ..
            } = self;
            let backend = segment_backends.get_mut(db).unwrap();
            crate::segment_table::seg_table_scan(
                pager, root, backend, prefix, prefix, true, 256, f,
            )
            .await?;
            Ok(())
        } else {
            crate::registry::table_scan_prefix(&mut self.pager, root, prefix, f).await
        }
    }

    /// Route a physical-key range scan through the segment store when needed.
    pub async fn table_scan_range_engine<F>(
        &mut self,
        db: &str,
        table: &str,
        root: Vpid,
        start: &[u8],
        prefix: &[u8],
        f: &mut F,
    ) -> Result<(), RegistryError>
    where
        F: FnMut(&[u8], &[u8]) -> ControlFlow<()>,
    {
        if self.is_segment_table(db, table).await? {
            self.ensure_segment_backend(db)?;
            let Self {
                pager,
                segment_backends,
                ..
            } = self;
            let backend = segment_backends.get_mut(db).unwrap();
            crate::segment_table::seg_table_scan(pager, root, backend, start, prefix, true, 256, f)
                .await?;
            Ok(())
        } else {
            crate::registry::table_scan_range(&mut self.pager, root, start, prefix, f).await
        }
    }

    /// WAL v2 replay for a segment-format table record.
    pub(crate) async fn replay_segment_wal_record(
        &mut self,
        rec: &WalRecord,
    ) -> Result<(), RegistryError> {
        let Some(entry) = self.table_entry(&rec.db, &rec.table).await? else {
            return Err(RegistryError::TableNotFound(
                rec.db.clone(),
                rec.table.clone(),
            ));
        };
        if entry.format != TABLE_FORMAT_SEGMENT_V2 {
            return Ok(());
        }
        self.ensure_segment_backend(&rec.db)?;
        let Self {
            pager,
            segment_backends,
            registry,
            ..
        } = self;
        let backend = segment_backends.get_mut(&rec.db).unwrap();
        let mut new_root = None;
        match &rec.value {
            Some(v) => {
                if rec.data_id != 0 {
                    new_root = crate::segment_table::seg_table_put_replay(
                        pager,
                        entry.root_vpid,
                        backend,
                        &rec.pkey,
                        v,
                        rec.data_id,
                        rec.txn_id,
                        rec.seq,
                        false,
                    )
                    .await?;
                } else {
                    let r = crate::segment_table::seg_table_put(
                        pager,
                        entry.root_vpid,
                        backend,
                        &rec.pkey,
                        v,
                        false,
                    )
                    .await?;
                    new_root = r.new_root;
                }
            }
            None => {
                if rec.data_id != 0 {
                    let _ = crate::segment_table::seg_table_delete_replay(
                        pager,
                        entry.root_vpid,
                        backend,
                        &rec.pkey,
                        rec.data_id,
                        rec.txn_id,
                        rec.seq,
                    )
                    .await?;
                } else {
                    let _ = crate::segment_table::seg_table_delete(
                        pager,
                        entry.root_vpid,
                        backend,
                        &rec.pkey,
                    )
                    .await?;
                }
            }
        }
        if let Some(nr) = new_root {
            let db_handle = registry.open_db(&rec.db)?;
            db_handle
                .table_dir_mut()
                .update_table(pager, &rec.table, nr)
                .await?;
            let db_handle = registry.open_db(&rec.db)?;
            db_handle.update_table_root(&rec.table, nr);
        }
        Ok(())
    }
}
