//! Vector table checkpointing and incremental block compaction.

use crate::engine::StorageEngine;
use crate::registry::RegistryError;
use crate::vector_table::VectorCompactionStats;

use super::map_table_op;

/// Aggregate compaction result across loaded vector tables.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VectorCompactionSummary {
    pub tables_compacted: usize,
    pub extents_rewritten: usize,
    pub records_rewritten: usize,
    pub dead_records_removed: usize,
    pub bytes_reclaimed: u64,
}

impl StorageEngine {
    /// True when every loaded vector table has no uncheckpointed WAL state.
    pub(crate) fn vector_tables_checkpointed(&self) -> bool {
        self.vector_tables
            .values()
            .all(|table| table.active.is_empty() && !table.meta_dirty)
    }

    /// Mark vector free extents as durably released after a pager checkpoint.
    pub(crate) fn mark_vector_free_extents_durable(&mut self) {
        for table in self.vector_tables.values_mut() {
            table.mark_free_extents_durable();
        }
    }

    /// True when at least one loaded vector table has active records or
    /// uncheckpointed metadata. Derived from `vector_tables_checkpointed` so
    /// the idle checkpoint and WAL segment deletion cannot drift apart.
    pub fn has_pending_vector_checkpoint(&self) -> bool {
        !self.vector_tables_checkpointed()
    }

    /// Idle-time vector checkpoint used by the shard loop. Only runs when the
    /// async pager pipeline is empty; flushes vector state plus pager metadata
    /// and then releases WAL segments made obsolete by the checkpoint.
    pub async fn checkpoint_vector_tables(&mut self) -> Result<bool, RegistryError> {
        if self.registry.replay_required {
            return Ok(false);
        }
        if self.pager.total_async_backlog() != 0 || !self.has_pending_vector_checkpoint() {
            return Ok(false);
        }
        self.flush().await.map_err(RegistryError::Io)?;
        self.wal_barrier().await.map_err(RegistryError::Io)?;
        self.wal_seal().map_err(RegistryError::Io)?;
        self.wal_drop_sealed_if_meta_flushed()
            .map_err(RegistryError::Io)?;
        Ok(true)
    }

    /// Seal active buffers and publish metadata before the pager checkpoints.
    pub async fn flush_vector_tables(&mut self) -> std::io::Result<()> {
        let keys: Vec<(String, String)> = self.vector_tables.keys().cloned().collect();
        for key in keys {
            let Self {
                vector_tables,
                pager,
                extent_allocator,
                ..
            } = self;
            let table = vector_tables
                .get_mut(&key)
                .ok_or_else(|| std::io::Error::other("vector table vanished"))?;
            let sealed = table
                .seal_active(extent_allocator)
                .map_err(|error| std::io::Error::other(error.to_string()))?;
            if table.meta.index_type == crate::vector_table::VectorIndexType::Ivf
                && table.ivf.is_none()
                && !table.live.is_empty()
            {
                table
                    .train_ivf_in_place(extent_allocator, 0, 0)
                    .map_err(|error| std::io::Error::other(error.to_string()))?;
            }
            let ivf_changed = table
                .persist_ivf_if_dirty(extent_allocator)
                .map_err(|error| std::io::Error::other(error.to_string()))?;
            if sealed || ivf_changed || table.meta_dirty {
                table
                    .persist_meta(pager)
                    .await
                    .map_err(|error| std::io::Error::other(error.to_string()))?;
            }
        }
        Ok(())
    }

    /// Incremental block-level vector compaction across loaded tables.
    pub async fn compact_vector_tables(
        &mut self,
        threshold_percent: u32,
    ) -> Result<VectorCompactionSummary, RegistryError> {
        self.ensure_writable()?;
        self.load_all_vector_tables().await?;
        let keys: Vec<(String, String)> = self.vector_tables.keys().cloned().collect();
        let mut summary = VectorCompactionSummary::default();
        for key in keys {
            let stats: VectorCompactionStats = {
                let Self {
                    vector_tables,
                    extent_allocator,
                    ..
                } = self;
                let table = vector_tables.get_mut(&key).expect("key from map");
                if !table.needs_compaction(threshold_percent) && table.active.is_empty() {
                    continue;
                }
                table
                    .compact(extent_allocator, threshold_percent)
                    .map_err(map_table_op)?
            };
            let dirty = self
                .vector_tables
                .get(&key)
                .is_some_and(|table| table.meta_dirty);
            if stats.extents_rewritten > 0 {
                summary.tables_compacted += 1;
                summary.extents_rewritten += stats.extents_rewritten;
                summary.records_rewritten += stats.records_rewritten;
                summary.dead_records_removed += stats.dead_records_removed;
                summary.bytes_reclaimed += stats.bytes_reclaimed;
            }
            if stats.extents_rewritten > 0 || dirty {
                let Self {
                    vector_tables,
                    pager,
                    ..
                } = self;
                let table = vector_tables.get_mut(&key).expect("key from map");
                table.persist_meta(pager).await.map_err(map_table_op)?;
                self.commit_epoch.advance();
            }
        }
        Ok(summary)
    }
}
