//! Lock-free-ish atomic metrics for the P1 page store.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub(crate) struct Metrics {
    pub ops: AtomicU64,
    pub read_ops: AtomicU64,
    pub write_ops: AtomicU64,
    pub allocs: AtomicU64,
    pub frees: AtomicU64,
    pub batches_committed: AtomicU64,
    pub batches_failed: AtomicU64,
    pub savepoints_created: AtomicU64,
    pub rollbacks: AtomicU64,
    pub leased_pages: AtomicU64,
    pub total_leases: AtomicU64,
    pub fsync_count: AtomicU64,
    pub wal_bytes_total: AtomicU64,
    pub wal_bytes_written: AtomicU64,
    pub wal_bytes_buffered: AtomicU64,
    pub wal_frames_written: AtomicU64,
    pub disk_write_calls: AtomicU64,
    pub errors: AtomicU64,
    pub checkpoints: AtomicU64,
    pub flushes: AtomicU64,
    pub metadata_ops: AtomicU64,
    pub reclaimed_pages: AtomicU64,
}

impl Metrics {
    pub fn inc(counter: &AtomicU64, by: u64) {
        if by != 0 {
            counter.fetch_add(by, Ordering::Relaxed);
        }
    }

    pub fn dec(counter: &AtomicU64, by: u64) {
        let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
            Some(cur.saturating_sub(by))
        });
    }

    pub fn snapshot(&self) -> StoreMetrics {
        StoreMetrics {
            ops: self.ops.load(Ordering::Relaxed),
            read_ops: self.read_ops.load(Ordering::Relaxed),
            write_ops: self.write_ops.load(Ordering::Relaxed),
            allocs: self.allocs.load(Ordering::Relaxed),
            frees: self.frees.load(Ordering::Relaxed),
            batches_committed: self.batches_committed.load(Ordering::Relaxed),
            batches_failed: self.batches_failed.load(Ordering::Relaxed),
            savepoints_created: self.savepoints_created.load(Ordering::Relaxed),
            rollbacks: self.rollbacks.load(Ordering::Relaxed),
            leased_pages: self.leased_pages.load(Ordering::Relaxed),
            total_leases: self.total_leases.load(Ordering::Relaxed),
            fsync_count: self.fsync_count.load(Ordering::Relaxed),
            wal_bytes_total: self.wal_bytes_total.load(Ordering::Relaxed),
            wal_bytes_written: self.wal_bytes_written.load(Ordering::Relaxed),
            wal_bytes_buffered: self.wal_bytes_buffered.load(Ordering::Relaxed),
            wal_frames_written: self.wal_frames_written.load(Ordering::Relaxed),
            disk_write_calls: self.disk_write_calls.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            checkpoints: self.checkpoints.load(Ordering::Relaxed),
            flushes: self.flushes.load(Ordering::Relaxed),
            metadata_ops: self.metadata_ops.load(Ordering::Relaxed),
            reclaimed_pages: self.reclaimed_pages.load(Ordering::Relaxed),
        }
    }
}

/// Public metrics snapshot. Counters are monotonic except `leased_pages` and
/// `wal_bytes_buffered`, which are current levels.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreMetrics {
    pub ops: u64,
    pub read_ops: u64,
    pub write_ops: u64,
    pub allocs: u64,
    pub frees: u64,
    pub batches_committed: u64,
    pub batches_failed: u64,
    pub savepoints_created: u64,
    pub rollbacks: u64,
    /// Currently leased distinct pages across all spaces.
    pub leased_pages: u64,
    /// Cumulative lease acquisitions.
    pub total_leases: u64,
    /// Actual `fsync`/`sync_all` calls performed (WAL, snapshot, dir).
    pub fsync_count: u64,
    /// Total serialized WAL frame bytes generated.
    pub wal_bytes_total: u64,
    /// WAL bytes actually written to `wal.log`.
    pub wal_bytes_written: u64,
    /// WAL bytes still held in memory (Relaxed mode before flush).
    pub wal_bytes_buffered: u64,
    /// WAL frames written to disk.
    pub wal_frames_written: u64,
    /// Write syscall batches (WAL appends / snapshot writes).
    pub disk_write_calls: u64,
    /// Errors returned by public store/page-space APIs (per failed call).
    pub errors: u64,
    pub checkpoints: u64,
    pub flushes: u64,
    pub metadata_ops: u64,
    pub reclaimed_pages: u64,
}
