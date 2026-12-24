use std::io;

use super::super::{manifest, segment_fs};
use super::WalWriter;

impl WalWriter {
    /// Commit sealed segments as checkpointed: persist the segment LSN
    /// watermark, then reclaim contiguous leading sealed/rolled segments whose
    /// max LSN is covered by the watermark. Deletion failures keep the failed
    /// segment and return an error for retry.
    pub fn drop_sealed(&mut self) -> io::Result<()> {
        let result = self.drop_sealed_inner();
        if result.is_err() {
            self.stats.delete_failures = self.stats.delete_failures.saturating_add(1);
        }
        result
    }

    fn drop_sealed_inner(&mut self) -> io::Result<()> {
        let mut candidate = self.checkpoint_lsn;
        if let Some(entry) = self.sealed.last() {
            candidate = candidate.max(entry.max_lsn);
        }
        if candidate > self.checkpoint_lsn {
            manifest::persist(&self.dir, self.shard_id, candidate)?;
            self.checkpoint_lsn = candidate;
        }
        self.reclaim_below_watermark()
    }

    fn reclaim_below_watermark(&mut self) -> io::Result<()> {
        let mut removed_any = false;
        loop {
            let (from_sealed, path, max_lsn) = if let Some(entry) = self.sealed.first() {
                (true, entry.path.clone(), entry.max_lsn)
            } else if let Some(entry) = self.rolled.first() {
                (false, entry.path.clone(), entry.max_lsn)
            } else {
                break;
            };
            if max_lsn == 0 || max_lsn > self.checkpoint_lsn {
                break;
            }
            match segment_fs::remove_one(&path) {
                Ok(removed) => {
                    if from_sealed {
                        self.sealed.remove(0);
                    } else {
                        self.rolled.remove(0);
                    }
                    if removed {
                        removed_any = true;
                        self.dir_sync_pending = true;
                        self.stats.segments_deleted = self.stats.segments_deleted.saturating_add(1);
                    }
                }
                Err(err) => {
                    if removed_any {
                        self.dir_sync_pending = true;
                        if segment_fs::sync_dir(&self.dir).is_ok() {
                            self.dir_sync_pending = false;
                        }
                    }
                    return Err(io::Error::new(
                        err.kind(),
                        format!("failed to remove WAL segment {}: {err}", path.display()),
                    ));
                }
            }
        }
        if self.dir_sync_pending {
            segment_fs::sync_dir(&self.dir)?;
            self.dir_sync_pending = false;
        }
        Ok(())
    }

    pub fn sealed_bytes(&self) -> u64 {
        self.sealed
            .iter()
            .chain(self.rolled.iter())
            .map(|entry| entry.bytes)
            .sum()
    }
}
