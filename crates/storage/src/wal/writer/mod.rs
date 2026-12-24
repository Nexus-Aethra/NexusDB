use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use super::format::{FOOTER_LEN, HEADER_LEN, SegmentFooter};
use super::manifest;
use super::record::affects_txn_scan;
use super::record_v3::encode_record_v3;
use super::segment_fs::{self, seg_path};
use super::types::{WAL_SEGMENT_MAX_BYTES, WalMode, WalRecordKind, WalStats};

mod checkpoint;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SegmentDest {
    Rolled,
    Sealed,
}

#[derive(Clone, Debug)]
pub(super) struct SegmentEntry {
    pub(super) path: PathBuf,
    pub(super) bytes: u64,
    pub(super) max_lsn: u64,
}

/// per-shard WAL 写入器 (Off 档不构造); 新段统一写 v3 格式.
pub struct WalWriter {
    pub(super) dir: PathBuf,
    pub(super) shard_id: u32,
    pub(super) mode: WalMode,
    pub(super) cur: std::fs::File,
    pub(super) cur_seq: u64,
    /// 当前段记录字节数 (不含 32B 段头与段尾).
    pub(super) cur_bytes: u64,
    pub(super) max_segment_bytes: u64,
    pub(super) buf: Vec<u8>,
    pub(super) dirty_since_sync: bool,
    pub(super) pending_sync_bytes: u64,
    pub(super) cur_record_count: u64,
    pub(super) cur_max_lsn: u64,
    pub(super) cur_has_txn_records: bool,
    pub(super) pending_record_count: u64,
    pub(super) pending_max_lsn: u64,
    pub(super) pending_has_txn_records: bool,
    pub(super) cur_finalized: bool,
    pub(super) pending_dest: Option<SegmentDest>,
    pub(super) rolled: Vec<SegmentEntry>,
    pub(super) sealed: Vec<SegmentEntry>,
    pub(super) checkpoint_lsn: u64,
    pub(super) next_lsn: u64,
    pub(super) dir_sync_pending: bool,
    pub(super) use_uring: bool,
    pub(super) last_sync: std::time::Instant,
    pub(super) stats: WalStats,
}

impl WalWriter {
    pub fn existing_segments(dir: &Path, shard_id: u32) -> io::Result<Vec<PathBuf>> {
        segment_fs::existing_segments(dir, shard_id)
    }

    pub fn segment_sequence(path: &Path) -> Option<u64> {
        segment_fs::segment_seq(path)
    }

    /// 打开 (不重放; 新 cur 段号 = 现存最大 + 1, next_lsn = 持久化水位 + 1).
    pub fn open(dir: &Path, shard_id: u32, mode: WalMode, use_uring: bool) -> io::Result<Self> {
        Self::open_with_segment_limit(dir, shard_id, mode, use_uring, WAL_SEGMENT_MAX_BYTES)
    }

    pub fn open_with_segment_limit(
        dir: &Path,
        shard_id: u32,
        mode: WalMode,
        use_uring: bool,
        max_segment_bytes: u64,
    ) -> io::Result<Self> {
        if max_segment_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_segment_bytes must be > 0",
            ));
        }
        std::fs::create_dir_all(dir)?;
        let segments = Self::existing_segments(dir, shard_id)?;
        let next_seq = segments
            .last()
            .and_then(|p| Self::segment_sequence(p))
            .map_or(1, |s| s.saturating_add(1));
        let checkpoint_lsn = manifest::load(dir, shard_id)?;
        let cur = segment_fs::open_new_segment(dir, shard_id, next_seq)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            shard_id,
            mode,
            cur,
            cur_seq: next_seq,
            cur_bytes: 0,
            max_segment_bytes,
            buf: Vec::with_capacity(64 * 1024),
            dirty_since_sync: false,
            pending_sync_bytes: 0,
            cur_record_count: 0,
            cur_max_lsn: 0,
            cur_has_txn_records: false,
            pending_record_count: 0,
            pending_max_lsn: 0,
            pending_has_txn_records: false,
            cur_finalized: false,
            pending_dest: None,
            rolled: Vec::new(),
            sealed: Vec::new(),
            checkpoint_lsn,
            next_lsn: checkpoint_lsn.saturating_add(1).max(1),
            dir_sync_pending: false,
            use_uring,
            last_sync: std::time::Instant::now(),
            stats: WalStats::default(),
        })
    }

    pub fn mode(&self) -> WalMode {
        self.mode
    }

    pub fn checkpoint_lsn(&self) -> u64 {
        self.checkpoint_lsn
    }

    pub fn stats(&self) -> WalStats {
        let mut stats = self.stats;
        stats.checkpoint_lsn = self.checkpoint_lsn;
        stats
    }

    #[allow(clippy::too_many_arguments)]
    fn append_record(
        &mut self,
        kind: WalRecordKind,
        db: &str,
        table: &str,
        pkey: &[u8],
        value: Option<&[u8]>,
        data_id: u64,
        txn_id: u64,
        seq: u64,
    ) -> io::Result<()> {
        let lsn = self.next_lsn;
        let next_lsn = lsn
            .checked_add(1)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "WAL LSN exhausted"))?;
        encode_record_v3(
            &mut self.buf,
            kind,
            lsn,
            db,
            table,
            pkey,
            value,
            data_id,
            txn_id,
            seq,
        )?;
        self.next_lsn = next_lsn;
        self.pending_record_count = self.pending_record_count.saturating_add(1);
        self.pending_max_lsn = lsn;
        if affects_txn_scan(kind, txn_id) {
            self.pending_has_txn_records = true;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn append_put_v2(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
        value: &[u8],
        data_id: u64,
        txn_id: u64,
        seq: u64,
    ) -> io::Result<()> {
        self.append_record(
            WalRecordKind::SegmentPut,
            db,
            table,
            pkey,
            Some(value),
            data_id,
            txn_id,
            seq,
        )
    }

    pub fn append_del_v2(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
        data_id: u64,
        txn_id: u64,
        seq: u64,
    ) -> io::Result<()> {
        self.append_record(
            WalRecordKind::SegmentDelete,
            db,
            table,
            pkey,
            None,
            data_id,
            txn_id,
            seq,
        )
    }

    /// v3 vector-table put; value is the encoded vector payload.
    #[allow(clippy::too_many_arguments)]
    pub fn append_vector_put(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
        value: &[u8],
        vector_id: u64,
        generation: Option<u64>,
        seq: u64,
    ) -> io::Result<()> {
        self.append_record(
            WalRecordKind::VectorPut,
            db,
            table,
            pkey,
            Some(value),
            vector_id,
            generation.unwrap_or(0),
            seq,
        )
    }

    pub fn append_vector_del(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
        vector_id: u64,
        generation: u64,
        seq: u64,
    ) -> io::Result<()> {
        self.append_record(
            WalRecordKind::VectorDelete,
            db,
            table,
            pkey,
            None,
            vector_id,
            generation,
            seq,
        )
    }

    pub fn append_txn_commit(
        &mut self,
        db: &str,
        table: &str,
        txn_id: u64,
        seq: u64,
    ) -> io::Result<()> {
        self.append_record(
            WalRecordKind::TxnCommit,
            db,
            table,
            &[],
            None,
            0,
            txn_id,
            seq,
        )
    }

    pub fn needs_sync(&self) -> bool {
        !self.buf.is_empty() || self.dirty_since_sync || self.cur_finalized
    }

    pub fn periodic_due(&self, period: std::time::Duration) -> bool {
        if self.cur_finalized {
            return true;
        }
        if !self.needs_sync() {
            return false;
        }
        self.last_sync.elapsed() >= period
            || self.cur_bytes.saturating_add(self.buf.len() as u64) >= self.max_segment_bytes
    }

    fn write_buffer(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        if self.cur_finalized {
            return Err(io::Error::other("WAL segment finalized; rotation pending"));
        }
        let len = self.buf.len() as u64;
        let offset = HEADER_LEN as u64 + self.cur_bytes;
        self.cur.seek(SeekFrom::Start(offset))?;
        self.cur.write_all(&self.buf)?;
        self.buf.clear();
        self.cur_bytes = self.cur_bytes.saturating_add(len);
        self.cur_record_count = self
            .cur_record_count
            .saturating_add(self.pending_record_count);
        self.cur_max_lsn = self.cur_max_lsn.max(self.pending_max_lsn);
        self.cur_has_txn_records |= self.pending_has_txn_records;
        self.pending_record_count = 0;
        self.pending_max_lsn = 0;
        self.pending_has_txn_records = false;
        self.pending_sync_bytes = self.pending_sync_bytes.saturating_add(len);
        self.dirty_since_sync = true;
        self.stats.bytes_written = self.stats.bytes_written.saturating_add(len);
        Ok(())
    }

    fn mark_synced(&mut self) {
        self.dirty_since_sync = false;
        self.stats.bytes_synced = self
            .stats
            .bytes_synced
            .saturating_add(self.pending_sync_bytes);
        self.pending_sync_bytes = 0;
        self.stats.sync_count = self.stats.sync_count.saturating_add(1);
    }

    fn write_footer(&mut self) -> io::Result<()> {
        let footer = SegmentFooter::new(
            self.cur_record_count,
            self.cur_max_lsn,
            self.cur_has_txn_records,
        );
        let bytes = footer.encode();
        let offset = HEADER_LEN as u64 + self.cur_bytes;
        self.cur.seek(SeekFrom::Start(offset))?;
        self.cur.write_all(&bytes)?;
        self.dirty_since_sync = true;
        Ok(())
    }

    async fn sync_cur(&mut self) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        if self.use_uring {
            use std::os::fd::AsRawFd;
            scheduler::io_ops::fsync(self.cur.as_raw_fd()).await?;
        } else {
            self.cur.sync_data()?;
        }
        #[cfg(not(target_os = "linux"))]
        {
            self.cur.sync_data()?;
        }
        self.mark_synced();
        Ok(())
    }

    fn sync_cur_blocking(&mut self) -> io::Result<()> {
        self.cur.sync_data()?;
        self.mark_synced();
        Ok(())
    }

    fn finalize_entry(&self) -> SegmentEntry {
        SegmentEntry {
            path: seg_path(&self.dir, self.shard_id, self.cur_seq),
            bytes: HEADER_LEN as u64 + self.cur_bytes + FOOTER_LEN as u64,
            max_lsn: self.cur_max_lsn,
        }
    }

    fn complete_rotation(&mut self) -> io::Result<()> {
        let dest = self
            .pending_dest
            .ok_or_else(|| io::Error::other("missing pending WAL segment destination"))?;
        let next_seq = self.cur_seq.saturating_add(1);
        let next = segment_fs::open_new_segment(&self.dir, self.shard_id, next_seq)?;
        let entry = self.finalize_entry();
        match dest {
            SegmentDest::Rolled => {
                self.rolled.push(entry);
                self.stats.segments_rolled = self.stats.segments_rolled.saturating_add(1);
            }
            SegmentDest::Sealed => {
                self.sealed.append(&mut self.rolled);
                self.sealed.push(entry);
                self.stats.segments_sealed = self.stats.segments_sealed.saturating_add(1);
            }
        }
        self.cur = next;
        self.cur_seq = next_seq;
        self.cur_bytes = 0;
        self.cur_record_count = 0;
        self.cur_max_lsn = 0;
        self.cur_has_txn_records = false;
        // Pending record stats describe bytes still buffered for the NEW cur
        // segment (appends may arrive while a failed rotation is pending) and
        // must survive rotation.
        self.cur_finalized = false;
        self.pending_dest = None;
        self.dirty_since_sync = false;
        self.pending_sync_bytes = 0;
        Ok(())
    }

    fn rotate_pending(&mut self) -> io::Result<()> {
        if self.cur_finalized {
            self.complete_rotation()?;
        }
        Ok(())
    }

    pub async fn flush_and_sync(&mut self) -> io::Result<()> {
        self.rotate_pending()?;
        self.write_buffer()?;
        if self.cur_bytes >= self.max_segment_bytes && self.cur_bytes > 0 {
            self.write_footer()?;
            self.sync_cur().await?;
            self.cur_finalized = true;
            self.pending_dest = Some(SegmentDest::Rolled);
            self.complete_rotation()?;
        } else if self.dirty_since_sync {
            self.sync_cur().await?;
        }
        self.last_sync = std::time::Instant::now();
        Ok(())
    }

    pub fn seal(&mut self) -> io::Result<()> {
        let result = self.seal_inner();
        if result.is_err() {
            self.stats.seal_failures = self.stats.seal_failures.saturating_add(1);
        }
        result
    }

    fn seal_inner(&mut self) -> io::Result<()> {
        self.rotate_pending()?;
        self.write_buffer()?;
        if self.cur_bytes == 0 {
            if self.rolled.is_empty() {
                return Ok(());
            }
            let rolled = std::mem::take(&mut self.rolled);
            self.sealed.extend(rolled);
            return Ok(());
        }
        self.write_footer()?;
        self.sync_cur_blocking()?;
        self.cur_finalized = true;
        self.pending_dest = Some(SegmentDest::Sealed);
        self.complete_rotation()?;
        Ok(())
    }

    /// 正常关闭时调用: 全量已落盘, 删除全部段 (含 cur, 重启免重放).
    pub fn purge_all(mut self) -> io::Result<()> {
        self.buf.clear();
        // Persist the highest issued LSN before removing every segment so a
        // reopened writer continues above it instead of reissuing old LSNs.
        if self.next_lsn > 1 {
            manifest::persist(&self.dir, self.shard_id, self.next_lsn.saturating_sub(1))?;
        }
        let mut paths: Vec<PathBuf> = self.sealed.drain(..).map(|e| e.path).collect();
        paths.extend(self.rolled.drain(..).map(|e| e.path));
        paths.push(seg_path(&self.dir, self.shard_id, self.cur_seq));
        let dir = self.dir.clone();
        drop(self.cur);
        segment_fs::remove_ordered(&paths, &dir)
    }

    pub fn purge_replayed(paths: &[PathBuf]) -> io::Result<()> {
        let Some(first) = paths.first() else {
            return Ok(());
        };
        let dir = first.parent().unwrap_or_else(|| Path::new("."));
        segment_fs::remove_ordered(paths, dir)
    }
}
