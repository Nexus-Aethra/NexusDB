use std::collections::HashSet;
use std::fs::File;
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};

use crate::registry::RegistryError;
use crate::wal::{WalFormat, WalReadOutcome, WalRecordStream, WalSegmentSummary};

use super::types::{PutPathTrace, StorageEngine, StorageError};

pub(super) struct ReplaySummary {
    pub max_lsn: u64,
}

impl StorageEngine {
    pub fn take_last_put_trace(&mut self) -> Option<PutPathTrace> {
        self.last_put_trace.take()
    }

    fn expected_seq(seg: &Path) -> Result<u64, StorageError> {
        crate::wal::WalWriter::segment_sequence(seg).ok_or_else(|| {
            StorageError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("WAL replay failed: invalid segment name {}", seg.display()),
            ))
        })
    }

    /// Segments must form a contiguous ascending sequence. Prefix deletion may
    /// leave the first sequence above 1, but a gap between present segments is
    /// data loss and must fail replay instead of silently skipping.
    fn validate_segment_sequence(segs: &[PathBuf]) -> Result<(), StorageError> {
        let mut prev: Option<u64> = None;
        for seg in segs {
            let seq = Self::expected_seq(seg)?;
            if let Some(prev) = prev
                && seq != prev.saturating_add(1)
            {
                return Err(StorageError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "WAL replay failed: missing WAL segment after {prev} (found {}); segments retained for retry",
                        seg.display()
                    ),
                )));
            }
            prev = Some(seq);
        }
        Ok(())
    }

    fn corrupt_error(seg: &Path, offset: u64, reason: &str) -> StorageError {
        StorageError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "WAL replay failed: segment {} corrupt at offset {offset}: {reason}; segments retained for retry",
                seg.display()
            ),
        ))
    }

    /// Only the final segment may end in a torn tail. A torn tail in an
    /// earlier segment, corruption anywhere, or a non-final v3 segment without
    /// footer is fatal and retains all segments.
    fn check_segment_summary(
        seg: &Path,
        is_last: bool,
        summary: &WalSegmentSummary,
        expected_shard: u32,
        expected_seq: u64,
        log_torn: bool,
    ) -> Result<(), StorageError> {
        if summary.format == WalFormat::V3 {
            match (summary.shard_id, summary.segment_seq) {
                (Some(shard_id), Some(seq)) => {
                    if shard_id != expected_shard {
                        return Err(Self::corrupt_error(
                            seg,
                            0,
                            "segment header shard id mismatch",
                        ));
                    }
                    if seq != expected_seq {
                        return Err(Self::corrupt_error(
                            seg,
                            0,
                            "segment header sequence mismatch",
                        ));
                    }
                }
                _ if matches!(
                    summary.end,
                    crate::wal::WalSegmentEnd::TornTail { .. }
                        | crate::wal::WalSegmentEnd::Corrupt { .. }
                ) =>
                {
                    // Let end handling report the precise torn/corrupt reason.
                }
                _ => {
                    return Err(Self::corrupt_error(seg, 0, "missing v3 segment header"));
                }
            }
        }
        match summary.end {
            crate::wal::WalSegmentEnd::CleanEof => {
                if summary.format == WalFormat::V3 && !is_last {
                    return Err(Self::corrupt_error(
                        seg,
                        0,
                        "non-final v3 segment missing footer",
                    ));
                }
                Ok(())
            }
            crate::wal::WalSegmentEnd::Complete { .. } => Ok(()),
            crate::wal::WalSegmentEnd::TornTail { offset } => {
                if !is_last {
                    return Err(Self::corrupt_error(
                        seg,
                        offset,
                        "torn tail in non-final segment",
                    ));
                }
                if log_torn {
                    eprintln!(
                        "[storage] WAL replay WARN: segment {} torn tail at offset {offset}; truncated",
                        seg.display()
                    );
                }
                Ok(())
            }
            crate::wal::WalSegmentEnd::Corrupt { offset, reason } => {
                Err(Self::corrupt_error(seg, offset, reason))
            }
        }
    }

    /// First pass: scan frame/footer CRCs and collect durable transaction
    /// commit ids without decoding record payloads into copies. Segments whose
    /// valid v3 footer says they contain no transaction records can skip this
    /// pass (single-pass fast path).
    fn collect_committed_txn_ids(
        segs: &[PathBuf],
        scan_flags: &[bool],
        shard_id: u32,
    ) -> Result<HashSet<u64>, StorageError> {
        let mut committed = HashSet::new();
        let last_idx = segs.len().saturating_sub(1);
        for (idx, seg) in segs.iter().enumerate() {
            if !scan_flags.get(idx).copied().unwrap_or(true) {
                continue;
            }
            let expected_seq = Self::expected_seq(seg)?;
            let file = File::open(seg).map_err(|e| {
                eprintln!(
                    "[storage] WAL replay ERROR: segment {} unreadable: {e} (records lost)",
                    seg.display()
                );
                StorageError::Io(io::Error::other(format!(
                    "WAL replay failed: segment {} unreadable: {e}",
                    seg.display()
                )))
            })?;
            let summary = crate::wal::scan_txn_commits(BufReader::new(file), &mut committed)
                .map_err(|e| {
                    eprintln!(
                        "[storage] WAL replay ERROR: segment {} read failed during commit scan: {e}",
                        seg.display()
                    );
                    StorageError::Io(io::Error::other(format!(
                        "WAL replay failed: segment {} read error: {e}",
                        seg.display()
                    )))
                })?;
            if let Err(err) = Self::check_segment_summary(
                seg,
                idx == last_idx,
                &summary,
                shard_id,
                expected_seq,
                true,
            ) {
                eprintln!("[storage] WAL replay ERROR: {err}");
                return Err(err);
            }
        }
        Ok(committed)
    }

    /// ⭐ WAL (F60): 按段序逐条流式重放 (幂等: 结果态 put / delete).
    /// db/table 已不存在 (drop 后残留记录) → warn 跳过不 panic.
    ///
    /// Memory is bounded by one record instead of the full WAL history.
    pub(super) async fn replay_wal_segments(
        &mut self,
        segs: &[PathBuf],
        shard_id: u32,
        checkpoint_lsn: u64,
    ) -> Result<ReplaySummary, StorageError> {
        Self::validate_segment_sequence(segs)?;
        // Prefix reclamation removes whole segments, so the first surviving
        // segment must continue the durable checkpoint watermark: replay
        // either starts at segment 1 with the first LSN, or the watermark is
        // non-zero and the first record directly follows it.
        let first_seq = match segs.first() {
            Some(first) => Some(Self::expected_seq(first)?),
            None => None,
        };
        if let (Some(seq), Some(first)) = (first_seq, segs.first())
            && seq > 1
            && checkpoint_lsn == 0
        {
            // A legacy v2 directory (its checkpoint path never wrote a
            // manifest) or a lost manifest can legitimately start above
            // segment 1 with no watermark to verify against. Refusing to open
            // would strand a recoverable database, so warn and let the
            // idempotent replay rebuild the watermark from what survived.
            eprintln!(
                "[storage] WAL replay WARN: first segment {} starts above 1 with no checkpoint watermark; replaying surviving segments",
                first.display()
            );
        }
        let first_lsn_cap = first_lsn_limit(checkpoint_lsn, first_seq);
        let mut scan_flags = Vec::with_capacity(segs.len());
        for seg in segs {
            let inspect = crate::wal::inspect_has_txn_records(seg).map_err(|e| {
                StorageError::Io(io::Error::other(format!(
                    "WAL replay failed: segment {} footer inspect error: {e}",
                    seg.display()
                )))
            })?;
            scan_flags.push(inspect != Some(false));
        }
        // Phase 2: only transactions with a durable TxnCommit decision are
        // replayed; uncommitted tagged records are ignored. Segments whose
        // valid v3 footer says they contain no transaction records skip the
        // commit scan; an active final segment without a footer still scans.
        let committed = if scan_flags.iter().any(|scan| *scan) {
            Self::collect_committed_txn_ids(segs, &scan_flags, shard_id)?
        } else {
            HashSet::new()
        };
        let mut applied = 0u64;
        let mut skipped = 0u64;
        let mut errors = 0u64;
        let mut replay_max_lsn = 0u64;
        let mut first_record_checked = false;
        let last_idx = segs.len().saturating_sub(1);

        'segments: for (idx, seg) in segs.iter().enumerate() {
            let is_last = idx == last_idx;
            let expected_seq = Self::expected_seq(seg)?;
            let mut first_in_segment = true;
            let file = match File::open(seg) {
                Ok(file) => file,
                Err(e) => {
                    errors += 1;
                    if errors <= 10 {
                        eprintln!(
                            "[storage] WAL replay ERROR: segment {} unreadable: {e} (records lost)",
                            seg.display()
                        );
                    }
                    break 'segments;
                }
            };
            let mut stream = WalRecordStream::new(BufReader::new(file));
            let mut header_checked = false;
            loop {
                let outcome = match stream.next_outcome() {
                    Ok(outcome) => outcome,
                    Err(e) => {
                        errors += 1;
                        if errors <= 10 {
                            eprintln!(
                                "[storage] WAL replay ERROR: segment {} read failed: {e}",
                                seg.display()
                            );
                        }
                        break 'segments;
                    }
                };
                if !header_checked {
                    let probe = stream.summary();
                    let header_ok = if probe.format == WalFormat::V3 {
                        match (probe.shard_id, probe.segment_seq) {
                            (Some(got_shard), Some(got_seq)) => {
                                got_shard == shard_id && got_seq == expected_seq
                            }
                            _ => matches!(outcome, WalReadOutcome::End(_)),
                        }
                    } else {
                        true
                    };
                    if !header_ok {
                        errors += 1;
                        if errors <= 10 {
                            eprintln!(
                                "[storage] WAL replay ERROR: segment {} header mismatch (shard {:?}, seq {:?})",
                                seg.display(),
                                probe.shard_id,
                                probe.segment_seq
                            );
                        }
                        break 'segments;
                    }
                    header_checked = true;
                }
                let rec = match outcome {
                    WalReadOutcome::Record(rec) => rec,
                    WalReadOutcome::End(_) => {
                        let summary = stream.summary();
                        if let Err(err) = Self::check_segment_summary(
                            seg,
                            is_last,
                            &summary,
                            shard_id,
                            expected_seq,
                            false,
                        ) {
                            errors += 1;
                            if errors <= 10 {
                                eprintln!("[storage] WAL replay ERROR: {err}");
                            }
                            break 'segments;
                        }
                        replay_max_lsn = replay_max_lsn.max(summary.max_lsn);
                        break;
                    }
                };
                let is_v3 = stream.format() == Some(WalFormat::V3);
                // Only the first segment participates in the watermark check: a
                // legacy v2 prefix cannot be compared against it. A crash between
                // persisting the watermark and deleting the covered segments
                // leaves records at or below it on disk; replaying those is
                // idempotent, so only a gap above the limit means records are
                // actually missing.
                if is_v3 && idx == 0 && !first_record_checked {
                    first_record_checked = true;
                    if let Some(limit) = first_lsn_cap
                        && rec.lsn > limit
                    {
                        let err = StorageError::Io(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "WAL replay gap in segment {}: expected at most {limit}, got {}; segments retained for retry",
                                seg.display(),
                                rec.lsn
                            ),
                        ));
                        eprintln!("[storage] WAL replay ERROR: {err}");
                        return Err(err);
                    }
                }
                if is_v3 && first_in_segment && idx > 0 && rec.lsn <= replay_max_lsn {
                    let err = StorageError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "WAL replay failed: segment {} non-monotonic WAL LSN across segments (first LSN {} <= previous max {}); segments retained for retry",
                            seg.display(),
                            rec.lsn,
                            replay_max_lsn
                        ),
                    ));
                    eprintln!("[storage] WAL replay ERROR: {err}");
                    return Err(err);
                }
                first_in_segment = false;
                replay_max_lsn = replay_max_lsn.max(rec.lsn);
                if rec.txn_commit {
                    applied += 1;
                    continue;
                }
                if !crate::segment_txn::wal_record_committed(&rec, &committed) {
                    skipped += 1;
                    continue;
                }
                let is_vector = matches!(
                    rec.kind,
                    crate::wal::WalRecordKind::VectorPut | crate::wal::WalRecordKind::VectorDelete
                );
                if !is_vector && let Err(e) = self.ensure_table(&rec.db, &rec.table).await {
                    // Only a dropped db/table is expected; IO or disk-full
                    // failures must abort replay instead of silently advancing
                    // the checkpoint watermark past an unapplied record.
                    if is_stale_replay_err(&e) {
                        skipped += 1;
                        continue;
                    }
                    errors += 1;
                    if errors <= 10 {
                        eprintln!(
                            "[storage] WAL replay ERROR: db={} table={} lsn={} : ensure_table failed: {e}",
                            rec.db, rec.table, rec.lsn
                        );
                    }
                    break 'segments;
                }
                let r = match rec.kind {
                    crate::wal::WalRecordKind::VectorPut
                    | crate::wal::WalRecordKind::VectorDelete => {
                        self.replay_vector_wal_record(&rec).await.map(|_| ())
                    }
                    _ => self.replay_segment_wal_record(&rec).await.map(|_| ()),
                };
                match r {
                    Ok(()) => applied += 1,
                    Err(e) if is_stale_replay_err(&e) => {
                        skipped += 1;
                    }
                    Err(e) => {
                        errors += 1;
                        if errors <= 10 {
                            eprintln!(
                                "[storage] WAL replay ERROR: db={} table={} data_id={} txn_id={} seq={} lsn={} pkey_len={} : {e}",
                                rec.db,
                                rec.table,
                                rec.data_id,
                                rec.txn_id,
                                rec.seq,
                                rec.lsn,
                                rec.pkey.len()
                            );
                        }
                        break 'segments;
                    }
                }
            }
        }
        if applied + skipped + errors > 0 {
            eprintln!(
                "[storage] WAL replay: {applied} applied, {skipped} skipped (stale/uncommitted), {errors} ERRORS"
            );
        }
        if errors == 0 {
            Ok(ReplaySummary {
                max_lsn: replay_max_lsn,
            })
        } else {
            Err(StorageError::Io(io::Error::other(format!(
                "WAL replay failed with {errors} error(s); segments retained for retry"
            ))))
        }
    }
}

/// WAL replay 错误分类 (审计新 P1-2): db/table 已删的陈旧记录 → true
/// (预期内, 静默计次); 其他错误 (IO/页损坏/解码失败) → false (必须显式
/// 记录 — 旧实现把它们全部吞进 "stale" 计数, 数据丢失且无迹可查).
pub(super) fn is_stale_replay_err(e: &RegistryError) -> bool {
    matches!(
        e,
        RegistryError::DbNotFound(_) | RegistryError::TableNotFound(..)
    )
}

/// Upper bound for the first replayed LSN.
///
/// A record above the bound means whole segments are missing. A record at or
/// below it only means the watermark was persisted before the covered segments
/// were removed; replaying those records is idempotent, so they must be
/// accepted. Without a durable watermark there is nothing to compare against
/// unless the directory still starts at segment 1, because a fresh shard has to
/// begin at LSN 1. A lost manifest above segment 1 stays recoverable: replay
/// what survived and rebuild the watermark from it.
pub(super) fn first_lsn_limit(checkpoint_lsn: u64, first_seq: Option<u64>) -> Option<u64> {
    match (checkpoint_lsn, first_seq) {
        (0, Some(1)) => Some(1),
        (0, _) => None,
        (watermark, _) => Some(watermark.saturating_add(1)),
    }
}

#[cfg(test)]
mod tests {
    use super::first_lsn_limit;

    #[test]
    fn fresh_shard_must_start_at_lsn_one() {
        assert_eq!(first_lsn_limit(0, Some(1)), Some(1));
    }

    /// A lost manifest (or a legacy v2 directory that never wrote one) starts
    /// above segment 1 with no watermark to verify against. Refusing it would
    /// strand a recoverable database, so the bound must not exist.
    #[test]
    fn missing_watermark_above_segment_one_has_no_bound() {
        assert_eq!(first_lsn_limit(0, Some(7)), None);
        assert_eq!(first_lsn_limit(0, None), None);
    }

    /// A crash between persisting the watermark and deleting the covered
    /// segments leaves older records on disk; only a record beyond the
    /// watermark proves that segments are missing.
    #[test]
    fn watermark_bounds_the_first_replayed_lsn() {
        assert_eq!(first_lsn_limit(100, Some(1)), Some(101));
        assert_eq!(first_lsn_limit(100, Some(9)), Some(101));
        assert_eq!(first_lsn_limit(u64::MAX, Some(3)), Some(u64::MAX));
    }
}
