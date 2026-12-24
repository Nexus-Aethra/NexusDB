use std::collections::HashSet;
use std::io::Cursor;

use super::record::{OP_PUT_V2, OP_TXN_COMMIT, encode_record_v2};
use super::*;

fn sample_two_record_bytes() -> (Vec<u8>, usize) {
    let mut buf = Vec::new();
    encode_record_v2(&mut buf, OP_PUT_V2, "db", "t", b"k1", Some(b"v1"), 1, 0, 1).unwrap();
    let first_len = buf.len();
    encode_record_v2(&mut buf, OP_PUT_V2, "db", "t", b"k2", Some(b"v2"), 2, 0, 2).unwrap();
    (buf, first_len)
}

#[test]
fn strict_stream_distinguishes_clean_torn_and_corrupt() {
    let (bytes, first_len) = sample_two_record_bytes();
    let mut stream = WalRecordStream::new(Cursor::new(bytes.clone()));
    assert!(matches!(
        stream.next_outcome().unwrap(),
        WalReadOutcome::Record(r) if r.pkey == b"k1"
    ));
    assert!(matches!(
        stream.next_outcome().unwrap(),
        WalReadOutcome::Record(r) if r.pkey == b"k2"
    ));
    assert_eq!(
        stream.next_outcome().unwrap(),
        WalReadOutcome::End(WalSegmentEnd::CleanEof)
    );
    assert_eq!(
        stream.next_outcome().unwrap(),
        WalReadOutcome::End(WalSegmentEnd::CleanEof)
    );

    // A shorter payload at EOF is a torn tail, not corruption.
    let truncated = bytes[..bytes.len() - 4].to_vec();
    let mut stream = WalRecordStream::new(Cursor::new(truncated));
    assert!(matches!(
        stream.next_outcome().unwrap(),
        WalReadOutcome::Record(_)
    ));
    assert_eq!(
        stream.next_outcome().unwrap(),
        WalReadOutcome::End(WalSegmentEnd::TornTail {
            offset: first_len as u64
        })
    );
    assert!(stream.end_state().unwrap().is_torn_tail());

    // A complete frame with a bad CRC is corruption.
    let mut crc_bad = bytes.clone();
    crc_bad[first_len + 10] ^= 0xFF;
    let mut stream = WalRecordStream::new(Cursor::new(crc_bad));
    assert!(matches!(
        stream.next_outcome().unwrap(),
        WalReadOutcome::Record(_)
    ));
    assert_eq!(
        stream.next_outcome().unwrap(),
        WalReadOutcome::End(WalSegmentEnd::Corrupt {
            offset: first_len as u64,
            reason: "record crc mismatch"
        })
    );
    assert!(stream.end_state().unwrap().is_corrupt());

    // Huge length prefix is corruption, not a multi-GiB allocation.
    let mut stream = WalRecordStream::new(Cursor::new([0xFFu8; 8]));
    assert!(matches!(
        stream.next_outcome().unwrap(),
        WalReadOutcome::End(WalSegmentEnd::Corrupt { offset: 0, .. })
    ));

    // Trailing bytes inside a valid frame must be rejected.
    let mut buf = Vec::new();
    encode_record_v2(&mut buf, OP_PUT_V2, "db", "t", b"k", Some(b"v"), 1, 0, 1).unwrap();
    let payload_len = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    let mut payload = buf[8..8 + payload_len].to_vec();
    payload.push(0);
    let mut extended = Vec::new();
    extended.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    extended.extend_from_slice(&crc32(&payload).to_le_bytes());
    extended.extend_from_slice(&payload);
    let mut stream = WalRecordStream::new(Cursor::new(extended));
    assert_eq!(
        stream.next_outcome().unwrap(),
        WalReadOutcome::End(WalSegmentEnd::Corrupt {
            offset: 0,
            reason: "invalid record payload"
        })
    );
}

#[test]
fn commit_scan_reports_end_state() {
    let mut buf = Vec::new();
    encode_record_v2(&mut buf, OP_PUT_V2, "db", "t", b"k", Some(b"v"), 1, 7, 1).unwrap();
    encode_record_v2(&mut buf, OP_TXN_COMMIT, "db", "t", b"", None, 0, 7, 2).unwrap();

    let mut commits = HashSet::new();
    let summary = scan_txn_commits(Cursor::new(buf.clone()), &mut commits).unwrap();
    assert_eq!(summary.end, WalSegmentEnd::CleanEof);
    assert_eq!(summary.format, WalFormat::V2);
    assert_eq!(commits, HashSet::from([7]));

    let truncated = buf[..buf.len() - 3].to_vec();
    let mut commits = HashSet::new();
    let end = scan_txn_commits(Cursor::new(truncated), &mut commits).unwrap();
    assert!(end.end.is_torn_tail());
    assert!(commits.is_empty(), "truncated commit must not be honored");

    let mut corrupt = buf.clone();
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0xFF;
    let mut commits = HashSet::new();
    let end = scan_txn_commits(Cursor::new(corrupt), &mut commits).unwrap();
    assert!(end.end.is_corrupt());
}

#[test]
fn existing_segments_propagates_errors_and_duplicate_seq() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("not-a-dir");
    std::fs::write(&file, b"x").unwrap();
    assert!(WalWriter::existing_segments(&file, 0).is_err());
    assert!(
        WalWriter::existing_segments(&tmp.path().join("missing"), 0)
            .unwrap()
            .is_empty()
    );

    let dir = tmp.path().join("dup");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("shard_0.wal.000001"), b"").unwrap();
    std::fs::write(dir.join("shard_0.wal.1"), b"").unwrap();
    let err = WalWriter::existing_segments(&dir, 0).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn writer_stats_track_writes_syncs_and_deletes() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w = WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).unwrap();
    w.append_put_v2("d", "t", b"k1", b"v1", 1, 0, 1).unwrap();
    pollster::block_on(w.flush_and_sync()).unwrap();
    let stats = w.stats();
    assert!(stats.bytes_written > 0);
    assert_eq!(stats.bytes_synced, stats.bytes_written);
    assert_eq!(stats.sync_count, 1);

    w.append_put_v2("d", "t", b"k2", b"v2", 2, 0, 2).unwrap();
    w.seal().unwrap();
    let after_seal = w.stats();
    assert_eq!(after_seal.segments_sealed, 1);
    assert_eq!(after_seal.sync_count, 2);
    assert_eq!(after_seal.bytes_synced, after_seal.bytes_written);

    w.drop_sealed().unwrap();
    assert_eq!(w.stats().segments_deleted, 1);
    assert_eq!(w.sealed_bytes(), 0);
}

#[cfg(unix)]
mod unix_failures {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    struct DirLock {
        path: std::path::PathBuf,
    }

    impl DirLock {
        fn new(path: &std::path::Path) -> Option<Self> {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o555)).unwrap();
            let lock = Self {
                path: path.to_path_buf(),
            };
            let probe = path.join(".write-probe");
            if std::fs::write(&probe, b"x").is_ok() {
                let _ = std::fs::remove_file(&probe);
                drop(lock);
                return None; // running as root: directory permissions do not block writes
            }
            Some(lock)
        }
    }

    impl Drop for DirLock {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(0o755));
        }
    }

    #[test]
    fn drop_sealed_failure_retains_segment_and_retries() {
        let tmp = tempfile::tempdir().unwrap();
        let mut w = WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).unwrap();
        w.append_put_v2("d", "t", b"k", b"v", 1, 0, 1).unwrap();
        w.seal().unwrap();
        let segs = WalWriter::existing_segments(tmp.path(), 0).unwrap();
        assert_eq!(segs.len(), 2);
        let sealed_path = segs[0].clone();

        let Some(lock) = DirLock::new(tmp.path()) else {
            return;
        };
        assert!(
            w.drop_sealed().is_err(),
            "delete must fail in read-only dir"
        );
        assert!(sealed_path.exists());
        assert!(
            w.sealed_bytes() > 0,
            "failed delete keeps sealed accounting"
        );
        assert_eq!(w.stats().delete_failures, 1);
        drop(lock);

        w.drop_sealed().unwrap();
        assert_eq!(w.sealed_bytes(), 0);
        assert!(!sealed_path.exists());
        assert_eq!(w.stats().segments_deleted, 1);
    }

    #[test]
    fn roll_failure_preserves_state_and_retries_after_unlock() {
        let tmp = tempfile::tempdir().unwrap();
        let mut w =
            WalWriter::open_with_segment_limit(tmp.path(), 0, WalMode::Periodic, false, 128)
                .unwrap();
        let Some(lock) = DirLock::new(tmp.path()) else {
            return;
        };
        for i in 1..=3u64 {
            w.append_put_v2("d", "t", format!("k{i}").as_bytes(), b"v", i, 0, i)
                .unwrap();
        }
        assert!(
            pollster::block_on(w.flush_and_sync()).is_err(),
            "roll requires creating a new segment"
        );
        assert_eq!(w.sealed_bytes(), 0);
        assert_eq!(
            WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
            1
        );
        drop(lock);

        pollster::block_on(w.flush_and_sync()).unwrap();
        assert_eq!(
            WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
            2
        );
        assert!(w.sealed_bytes() > 0, "retry rolls old segment into rolled");
        assert_eq!(w.stats().segments_rolled, 1);
    }

    #[test]
    fn seal_retry_preserves_appends_buffered_after_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let mut w = WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).unwrap();
        w.append_put_v2("d", "t", b"k1", b"v", 1, 0, 1).unwrap();
        pollster::block_on(w.flush_and_sync()).unwrap();
        let Some(lock) = DirLock::new(tmp.path()) else {
            return;
        };
        assert!(w.seal().is_err());
        // Append while rotation is pending: record stays buffered and its
        // pending footer stats must not be lost when rotation is retried.
        w.append_put_v2("d", "t", b"k2", b"v", 2, 0, 2).unwrap();
        drop(lock);
        w.seal().unwrap();
        let segs = WalWriter::existing_segments(tmp.path(), 0).unwrap();
        assert_eq!(segs.len(), 3);
        for (idx, expected_keys) in [vec![b"k1".to_vec()], vec![b"k2".to_vec()]]
            .into_iter()
            .enumerate()
        {
            let mut stream =
                WalRecordStream::new(std::io::Cursor::new(std::fs::read(&segs[idx]).unwrap()));
            let mut keys = Vec::new();
            let end = loop {
                match stream.next_outcome().unwrap() {
                    WalReadOutcome::Record(record) => keys.push(record.pkey),
                    WalReadOutcome::End(end) => break end,
                }
            };
            assert_eq!(keys, expected_keys);
            assert_eq!(
                end,
                WalSegmentEnd::Complete {
                    record_count: 1,
                    max_lsn: (idx + 1) as u64,
                    has_txn_records: false
                }
            );
        }
    }

    #[test]
    fn seal_failure_keeps_current_segment_and_retries() {
        let tmp = tempfile::tempdir().unwrap();
        let mut w = WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).unwrap();
        w.append_put_v2("d", "t", b"k", b"v", 1, 0, 1).unwrap();
        let Some(lock) = DirLock::new(tmp.path()) else {
            return;
        };
        assert!(w.seal().is_err());
        assert_eq!(w.sealed_bytes(), 0, "failed seal must not move current");
        assert_eq!(w.stats().seal_failures, 1);
        drop(lock);

        w.seal().unwrap();
        assert!(w.sealed_bytes() > 0);
        let segs = WalWriter::existing_segments(tmp.path(), 0).unwrap();
        assert_eq!(segs.len(), 2);
        let recs = decode_records(&std::fs::read(&segs[0]).unwrap());
        assert_eq!(recs.len(), 1);
    }
}
