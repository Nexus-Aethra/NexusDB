use std::io::Cursor;

use super::format::{FOOTER_MAGIC, SegmentFooter, SegmentHeader, V3_MAGIC};
use super::manifest;
use super::record_v3::{decode_payload_v3, encode_record_v3};
use super::*;

fn read_all_segment_records(path: &std::path::Path) -> Vec<WalRecord> {
    let bytes = std::fs::read(path).unwrap();
    let mut stream = WalRecordStream::new(Cursor::new(bytes));
    let mut records = Vec::new();
    loop {
        match stream.next_outcome().unwrap() {
            WalReadOutcome::Record(record) => records.push(record),
            WalReadOutcome::End(_) => return records,
        }
    }
}

#[test]
fn v3_record_roundtrip_all_kinds_and_validation() {
    let mut buf = Vec::new();
    encode_record_v3(
        &mut buf,
        WalRecordKind::SegmentPut,
        11,
        "db",
        "t",
        b"k",
        Some(b"v"),
        7,
        9,
        3,
    )
    .unwrap();
    let rec = decode_payload_v3(&buf[8..]).unwrap();
    assert_eq!(rec.kind, WalRecordKind::SegmentPut);
    assert_eq!(rec.lsn, 11);
    assert_eq!(rec.data_id, 7);
    assert_eq!(rec.txn_id, 9);
    assert_eq!(rec.seq, 3);
    assert_eq!(rec.value.as_deref(), Some(b"v".as_ref()));
    assert!(!rec.txn_commit);

    let mut buf = Vec::new();
    encode_record_v3(
        &mut buf,
        WalRecordKind::SegmentDelete,
        12,
        "db",
        "t",
        b"k",
        None,
        7,
        9,
        4,
    )
    .unwrap();
    let rec = decode_payload_v3(&buf[8..]).unwrap();
    assert_eq!(rec.kind, WalRecordKind::SegmentDelete);
    assert!(rec.value.is_none());
    assert_eq!(rec.lsn, 12);

    let mut buf = Vec::new();
    encode_record_v3(
        &mut buf,
        WalRecordKind::TxnCommit,
        13,
        "db",
        "t",
        b"",
        None,
        0,
        9,
        5,
    )
    .unwrap();
    let rec = decode_payload_v3(&buf[8..]).unwrap();
    assert_eq!(rec.kind, WalRecordKind::TxnCommit);
    assert!(rec.txn_commit);
    assert_eq!(rec.txn_id, 9);
    assert_eq!(rec.lsn, 13);

    let mut buf = Vec::new();
    encode_record_v3(
        &mut buf,
        WalRecordKind::VectorPut,
        14,
        "db",
        "vec",
        b"key",
        Some(&[1u8; 16]),
        42,
        77,
        99,
    )
    .unwrap();
    let rec = decode_payload_v3(&buf[8..]).unwrap();
    assert_eq!(rec.kind, WalRecordKind::VectorPut);
    assert_eq!(rec.data_id, 42);
    assert_eq!(rec.txn_id, 77);
    assert_eq!(rec.seq, 99);
    assert_eq!(rec.lsn, 14);
    assert_eq!(rec.value.as_deref(), Some(&[1u8; 16][..]));

    let mut buf = Vec::new();
    encode_record_v3(
        &mut buf,
        WalRecordKind::VectorDelete,
        15,
        "db",
        "vec",
        b"key",
        None,
        42,
        77,
        100,
    )
    .unwrap();
    let rec = decode_payload_v3(&buf[8..]).unwrap();
    assert_eq!(rec.kind, WalRecordKind::VectorDelete);
    assert!(rec.value.is_none());

    let mut buf = Vec::new();
    assert!(
        encode_record_v3(
            &mut buf,
            WalRecordKind::SegmentPut,
            0,
            "db",
            "t",
            b"k",
            Some(b"v"),
            1,
            0,
            1
        )
        .is_err()
    );
    assert!(
        encode_record_v3(
            &mut buf,
            WalRecordKind::SegmentDelete,
            1,
            "db",
            "t",
            b"k",
            Some(b"v"),
            1,
            0,
            1
        )
        .is_err()
    );
    assert!(buf.is_empty(), "validation failures must not touch buf");
}

#[test]
fn v3_header_and_footer_validate_magic_version_and_crc() {
    let header = SegmentHeader {
        shard_id: 7,
        seq: 42,
    };
    let mut encoded = header.encode();
    assert_eq!(&encoded[0..8], &V3_MAGIC);
    assert_eq!(SegmentHeader::decode(&encoded).unwrap(), header);
    encoded[8] = 4; // unsupported version
    assert_eq!(
        SegmentHeader::decode(&encoded),
        Err("unsupported WAL segment version")
    );
    let mut bad = header.encode();
    bad[12] ^= 0xFF;
    assert_eq!(
        SegmentHeader::decode(&bad),
        Err("segment header checksum mismatch")
    );

    let footer = SegmentFooter::new(9, 123, true);
    let mut encoded = footer.encode();
    assert_eq!(&encoded[0..8], &FOOTER_MAGIC);
    assert_eq!(SegmentFooter::decode(&encoded).unwrap(), footer);
    encoded[28] ^= 0xFF;
    assert_eq!(
        SegmentFooter::decode(&encoded),
        Err("segment footer checksum mismatch")
    );
}

#[test]
fn v3_segments_have_footer_and_decode_inmemory() {
    let tmp = tempfile::tempdir().unwrap();
    let mut writer =
        WalWriter::open_with_segment_limit(tmp.path(), 0, WalMode::Periodic, false, 100).unwrap();
    writer
        .append_put_v2("d", "t", b"k1", b"v", 1, 0, 1)
        .unwrap();
    pollster::block_on(writer.flush_and_sync()).unwrap();
    writer
        .append_put_v2("d", "t", b"k2", b"v", 2, 0, 2)
        .unwrap();
    pollster::block_on(writer.flush_and_sync()).unwrap();
    writer
        .append_put_v2("d", "t", b"k3", b"v", 3, 0, 3)
        .unwrap();
    pollster::block_on(writer.flush_and_sync()).unwrap();
    let segments = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(segments.len(), 2);
    let first = std::fs::read(&segments[0]).unwrap();
    assert_eq!(&first[0..8], &V3_MAGIC);
    let mut stream = WalRecordStream::new(Cursor::new(first.clone()));
    let mut records = 0;
    let end = loop {
        match stream.next_outcome().unwrap() {
            WalReadOutcome::Record(rec) => {
                records += 1;
                assert!(rec.lsn >= 1);
            }
            WalReadOutcome::End(end) => break end,
        }
    };
    assert_eq!(records, 2);
    assert_eq!(
        end,
        WalSegmentEnd::Complete {
            record_count: 2,
            max_lsn: 2,
            has_txn_records: false
        }
    );
    assert_eq!(decode_records(&first).len(), 2);
    assert_eq!(decode_records_iter(&first).count(), 2);
    assert_eq!(read_all_segment_records(&segments[1]).len(), 1);
}

#[test]
fn manifest_watermark_roundtrip_and_corruption() {
    let tmp = tempfile::tempdir().unwrap();
    assert_eq!(manifest::load(tmp.path(), 0).unwrap(), 0);
    manifest::persist(tmp.path(), 0, 5).unwrap();
    assert_eq!(manifest::load(tmp.path(), 0).unwrap(), 5);
    manifest::persist(tmp.path(), 0, 3).unwrap();
    assert_eq!(
        manifest::load(tmp.path(), 0).unwrap(),
        5,
        "watermark is monotonic"
    );
    let manifest_path = tmp.path().join("shard_0.wal-manifest");
    let mut bytes = std::fs::read(&manifest_path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    std::fs::write(&manifest_path, bytes).unwrap();
    assert_eq!(
        manifest::load(tmp.path(), 0).unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    assert!(WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).is_err());
}

#[test]
fn watermark_reclaims_only_covered_prefix_and_keeps_newer_rolled() {
    let tmp = tempfile::tempdir().unwrap();
    let mut writer =
        WalWriter::open_with_segment_limit(tmp.path(), 0, WalMode::Periodic, false, 100).unwrap();
    writer
        .append_put_v2("d", "t", b"k1", b"v", 1, 0, 1)
        .unwrap();
    pollster::block_on(writer.flush_and_sync()).unwrap();
    writer.seal().unwrap();
    let after_seal = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(after_seal.len(), 2);

    writer
        .append_put_v2("d", "t", b"k2", b"v", 2, 0, 2)
        .unwrap();
    writer
        .append_put_v2("d", "t", b"k3", b"v", 3, 0, 3)
        .unwrap();
    pollster::block_on(writer.flush_and_sync()).unwrap();
    let segments = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(segments.len(), 3);
    assert_eq!(writer.stats().segments_rolled, 1);

    // sealed seg1 covers lsn1 only; rolled seg2 (lsn2-3) must stay.
    writer.drop_sealed().unwrap();
    assert_eq!(writer.checkpoint_lsn(), 1);
    let remaining = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(remaining, segments[1..].to_vec());
    assert!(!segments[0].exists());
    assert!(writer.sealed_bytes() > 0);

    // A later seal promotes rolled seg2; the next checkpoint reclaims it.
    writer.seal().unwrap();
    writer.drop_sealed().unwrap();
    assert_eq!(writer.checkpoint_lsn(), 3);
    let remaining = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(remaining, vec![segments[2].clone()]);
    assert_eq!(writer.sealed_bytes(), 0);

    // Reopened writer resumes LSN above the persisted watermark.
    drop(writer);
    let mut writer = WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).unwrap();
    assert_eq!(writer.checkpoint_lsn(), 3);
    writer
        .append_put_v2("d", "t", b"k4", b"v", 4, 0, 4)
        .unwrap();
    pollster::block_on(writer.flush_and_sync()).unwrap();
    let seg = WalWriter::existing_segments(tmp.path(), 0)
        .unwrap()
        .pop()
        .unwrap();
    let records = read_all_segment_records(&seg);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].lsn, 4);
}

#[test]
fn group_commit_merges_buffered_records_into_one_fsync() {
    let tmp = tempfile::tempdir().unwrap();
    let mut writer = WalWriter::open(tmp.path(), 0, WalMode::Strict, false).unwrap();
    for i in 0..50u64 {
        writer
            .append_put_v2("d", "t", format!("k{i}").as_bytes(), b"v", i + 1, 0, i)
            .unwrap();
    }
    pollster::block_on(writer.flush_and_sync()).unwrap();
    let stats = writer.stats();
    assert_eq!(
        stats.sync_count, 1,
        "one barrier batches all buffered records"
    );
    assert!(stats.bytes_written > 0);
    assert_eq!(stats.bytes_synced, stats.bytes_written);
}

#[test]
fn footer_txn_flag_matches_writer_and_scan() {
    let tmp = tempfile::tempdir().unwrap();
    let mut writer = WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).unwrap();
    writer.append_put_v2("d", "t", b"k", b"v", 1, 0, 1).unwrap();
    writer.seal().unwrap();
    let plain = WalWriter::existing_segments(tmp.path(), 0).unwrap()[0].clone();
    let mut stream = WalRecordStream::new(Cursor::new(std::fs::read(&plain).unwrap()));
    loop {
        if let WalReadOutcome::End(end) = stream.next_outcome().unwrap() {
            assert_eq!(
                end,
                WalSegmentEnd::Complete {
                    record_count: 1,
                    max_lsn: 1,
                    has_txn_records: false
                }
            );
            break;
        }
    }
    assert_eq!(inspect_has_txn_records(&plain).unwrap(), Some(false));

    let tmp2 = tempfile::tempdir().unwrap();
    let mut writer = WalWriter::open(tmp2.path(), 0, WalMode::Periodic, false).unwrap();
    writer.append_put_v2("d", "t", b"k", b"v", 1, 7, 1).unwrap();
    writer.append_txn_commit("d", "t", 7, 2).unwrap();
    writer.seal().unwrap();
    let txn_seg = WalWriter::existing_segments(tmp2.path(), 0).unwrap()[0].clone();
    assert_eq!(inspect_has_txn_records(&txn_seg).unwrap(), Some(true));
    let mut commits = std::collections::HashSet::new();
    let summary =
        scan_txn_commits(Cursor::new(std::fs::read(&txn_seg).unwrap()), &mut commits).unwrap();
    assert_eq!(
        summary.end,
        WalSegmentEnd::Complete {
            record_count: 2,
            max_lsn: 2,
            has_txn_records: true
        }
    );
    assert_eq!(commits, std::collections::HashSet::from([7]));
}
