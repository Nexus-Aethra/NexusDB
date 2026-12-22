// SegmentV2 单元测试（从 segment.rs 拆出）。
use std::collections::BTreeMap;

use super::*;

#[test]
fn handle_entry_roundtrip() {
    let e = HandleEntry {
        segment_id: 0x12345,
        offset: 8192,
        len: 128,
        flags: HANDLE_ALIVE,
        seq: 0x0102_0304_0506_0708,
    };
    let d = HandleEntry::from_bytes(&e.to_bytes());
    assert_eq!(e, d);
}

#[test]
fn record_and_writer_roundtrip() {
    let tmp = tempfile::tempdir().unwrap();
    let store = StoreDir {
        db_label: "db_6462".into(),
        db_name: "db".into(),
        dir: tmp.path().to_path_buf(),
        handles_dir: tmp.path().join("handles"),
        segments_dir: tmp.path().join("segments"),
    };
    let mut w = SegmentStoreWriter::create(&store).unwrap();
    let loc = w.write_value(1, 1, b"hello world").unwrap();
    let big = vec![0xABu8; MAX_INLINE_PAYLOAD * 2 + 7];
    let loc_big = w.write_value(2, 2, &big).unwrap();
    w.finish().unwrap();
    let rec = read_record_at(&segment_path(&store.segments_dir, loc.segment_id), loc).unwrap();
    assert_eq!(rec.payload, b"hello world");
    assert_eq!(rec.header.data_id, 1);
    let mut entries = BTreeMap::new();
    entries.insert(
        1,
        HandleEntry {
            segment_id: loc.segment_id,
            offset: loc.offset,
            len: loc.len,
            flags: HANDLE_ALIVE,
            seq: 1,
        },
    );
    entries.insert(
        2,
        HandleEntry {
            segment_id: loc_big.segment_id,
            offset: loc_big.offset,
            len: loc_big.len,
            flags: HANDLE_ALIVE,
            seq: 2,
        },
    );
    write_handles(&store.handles_dir, &entries, 3).unwrap();
    let snap = load_handles(&store.handles_dir).unwrap();
    assert_eq!(snap.entries.len(), 2);
    assert_eq!(snap.bad_pages, 0);
    let v1 = read_handle_value(&store, &snap.entries[&1])
        .unwrap()
        .unwrap();
    assert_eq!(v1, b"hello world");
    let v2 = read_handle_value(&store, &snap.entries[&2])
        .unwrap()
        .unwrap();
    assert_eq!(v2, big);
}
