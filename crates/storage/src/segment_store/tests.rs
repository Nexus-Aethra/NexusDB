use super::codec::{build_record, decode_record};
use super::*;
use crate::handle_table::HandleTable;

fn payload(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

#[test]
fn record_roundtrip_and_crc() {
    let rec = build_record(REC_KIND_VALUE, 7, 0, 1, 1, b"hello", true).unwrap();
    let (hdr, payload) = decode_record(&rec).unwrap();
    assert_eq!(hdr.kind, REC_KIND_VALUE);
    assert_eq!(hdr.data_id, 7);
    assert_eq!(hdr.seq, 1);
    assert_eq!(payload, b"hello");
    let mut bad = rec.clone();
    bad[64] ^= 0xFF;
    assert!(decode_record(&bad).is_err(), "payload crc must detect flip");
}

#[test]
fn append_read_and_reopen_committed() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("segments");
    let loc;
    {
        let mut s = SegmentStore::open(&dir).unwrap();
        let v = payload(0x11, 1024);
        loc = s.write_value(1, 0, 1, &v, false).unwrap();
        let got = s.read_kind_value(loc).unwrap().unwrap();
        assert_eq!(got, v);
        s.sync().unwrap();
    }
    let s2 = SegmentStore::open(&dir).unwrap();
    let got = s2.read_kind_value(loc).unwrap().unwrap();
    assert_eq!(got, payload(0x11, 1024));
    assert_eq!(s2.active_id(), 1);
}

#[test]
fn inactive_segment_reads_reuse_cached_file() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("segments");
    let mut s = SegmentStore::open(&dir).unwrap();
    let loc = s.write_value(42, 0, 1, b"cached", false).unwrap();
    s.sync().unwrap();
    s.rotate_segment().unwrap();

    assert_eq!(s.inactive_cache.borrow().open_count, 0);
    assert_eq!(s.read_kind_value(loc).unwrap(), Some(b"cached".to_vec()));
    assert_eq!(s.inactive_cache.borrow().open_count, 1);
    assert!(s.segment_header(loc.segment_id).unwrap().is_some());
    assert_eq!(s.scan_segment(loc.segment_id).unwrap().len(), 1);
    let (hdr, value) = s.read_record(loc).unwrap();
    assert_eq!(hdr.kind, REC_KIND_VALUE);
    assert_eq!(value.as_slice(), b"cached");
    assert_eq!(s.inactive_cache.borrow().open_count, 1);
    assert_eq!(s.inactive_cache.borrow().entries.len(), 1);
}

#[test]
fn uncommitted_tail_ignored_after_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("segments");
    let committed_loc;
    let uncommitted_loc;
    {
        let mut s = SegmentStore::open(&dir).unwrap();
        committed_loc = s.write_value(1, 0, 1, b"committed", false).unwrap();
        s.sync().unwrap();
        uncommitted_loc = s.write_value(2, 0, 2, b"uncommitted", false).unwrap();
        // no sync / no header commit
    }
    let s2 = SegmentStore::open(&dir).unwrap();
    assert!(s2.read_kind_value(committed_loc).unwrap().is_some());
    assert!(
        s2.read_kind_value(uncommitted_loc).is_err(),
        "uncommitted record must not be visible after reopen"
    );
}

#[test]
fn extent_large_value_roundtrip() {
    let tmp = tempfile::tempdir().unwrap();
    let mut s = SegmentStore::open(tmp.path()).unwrap();
    let v = payload(0x22, MAX_INLINE_PAYLOAD * 2 + 123);
    let loc = s.write_value(9, 0, 5, &v, true).unwrap();
    let (hdr, _) = s.read_record(loc).unwrap();
    assert_eq!(hdr.kind, REC_KIND_EXTENT_MANIFEST);
    let got = s.read_kind_value(loc).unwrap().unwrap();
    assert_eq!(got, v);
}

#[test]
fn gc_removes_dead_segment_and_compacts_live() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("segments");
    let mut handles = HandleTable::open(tmp.path()).unwrap();
    let mut s = SegmentStore::open(&dir).unwrap();
    // Fill segment 1 with values, commit, then rotate to segment 2.
    let mut locs = Vec::new();
    for i in 0..8u64 {
        let id = handles.alloc().unwrap();
        let loc = s
            .write_value(id, 0, i + 1, &payload(i as u8, 2048), false)
            .unwrap();
        handles.put(id, loc, i + 1).unwrap();
        locs.push((id, loc));
    }
    s.sync().unwrap();
    // Rotate so segment 1 is immutable / non-active, then write a record
    // into the new active segment.
    s.rotate_segment().unwrap();
    let id_live = handles.alloc().unwrap();
    let loc_live = s.write_value(id_live, 0, 100, b"active", false).unwrap();
    handles.put(id_live, loc_live, 100).unwrap();
    // Free all but one handle from segment 1.
    for &(id, _) in &locs[1..] {
        handles.free(id).unwrap();
    }
    let cached_loc = handles.lookup(locs[0].0).unwrap().unwrap().loc();
    assert_eq!(
        s.read_kind_value(cached_loc).unwrap(),
        Some(payload(0, 2048))
    );
    assert!(s.inactive_cache.borrow().entries.contains_key(&1));
    let stats = s.gc(&mut handles).unwrap();
    assert!(stats.segments_compacted >= 1 || stats.segments_removed >= 1);
    assert!(
        !list_segment_ids(&dir).unwrap().contains(&1),
        "segment 1 reclaimed"
    );
    assert!(!s.inactive_cache.borrow().entries.contains_key(&1));
    let got = s
        .read_kind_value(handles.lookup(locs[0].0).unwrap().unwrap().loc())
        .unwrap()
        .unwrap();
    assert_eq!(got, payload(0, 2048));
}
