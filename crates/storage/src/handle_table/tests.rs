use std::fs::OpenOptions;

use super::*;
use crate::segment_store::RecordLoc;

fn loc(seg: u32, off: u32, len: u16) -> RecordLoc {
    RecordLoc {
        segment_id: seg,
        offset: off,
        len,
        flags: 0,
    }
}

#[test]
fn entry_pack_roundtrip() {
    let l = loc(0xFFFFF, 0x8_3880, 0xFFF0);
    let e = HandleEntry::alive(l, u64::MAX - 7);
    let b = e.to_bytes();
    let d = HandleEntry::from_bytes(&b);
    assert_eq!(e, d);
    assert_eq!(d.segment_id(), 0xFFFFF);
    assert_eq!(d.offset(), 0x8_3880);
    assert_eq!(d.len(), 0xFFF0);
    assert!(d.is_alive());
    assert_eq!(d.seq, u64::MAX - 7);
}

#[test]
fn alloc_put_lookup_free_reuse() {
    let tmp = tempfile::tempdir().unwrap();
    let mut ht = HandleTable::open(tmp.path()).unwrap();
    let id0 = ht.alloc().unwrap();
    assert_eq!(id0, 1, "data_id 0 is reserved");
    ht.put(id0, loc(1, 8192, 100), 1).unwrap();
    let e = ht.lookup(id0).unwrap().unwrap();
    assert!(e.is_alive());
    assert_eq!(e.offset(), 8192);
    assert_eq!(e.seq, 1);

    let id1 = ht.alloc().unwrap();
    assert_ne!(id0, id1);
    ht.put(id1, loc(1, 8300, 50), 2).unwrap();
    assert!(ht.free(id0).unwrap());
    assert!(ht.lookup(id0).unwrap().is_none());

    let reused = ht.alloc().unwrap();
    assert_eq!(reused, id0, "free-list should reuse freed data_id");
    ht.put(reused, loc(1, 8400, 20), 3).unwrap();
    assert_eq!(ht.lookup(reused).unwrap().unwrap().offset(), 8400);
}

#[test]
fn alloc_after_reopen_skips_reserved_zero() {
    let tmp = tempfile::tempdir().unwrap();
    {
        let mut ht = HandleTable::open(tmp.path()).unwrap();
        let id = ht.alloc().unwrap();
        assert_eq!(id, 1);
        ht.put(id, loc(1, 8192, 64), 1).unwrap();
    }
    let mut ht = HandleTable::open(tmp.path()).unwrap();
    assert_eq!(ht.alloc().unwrap(), 2);
}

#[test]
fn tombstone_and_reopen_replay_log() {
    let tmp = tempfile::tempdir().unwrap();
    let id;
    {
        let mut ht = HandleTable::open(tmp.path()).unwrap();
        id = ht.alloc().unwrap();
        ht.put(id, loc(1, 8192, 64), 1).unwrap();
        ht.tombstone(id, loc(1, 8300, 32), 2).unwrap();
    }
    let mut ht2 = HandleTable::open(tmp.path()).unwrap();
    let e = ht2.lookup(id).unwrap().unwrap();
    assert!(e.is_tombstone());
    assert_eq!(e.offset(), 8300);
    assert_eq!(ht2.next_seq(), 3);
    ht2.sync().unwrap();
    let mut ht3 = HandleTable::open(tmp.path()).unwrap();
    let e = ht3.lookup(id).unwrap().unwrap();
    assert!(e.is_tombstone());
    assert_eq!(e.offset(), 8300);
    assert_eq!(ht3.log_bytes(), 0);
}

#[test]
fn torn_log_tail_truncated() {
    let tmp = tempfile::tempdir().unwrap();
    let id;
    {
        let mut ht = HandleTable::open(tmp.path()).unwrap();
        id = ht.alloc().unwrap();
        ht.put(id, loc(1, 8192, 64), 1).unwrap();
    }
    let log_path = tmp.path().join("handle.log");
    let mut f = OpenOptions::new().append(true).open(&log_path).unwrap();
    use std::io::Write;
    f.write_all(&[0xAA; 10]).unwrap();
    drop(f);
    let mut ht = HandleTable::open(tmp.path()).unwrap();
    assert!(ht.lookup(id).unwrap().is_some());
    assert_eq!(ht.log_bytes(), HANDLE_LOG_RECORD_SIZE as u64);
}
