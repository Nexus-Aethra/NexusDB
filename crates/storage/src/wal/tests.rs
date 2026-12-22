use super::record::{
    OP_DEL_V2, OP_PUT_V2, OP_TXN_COMMIT, OP_VECTOR_DEL, OP_VECTOR_PUT, encode_record_v2,
};
use super::*;

#[test]
fn record_roundtrip() {
    let mut buf = Vec::new();
    encode_record_v2(
        &mut buf,
        OP_PUT_V2,
        "db1",
        "t1",
        b"key-a",
        Some(b"val-a"),
        1,
        0,
        1,
    )
    .unwrap();
    encode_record_v2(&mut buf, OP_DEL_V2, "db2", "t2", b"key-b", None, 2, 0, 2).unwrap();
    let recs = decode_records(&buf);
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].db, "db1");
    assert_eq!(recs[0].value.as_deref(), Some(b"val-a".as_ref()));
    assert_eq!(recs[1].table, "t2");
    assert_eq!(recs[1].value, None);
}

#[test]
fn v2_record_roundtrip() {
    let mut buf = Vec::new();
    encode_record_v2(&mut buf, OP_PUT_V2, "db", "t", b"k", Some(b"v1"), 42, 7, 99).unwrap();
    encode_record_v2(&mut buf, OP_DEL_V2, "db", "t", b"k", None, 42, 7, 100).unwrap();
    encode_record_v2(&mut buf, OP_TXN_COMMIT, "db", "t", b"", None, 0, 7, 101).unwrap();
    let recs = decode_records(&buf);
    assert_eq!(recs.len(), 3);
    assert_eq!(recs[0].value.as_deref(), Some(b"v1".as_ref()));
    assert_eq!(recs[0].data_id, 42);
    assert_eq!(recs[0].txn_id, 7);
    assert_eq!(recs[0].seq, 99);
    assert_eq!(recs[1].value, None);
    assert_eq!(recs[1].data_id, 42);
    assert_eq!(recs[1].seq, 100);
    assert!(recs[2].txn_commit);
    assert_eq!(recs[2].txn_id, 7);
    assert_eq!(recs[2].seq, 101);
}

#[test]
fn vector_record_roundtrip_preserves_split_root() {
    let mut buf = Vec::new();
    encode_record_v2(
        &mut buf,
        OP_VECTOR_PUT,
        "db",
        "t",
        b"key",
        Some(&[0u8; 16]),
        42,
        77,
        99,
    )
    .unwrap();
    let recs = decode_records(&buf);
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].kind, WalRecordKind::VectorPut);
    assert_eq!(recs[0].txn_id, 77);
}

#[test]
fn vector_delete_record_roundtrip_preserves_identity() {
    let mut buf = Vec::new();
    encode_record_v2(&mut buf, OP_VECTOR_DEL, "db", "t", b"key", None, 42, 7, 99).unwrap();
    let recs = decode_records(&buf);
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].kind, WalRecordKind::VectorDelete);
    assert_eq!(recs[0].data_id, 42);
    assert_eq!(recs[0].txn_id, 7);
}

#[test]
fn v1_opcodes_are_rejected() {
    let mut buf = Vec::new();
    encode_record_v2(&mut buf, OP_PUT_V2, "db", "t", b"k", Some(b"v"), 42, 0, 1).unwrap();
    buf[8] = 1; // legacy OP_PUT
    let crc = crc32(&buf[8..]);
    buf[4..8].copy_from_slice(&crc.to_le_bytes());
    assert!(decode_records(&buf).is_empty());
}

#[test]
fn torn_tail_truncates() {
    let mut buf = Vec::new();
    encode_record_v2(&mut buf, OP_PUT_V2, "d", "t", b"k1", Some(b"v1"), 1, 0, 1).unwrap();
    let good_len = buf.len();
    encode_record_v2(&mut buf, OP_PUT_V2, "d", "t", b"k2", Some(b"v2"), 2, 0, 2).unwrap();
    // 尾部截一半 = torn write
    buf.truncate(good_len + 5);
    let recs = decode_records(&buf);
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].pkey, b"k1");
    // crc 破坏第二条
    let mut buf2 = Vec::new();
    encode_record_v2(&mut buf2, OP_PUT_V2, "d", "t", b"k1", Some(b"v1"), 1, 0, 1).unwrap();
    let p = buf2.len();
    encode_record_v2(&mut buf2, OP_PUT_V2, "d", "t", b"k2", Some(b"v2"), 2, 0, 2).unwrap();
    buf2[p + 10] ^= 0xFF;
    assert_eq!(decode_records(&buf2).len(), 1);
}

#[test]
fn seal_and_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w = WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).unwrap();
    w.append_put_v2("d", "t", b"k1", b"v1", 1, 0, 1).unwrap();
    w.seal().unwrap(); // k1 落入段 1
    assert!(w.sealed_bytes() > 0, "sealed segment bytes");
    w.append_put_v2("d", "t", b"k2", b"v2", 2, 0, 2).unwrap();
    // buf 未 flush 时 crash 模拟: 段 2 空, 段 1 含 k1
    let segs = WalWriter::existing_segments(tmp.path(), 0);
    assert_eq!(segs.len(), 2);
    let recs = decode_records(&std::fs::read(&segs[0]).unwrap());
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].pkey, b"k1");
    // drop_sealed 只删 sealed 段
    w.drop_sealed();
    assert_eq!(w.sealed_bytes(), 0, "dropped sealed segments");
    let segs = WalWriter::existing_segments(tmp.path(), 0);
    assert_eq!(segs.len(), 1);
    // 重开: 新段号递增, 不覆盖旧段
    drop(w);
    let w2 = WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).unwrap();
    assert_eq!(WalWriter::existing_segments(tmp.path(), 0).len(), 2);
    drop(w2);
}

#[test]
fn mode_parse() {
    assert_eq!(WalMode::parse("off"), Some(WalMode::Off));
    assert_eq!(WalMode::parse("Periodic"), Some(WalMode::Periodic));
    assert_eq!(WalMode::parse("STRICT"), Some(WalMode::Strict));
    assert_eq!(WalMode::parse("bogus"), None);
}
