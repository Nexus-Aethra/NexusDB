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
    let segs = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(segs.len(), 2);
    let recs = decode_records(&std::fs::read(&segs[0]).unwrap());
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].pkey, b"k1");
    // drop_sealed 只删 sealed 段
    w.drop_sealed().unwrap();
    assert_eq!(w.sealed_bytes(), 0, "dropped sealed segments");
    let segs = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(segs.len(), 1);
    // 重开: 新段号递增, 不覆盖旧段
    drop(w);
    let w2 = WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).unwrap();
    assert_eq!(
        WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
        2
    );
    drop(w2);
}

#[test]
fn mode_parse() {
    assert_eq!(WalMode::parse("off"), Some(WalMode::Off));
    assert_eq!(WalMode::parse("Periodic"), Some(WalMode::Periodic));
    assert_eq!(WalMode::parse("STRICT"), Some(WalMode::Strict));
    assert_eq!(WalMode::parse("bogus"), None);
}

#[test]
fn open_with_segment_limit_rejects_zero_limit() {
    let tmp = tempfile::tempdir().unwrap();
    let err = match WalWriter::open_with_segment_limit(tmp.path(), 0, WalMode::Periodic, false, 0) {
        Ok(_) => panic!("zero segment limit must be rejected"),
        Err(e) => e,
    };
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    assert!(
        WalWriter::existing_segments(tmp.path(), 0)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn roll_on_segment_limit_tracks_rolled_bytes_and_survives_drop_sealed() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w =
        WalWriter::open_with_segment_limit(tmp.path(), 0, WalMode::Periodic, false, 128).unwrap();

    // 每条记录 50B: 前两条 100B 未达上限, 不滚动.
    for i in 1..=2u64 {
        w.append_put_v2("d", "t", format!("k{i}").as_bytes(), b"v", i, 0, i)
            .unwrap();
        pollster::block_on(w.flush_and_sync()).unwrap();
    }
    assert_eq!(
        WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
        1
    );
    assert_eq!(w.sealed_bytes(), 0);

    // 第三条后 150B >= 128: 段 1 滚入 rolled, cur 切到段 2.
    w.append_put_v2("d", "t", b"k3", b"v", 3, 0, 3).unwrap();
    pollster::block_on(w.flush_and_sync()).unwrap();
    let segs = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(segs.len(), 2);
    let seg1_len = std::fs::metadata(&segs[0]).unwrap().len();
    assert!(seg1_len >= 128);
    assert_eq!(w.sealed_bytes(), seg1_len, "rolled 段应计入 sealed_bytes");

    // 第四条写入段 2, 仍低于上限不滚动.
    w.append_put_v2("d", "t", b"k4", b"v", 4, 0, 4).unwrap();
    pollster::block_on(w.flush_and_sync()).unwrap();
    let segs = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(segs.len(), 2);
    let recs0 = decode_records(&std::fs::read(&segs[0]).unwrap());
    assert_eq!(
        recs0.iter().map(|r| r.pkey.clone()).collect::<Vec<_>>(),
        vec![b"k1".to_vec(), b"k2".to_vec(), b"k3".to_vec()]
    );
    let recs1 = decode_records(&std::fs::read(&segs[1]).unwrap());
    assert_eq!(recs1.len(), 1);
    assert_eq!(recs1[0].pkey, b"k4");

    // drop_sealed 只删 sealed, 不删除 rolled 段.
    w.drop_sealed().unwrap();
    assert_eq!(w.sealed_bytes(), seg1_len);
    assert_eq!(
        WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
        2
    );
    assert!(segs.iter().all(|p| p.exists()));
}

#[test]
fn seal_promotes_rolled_and_drop_sealed_deletes_them() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w =
        WalWriter::open_with_segment_limit(tmp.path(), 0, WalMode::Periodic, false, 128).unwrap();

    for i in 1..=3u64 {
        w.append_put_v2("d", "t", format!("k{i}").as_bytes(), b"v", i, 0, i)
            .unwrap();
        pollster::block_on(w.flush_and_sync()).unwrap();
    }
    let before = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(before.len(), 2);
    let seg1_len = std::fs::metadata(&before[0]).unwrap().len();
    assert_eq!(w.sealed_bytes(), seg1_len);

    // buf 中 k4 随 seal 写入段 2; rolled(段 1) 提升, 段 2 也进 sealed, 开段 3.
    w.append_put_v2("d", "t", b"k4", b"v", 4, 0, 4).unwrap();
    w.seal().unwrap();
    let segs = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(segs.len(), 3);
    assert_eq!(segs[0], before[0]);
    assert_eq!(segs[1], before[1]);
    let seg2_len = std::fs::metadata(&segs[1]).unwrap().len();
    assert_eq!(w.sealed_bytes(), seg1_len + seg2_len);
    let recs0 = decode_records(&std::fs::read(&segs[0]).unwrap());
    assert_eq!(
        recs0.iter().map(|r| r.pkey.clone()).collect::<Vec<_>>(),
        vec![b"k1".to_vec(), b"k2".to_vec(), b"k3".to_vec()]
    );
    let recs1 = decode_records(&std::fs::read(&segs[1]).unwrap());
    assert_eq!(recs1.len(), 1);
    assert_eq!(recs1[0].pkey, b"k4");

    // 提升后的 rolled 随 sealed 一起删除; 新 cur 段保留.
    w.drop_sealed().unwrap();
    assert_eq!(w.sealed_bytes(), 0);
    let remaining = WalWriter::existing_segments(tmp.path(), 0).unwrap();
    assert_eq!(remaining, vec![segs[2].clone()]);
    assert!(!segs[0].exists());
    assert!(!segs[1].exists());
    assert!(segs[2].exists());
}

#[test]
fn empty_seal_does_not_create_extra_segment() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w = WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).unwrap();
    assert_eq!(
        WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
        1
    );

    // 空 cur 且无 rolled: no-op, 不创建额外空段.
    w.seal().unwrap();
    assert_eq!(
        WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
        1
    );
    assert_eq!(w.sealed_bytes(), 0);

    // 有数据时 seal: 旧段进 sealed, 新建空 cur 段.
    w.append_put_v2("d", "t", b"k1", b"v1", 1, 0, 1).unwrap();
    w.seal().unwrap();
    assert_eq!(
        WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
        2
    );
    assert!(w.sealed_bytes() > 0);

    // 新 cur 为空且无 rolled: 再次 seal 仍为 no-op.
    w.seal().unwrap();
    assert_eq!(
        WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
        2
    );
    w.drop_sealed().unwrap();
    assert_eq!(w.sealed_bytes(), 0);
    assert_eq!(
        WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
        1
    );
}

#[test]
fn periodic_due_when_segment_would_cross_limit() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w =
        WalWriter::open_with_segment_limit(tmp.path(), 0, WalMode::Periodic, false, 128).unwrap();
    let period = std::time::Duration::from_secs(3600);

    assert!(!w.periodic_due(period));
    w.append_put_v2("d", "t", b"k1", b"v", 1, 0, 1).unwrap();
    assert!(!w.periodic_due(period));
    w.append_put_v2("d", "t", b"k2", b"v", 2, 0, 2).unwrap();
    assert!(!w.periodic_due(period));
    w.append_put_v2("d", "t", b"k3", b"v", 3, 0, 3).unwrap();
    assert!(
        w.periodic_due(period),
        "待写内容将使当前段超过上限时应立即 due"
    );

    pollster::block_on(w.flush_and_sync()).unwrap();
    assert!(!w.periodic_due(period));
    assert_eq!(
        WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
        2
    );
}

#[test]
fn purge_all_clears_rolled_and_cur_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w =
        WalWriter::open_with_segment_limit(tmp.path(), 0, WalMode::Periodic, false, 128).unwrap();
    for i in 1..=3u64 {
        w.append_put_v2("d", "t", format!("k{i}").as_bytes(), b"v", i, 0, i)
            .unwrap();
        pollster::block_on(w.flush_and_sync()).unwrap();
    }
    assert_eq!(
        WalWriter::existing_segments(tmp.path(), 0).unwrap().len(),
        2
    );
    assert!(w.sealed_bytes() > 0);

    w.purge_all().unwrap();
    assert!(
        WalWriter::existing_segments(tmp.path(), 0)
            .unwrap()
            .is_empty()
    );
}
