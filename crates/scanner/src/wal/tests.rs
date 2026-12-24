use super::*;

#[allow(clippy::too_many_arguments)]
fn encode_v2(
    buf: &mut Vec<u8>,
    op: u8,
    db: &str,
    table: &str,
    key: &[u8],
    value: Option<&[u8]>,
    data_id: u64,
    txn_id: u64,
    seq: u64,
) {
    let val = value.unwrap_or(&[]);
    let mut payload = vec![op];
    payload.extend_from_slice(&(db.len() as u16).to_le_bytes());
    payload.extend_from_slice(db.as_bytes());
    payload.extend_from_slice(&(table.len() as u16).to_le_bytes());
    payload.extend_from_slice(table.as_bytes());
    payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
    payload.extend_from_slice(key);
    payload.extend_from_slice(&data_id.to_le_bytes());
    payload.extend_from_slice(&txn_id.to_le_bytes());
    payload.extend_from_slice(&seq.to_le_bytes());
    payload.extend_from_slice(&(val.len() as u32).to_le_bytes());
    payload.extend_from_slice(val);
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(&crc32(&payload).to_le_bytes());
    buf.extend_from_slice(&payload);
}

type V3Rec<'a> = (
    u8,
    u64,
    &'a str,
    &'a str,
    &'a [u8],
    Option<&'a [u8]>,
    u64,
    u64,
    u64,
);

fn make_v3(records: &[V3Rec<'_>]) -> Vec<u8> {
    let mut out = vec![0u8; HEADER_LEN];
    out[0..8].copy_from_slice(&V3_MAGIC);
    out[8..10].copy_from_slice(&V3_VERSION.to_le_bytes());
    out[12..16].copy_from_slice(&7u32.to_le_bytes());
    out[16..24].copy_from_slice(&9u64.to_le_bytes());
    let crc = crc32(&out[0..24]);
    out[24..28].copy_from_slice(&crc.to_le_bytes());
    let mut count = 0u64;
    let mut max_lsn = 0u64;
    let mut has_txn = false;
    for &(kind, lsn, db, table, key, value, data_id, txn_id, seq) in records {
        let mut payload = vec![kind];
        payload.extend_from_slice(&lsn.to_le_bytes());
        payload.extend_from_slice(&(db.len() as u32).to_le_bytes());
        payload.extend_from_slice(db.as_bytes());
        payload.extend_from_slice(&(table.len() as u32).to_le_bytes());
        payload.extend_from_slice(table.as_bytes());
        match kind {
            1 | 2 => {
                payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
                payload.extend_from_slice(key);
                payload.extend_from_slice(&data_id.to_le_bytes());
                payload.extend_from_slice(&txn_id.to_le_bytes());
                payload.extend_from_slice(&seq.to_le_bytes());
                if kind == 1 {
                    let v = value.unwrap_or(&[]);
                    payload.extend_from_slice(&(v.len() as u32).to_le_bytes());
                    payload.extend_from_slice(v);
                }
            }
            3 => {
                payload.extend_from_slice(&txn_id.to_le_bytes());
                payload.extend_from_slice(&seq.to_le_bytes());
            }
            4 | 5 => {
                payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
                payload.extend_from_slice(key);
                payload.extend_from_slice(&data_id.to_le_bytes());
                payload.extend_from_slice(&txn_id.to_le_bytes());
                payload.extend_from_slice(&seq.to_le_bytes());
                if kind == 4 {
                    let v = value.unwrap_or(&[]);
                    payload.extend_from_slice(&(v.len() as u32).to_le_bytes());
                    payload.extend_from_slice(v);
                }
            }
            _ => {}
        }
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&crc32(&payload).to_le_bytes());
        out.extend_from_slice(&payload);
        count += 1;
        max_lsn = max_lsn.max(lsn);
        let kind = match kind {
            1 => WalRecordKind::SegmentPut,
            2 => WalRecordKind::SegmentDelete,
            3 => WalRecordKind::TxnCommit,
            4 => WalRecordKind::VectorPut,
            _ => WalRecordKind::VectorDelete,
        };
        has_txn |= affects_txn_scan(kind, txn_id);
    }
    let mut footer = [0u8; FOOTER_LEN];
    footer[0..8].copy_from_slice(&FOOTER_MAGIC);
    footer[8..16].copy_from_slice(&count.to_le_bytes());
    footer[16..24].copy_from_slice(&max_lsn.to_le_bytes());
    let flags = if has_txn { FOOTER_FLAG_HAS_TXN } else { 0 };
    footer[24..28].copy_from_slice(&flags.to_le_bytes());
    let fcrc = crc32(&footer[0..28]);
    footer[28..32].copy_from_slice(&fcrc.to_le_bytes());
    out.extend_from_slice(&footer);
    out
}

#[test]
fn crc32_matches_known_values() {
    assert_eq!(crc32(b""), 0);
    assert_eq!(crc32(b"hello"), 0x3610_A686);
}

#[test]
fn decodes_current_v2_records() {
    let mut buf = Vec::new();
    encode_v2(&mut buf, 3, "db", "t", b"k", Some(b"v"), 5, 0, 1);
    encode_v2(&mut buf, 4, "db", "t", b"k2", None, 6, 0, 2);
    encode_v2(&mut buf, 5, "db", "t", b"", None, 0, 9, 3);
    let scan = scan_segment(&buf);
    assert_eq!(scan.format, SegmentFormat::V2);
    assert_eq!(scan.records.len(), 3);
    assert_eq!(scan.records[0].kind, WalRecordKind::SegmentPut);
    assert_eq!(scan.records[0].value.as_deref(), Some(b"v".as_ref()));
    assert_eq!(scan.records[1].kind, WalRecordKind::SegmentDelete);
    assert!(scan.records[1].value.is_none());
    assert_eq!(scan.records[2].kind, WalRecordKind::TxnCommit);
    assert_eq!(scan.end, SegmentEnd::CleanEof);
}

#[test]
fn decodes_v3_header_footer_and_all_record_kinds() {
    let bytes = make_v3(&[
        (1, 1, "db", "t", b"k", Some(b"v"), 11, 0, 1),
        (2, 2, "db", "t", b"k", None, 11, 0, 2),
        (3, 3, "db", "t", b"", None, 0, 77, 3),
        (4, 4, "db", "vec", b"vk", Some(&[9u8; 16]), 22, 3, 4),
        (5, 5, "db", "vec", b"vk", None, 22, 3, 5),
    ]);
    let scan = scan_segment(&bytes);
    assert_eq!(scan.format, SegmentFormat::V3);
    assert_eq!(scan.shard_id, Some(7));
    assert_eq!(scan.segment_seq, Some(9));
    assert_eq!(scan.records.len(), 5);
    assert_eq!(scan.records[0].lsn, 1);
    assert_eq!(scan.records[0].data_id, 11);
    assert_eq!(scan.records[3].kind, WalRecordKind::VectorPut);
    assert_eq!(scan.records[3].value.as_deref(), Some(&[9u8; 16][..]));
    assert_eq!(
        scan.end,
        SegmentEnd::Complete {
            record_count: 5,
            max_lsn: 5,
            has_txn_records: true
        }
    );
}

#[test]
fn reports_torn_tail_and_crc_corruption() {
    let mut buf = Vec::new();
    encode_v2(&mut buf, 3, "d", "t", b"k1", Some(b"v1"), 1, 0, 1);
    let good = buf.len();
    encode_v2(&mut buf, 3, "d", "t", b"k2", Some(b"v2"), 2, 0, 2);
    let torn = buf[..good + 5].to_vec();
    assert_eq!(
        scan_segment(&torn).end,
        SegmentEnd::TornTail { offset: good }
    );
    let mut corrupt = buf.clone();
    corrupt[good + 10] ^= 0xFF;
    assert_eq!(
        scan_segment(&corrupt).end,
        SegmentEnd::Corrupt {
            offset: good,
            reason: "record crc mismatch"
        }
    );
}

#[test]
fn rejects_unknown_v3_version() {
    let mut bytes = make_v3(&[]);
    bytes[8..10].copy_from_slice(&4u16.to_le_bytes());
    let scan = scan_segment(&bytes);
    assert_eq!(
        scan.end,
        SegmentEnd::Corrupt {
            offset: 0,
            reason: "unsupported WAL segment version"
        }
    );
}
