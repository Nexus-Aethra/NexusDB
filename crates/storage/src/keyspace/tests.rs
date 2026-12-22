use super::*;

#[test]
fn string_roundtrip_and_kind_isolation() {
    let s = encode_string(b"user:1");
    assert_eq!(s[0], KIND_STRING);
    // 同名 user key 的 String 与统一类型 meta 首字节不同 → 不冲突
    let h = encode_type_meta(b"user:1");
    assert_ne!(s[0], h[0]);
    assert_eq!(split_type_meta(&h), Some(&b"user:1"[..]));
}

#[test]
fn data_split_binary_safe() {
    // key/field 含 \x00 也无歧义 (长度前缀而非分隔符)
    let e1 = encode_data(KIND_HASH, b"a", b"b\x00c");
    let e2 = encode_data(KIND_HASH, b"a\x00b", b"c");
    assert_ne!(e1, e2);
    assert_eq!(split_data(&e1), Some((&b"a"[..], &b"b\x00c"[..])));
    assert_eq!(split_data(&e2), Some((&b"a\x00b"[..], &b"c"[..])));
}

#[test]
fn prefix_containment_no_overreach() {
    // user:1 的 data 前缀不能是 user:10 的 data 行前缀
    let p1 = data_prefix(KIND_HASH, b"user:1");
    let row10 = encode_data(KIND_HASH, b"user:10", b"f");
    assert!(!row10.starts_with(&p1), "user:1 前缀误扫到 user:10");
    let row1 = encode_data(KIND_HASH, b"user:1", b"f");
    assert!(row1.starts_with(&p1));
}

#[test]
fn f64_ordered_monotonic() {
    let vals = [
        f64::NEG_INFINITY,
        -1e300,
        -1.5,
        -0.0,
        0.0,
        1.5,
        1e300,
        f64::INFINITY,
    ];
    let mut prev: Option<[u8; 8]> = None;
    for &v in &vals {
        let e = encode_f64_ordered(v);
        if let Some(p) = prev {
            assert!(p <= e, "score 编码非单调: {v}");
        }
        prev = Some(e);
        // roundtrip (跳过 -0.0/0.0 位模式差异)
        if v != 0.0 {
            assert_eq!(decode_f64_ordered(e), v);
        }
    }
}

#[test]
fn idx_ordered_monotonic() {
    let vals = [i64::MIN, -1000, -1, 0, 1, 1000, i64::MAX];
    let mut prev: Option<[u8; 8]> = None;
    for &v in &vals {
        let e = encode_idx(v);
        if let Some(p) = prev {
            assert!(p < e);
        }
        prev = Some(e);
        assert_eq!(decode_idx(e), v);
    }
}

#[test]
fn zscore_split_roundtrip() {
    let score = encode_f64_ordered(3.5);
    let e = encode_zscore(b"z", score, b"m1");
    assert_eq!(split_zscore(&e), Some((&b"z"[..], score, &b"m1"[..])));
    assert!(e.starts_with(&zscore_prefix(b"z")));
}

// =============== ⭐ Q3: 索引行编码 ===============

#[test]
fn index_entry_roundtrip() {
    // 数值
    let ev = encode_index_num(encode_idx(-7));
    let e = encode_index_entry(3, &ev, b"pk1");
    let (iid, val, pk) = split_index_entry(&e).unwrap();
    assert_eq!(iid, 3);
    assert_eq!(decode_idx(val.try_into().unwrap()), -7);
    assert_eq!(pk, b"pk1");
    assert!(e.starts_with(&index_value_prefix(3, &ev)));
    assert!(e.starts_with(&index_prefix(3)));
    // 字节串 (含内嵌 0x00, pk 也含 0x00)
    let ev = encode_index_bytes(b"a\x00b");
    let e = encode_index_entry(9, &ev, b"p\x00k");
    let (iid, val, pk) = split_index_entry(&e).unwrap();
    assert_eq!(
        (iid, val.as_slice(), pk),
        (9, &b"a\x00b"[..], &b"p\x00k"[..])
    );
}

#[test]
fn index_bytes_memcmp_order_matches_value_order() {
    // 编码后 memcmp 序 == 原值字典序 (含 0x00 边界情形)
    let vals: Vec<&[u8]> = vec![
        b"",
        b"\x00",
        b"\x00\x00",
        b"\x00\x01",
        b"a",
        b"a\x00",
        b"a\x00x",
        b"a\x01",
        b"ab",
        b"b",
    ];
    for w in vals.windows(2) {
        let (lo, hi) = (encode_index_bytes(w[0]), encode_index_bytes(w[1]));
        assert!(lo < hi, "编码破坏序: {:?} vs {:?}", w[0], w[1]);
    }
}

#[test]
fn index_value_prefix_no_cross_value_match() {
    // 等值前缀不误圈其它值的行 ("a" 的前缀不匹配 "a\x00"/"ab" 的行)
    let pa = index_value_prefix(1, &encode_index_bytes(b"a"));
    for other in [&b"a\x00"[..], b"ab", b"a\x01"] {
        let row = encode_index_entry(1, &encode_index_bytes(other), b"pk");
        assert!(!row.starts_with(&pa), "值 {other:?} 被 a 的等值前缀误圈");
    }
    let row_a = encode_index_entry(1, &encode_index_bytes(b"a"), b"pk");
    assert!(row_a.starts_with(&pa));
    // 不同 iid 隔离
    assert!(!row_a.starts_with(&index_prefix(2)));
}

#[test]
fn schema_row_key_isolated() {
    let k = encode_schema_row();
    assert_eq!(k, vec![SCHEMA_ROW]);
    // 与其它 kind 首字节全不冲突
    for b in [
        KIND_STRING,
        KIND_HASH,
        KIND_LIST,
        KIND_SET,
        KIND_ZSET,
        TYPE_META,
        KIND_INDEX,
    ] {
        assert_ne!(k[0], b);
    }
}
