use super::*;

/// ⭐ Phase Scan: 范围扫描 `[start, end)` 闭开区间 + 前缀组合.
#[test]
fn scan_list_range_basic() {
    let temp = tempfile::tempdir().unwrap();
    // 2 shards 验证跨 shard 归并也对
    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 2;
    let db = NexusDb::open(options).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app.create_table("data").unwrap();
    // 写 7 个定长 key, BTree 序: a b c d e f g
    for k in [b"a" as &[u8], b"b", b"c", b"d", b"e", b"f", b"g"] {
        table.set(k, b"1").unwrap();
    }

    // 1. [b, e) 闭开 → b, c, d (e 不含)
    let r = table.list_range(b"b", b"e", 0).unwrap();
    assert_eq!(r, vec![b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]);

    // 2. [b, e] 闭闭: 用 (b, "f") 模拟 (e 之后第一个 key 作为 exclusive)
    let r2 = table.list_range(b"b", b"f", 0).unwrap();
    assert_eq!(
        r2,
        vec![b"b".to_vec(), b"c".to_vec(), b"d".to_vec(), b"e".to_vec()]
    );

    // 3. 整个表: [空, 空)
    let r3 = table.list_range(b"", b"", 0).unwrap();
    assert_eq!(r3.len(), 7);

    // 4. start 之后到表尾: [d, 空)
    let r4 = table.list_range(b"d", b"", 0).unwrap();
    assert_eq!(
        r4,
        vec![b"d".to_vec(), b"e".to_vec(), b"f".to_vec(), b"g".to_vec()]
    );

    // 5. 从头到 end: [空, d)
    let r5 = table.list_range(b"", b"d", 0).unwrap();
    assert_eq!(r5, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);

    // 6. 闭区间包含 start: [c, c) → 空 (start == end)
    let r6 = table.list_range(b"c", b"c", 0).unwrap();
    assert!(r6.is_empty());

    // 7. start 不在表内: [bb, d) → c (BTree 序: a < b < bb < c < d, d exclusive)
    let r7 = table.list_range(b"bb", b"d", 0).unwrap();
    assert_eq!(r7, vec![b"c".to_vec()]);

    // 8. 全表外: [x, z) → 空
    let r8 = table.list_range(b"x", b"z", 0).unwrap();
    assert!(r8.is_empty());

    // 9. limit 截断: [b, g) 限 2 → b, c
    let r9 = table.list_range(b"b", b"g", 2).unwrap();
    assert_eq!(r9, vec![b"b".to_vec(), b"c".to_vec()]);

    drop(table);
    drop(app);
    db.close().unwrap();
}

/// ⭐ Phase Scan: 范围 + 前缀自由组合.
#[test]
fn scan_list_range_with_prefix() {
    let temp = tempfile::tempdir().unwrap();
    let db = NexusDb::open(EmbeddedOptions::new(temp.path())).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app.create_table("kv").unwrap();
    // 写混合 key: user:1000/2000/3000/4000 + raw: foo/bar
    for k in [
        b"user:1000" as &[u8],
        b"user:2000",
        b"user:3000",
        b"user:4000",
        b"foo",
        b"bar",
    ] {
        table.set(k, b"v").unwrap();
    }

    // 1. start=空, end="user:3000", prefix="user:" → user:1000, user:2000
    let r1 = table
        .list_range_prefix(b"", b"user:3000", b"user:", 0)
        .unwrap();
    assert_eq!(r1, vec![b"user:1000".to_vec(), b"user:2000".to_vec()]);

    // 2. start="user:2000", end="user:5000", prefix="user:" → user:2000/3000/4000
    let r2 = table
        .list_range_prefix(b"user:2000", b"user:5000", b"user:", 0)
        .unwrap();
    assert_eq!(
        r2,
        vec![
            b"user:2000".to_vec(),
            b"user:3000".to_vec(),
            b"user:4000".to_vec(),
        ]
    );

    // 3. start="user:", end="user:~", prefix="user:" → 全部 4 个
    let r3 = table
        .list_range_prefix(b"user:", b"user:~", b"user:", 0)
        .unwrap();
    assert_eq!(r3.len(), 4);

    // 4. start="user:3000", end=空 → 从 user:3000 到表尾
    //    注意 BTree 字节序: a < b < f < u, 所以 foo/bar 在 user:* 之前.
    //    即 "user:3000" 之后只有 user:3000, user:4000.
    let r4 = table.list_range(b"user:3000", b"", 0).unwrap();
    assert_eq!(r4.len(), 2);
    assert_eq!(r4[0], b"user:3000".to_vec());
    assert_eq!(r4[1], b"user:4000".to_vec());

    drop(table);
    drop(app);
    db.close().unwrap();
}

/// ⭐ Phase Scan: 范围 + 类型感知 一次往返拿 (key, typed_value).
#[test]
fn scan_list_typed_range_mixed_types() {
    let temp = tempfile::tempdir().unwrap();
    let db = NexusDb::open(EmbeddedOptions::new(temp.path())).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app.create_table("mixed").unwrap();
    // raw 字符串
    table.set(b"a:001", b"alice").unwrap();
    table.set(b"b:002", b"bob").unwrap();
    // int (走 INCR 触发 TAG_I64)
    table.set(b"c:003", b"0").unwrap();
    table.manager.batch_ops(&[shard_manager::BatchOp::Incr {
        db: table.database.clone(),
        table: table.name.clone(),
        key: b"c:003".to_vec(),
        delta: 42,
    }]);
    // float (走 INCRBYFLOAT 触发 TAG_F64; 取值任意, 只要非整数即可)
    table.set(b"d:004", b"0").unwrap();
    table
        .manager
        .batch_ops(&[shard_manager::BatchOp::IncrFloat {
            db: table.database.clone(),
            table: table.name.clone(),
            key: b"d:004".to_vec(),
            delta: 2.5,
        }]);

    // 范围 [b, d) 闭开: b:002, c:003 (d:004 不含)
    let entries = table.list_typed_range(b"b", b"d", 0).unwrap();
    assert_eq!(entries.len(), 2);
    let mut by_key: std::collections::HashMap<&[u8], &TypedValue> =
        std::collections::HashMap::new();
    for (k, v) in &entries {
        by_key.insert(k.as_slice(), v);
    }
    match by_key[b"b:002".as_slice()] {
        TypedValue::Raw(v) => assert_eq!(v.as_slice(), b"bob"),
        other => panic!("expected Raw(\"bob\"), got {other:?}"),
    }
    match by_key[b"c:003".as_slice()] {
        TypedValue::Int(n) => assert_eq!(*n, 42),
        other => panic!("expected Int(42), got {other:?}"),
    }
    // d:004 不在范围内
    assert!(!by_key.contains_key(b"d:004".as_slice()));

    drop(table);
    drop(app);
    db.close().unwrap();
}
