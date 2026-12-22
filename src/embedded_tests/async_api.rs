use super::*;

/// ⭐ Async API: 一次性覆盖 set_many_async / get_many_async / get_typed_async /
/// list_async / list_prefix_async / list_limit_async / list_range_async /
/// list_range_prefix_async / list_typed_async / list_typed_range_async /
/// list_typed_range_prefix_async — 全部用 pollster 跑 (单线程 block_on).
#[test]
fn async_api_parity_with_sync() {
    let temp = tempfile::tempdir().unwrap();
    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 2; // 跨 shard 验证 fan-out 路径
    let db = NexusDb::open(options).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app.create_table("kv").unwrap();

    // 1. set_many_async: 5 个 key 一次批量写
    let entries: &[(&[u8], &[u8])] = &[
        (b"a", b"1"),
        (b"b", b"2"),
        (b"c", b"3"),
        (b"d", b"4"),
        (b"e", b"5"),
    ];
    let write_results = pollster::block_on(table.set_many_async(entries));
    assert_eq!(write_results.len(), 5);
    assert!(write_results.iter().all(|r| r.is_ok()));

    // 2. get_many_async: 读回 + 验证同序
    let keys: &[&[u8]] = &[b"a", b"c", b"missing", b"e"];
    let read_results = pollster::block_on(table.get_many_async(keys));
    assert_eq!(read_results.len(), 4);
    assert_eq!(read_results[0].as_ref().unwrap(), &Some(b"1".to_vec()));
    assert_eq!(read_results[1].as_ref().unwrap(), &Some(b"3".to_vec()));
    assert_eq!(read_results[2].as_ref().unwrap(), &None);
    assert_eq!(read_results[3].as_ref().unwrap(), &Some(b"5".to_vec()));

    // 3. get_typed_async: 单点类型感知
    let typed = pollster::block_on(table.get_typed_async(b"b")).unwrap();
    match typed {
        Some(TypedValue::Raw(v)) => assert_eq!(v.as_slice(), b"2"),
        other => panic!("expected Raw(\"2\"), got {other:?}"),
    }
    assert!(
        pollster::block_on(table.get_typed_async(b"missing"))
            .unwrap()
            .is_none()
    );

    // 4. list_async: 全量
    let all = pollster::block_on(table.list_async()).unwrap();
    assert_eq!(
        all,
        vec![
            b"a".to_vec(),
            b"b".to_vec(),
            b"c".to_vec(),
            b"d".to_vec(),
            b"e".to_vec()
        ]
    );

    // 5. list_prefix_async
    let c_pref = pollster::block_on(table.list_prefix_async(b"c")).unwrap();
    assert_eq!(c_pref, vec![b"c".to_vec()]);

    // 6. list_limit_async
    let first2 = pollster::block_on(table.list_limit_async(2)).unwrap();
    assert_eq!(first2, vec![b"a".to_vec(), b"b".to_vec()]);

    // 7. list_range_async: 范围闭开
    let range = pollster::block_on(table.list_range_async(b"b", b"d", 0)).unwrap();
    assert_eq!(range, vec![b"b".to_vec(), b"c".to_vec()]);

    // 8. list_range_prefix_async
    let rp = pollster::block_on(table.list_range_prefix_async(b"a", b"d", b"", 0)).unwrap();
    assert_eq!(rp, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);

    // 9. list_typed_async
    let typed_all = pollster::block_on(table.list_typed_async()).unwrap();
    assert_eq!(typed_all.len(), 5);
    for (k, v) in &typed_all {
        // 全部 raw
        assert!(matches!(v, TypedValue::Raw(_)), "{k:?} not raw");
    }

    // 10. list_typed_limit_async
    let typed_first2 = pollster::block_on(table.list_typed_limit_async(2)).unwrap();
    assert_eq!(typed_first2.len(), 2);

    // 11. list_typed_range_async
    let typed_range = pollster::block_on(table.list_typed_range_async(b"b", b"d", 0)).unwrap();
    assert_eq!(typed_range.len(), 2);

    // 12. list_typed_range_prefix_async (与上同, prefix 空)
    let typed_rp =
        pollster::block_on(table.list_typed_range_prefix_async(b"b", b"d", b"", 0)).unwrap();
    assert_eq!(typed_rp.len(), 2);

    // 13. get_many_typed_async: 类型感知批量读
    let typed_many = pollster::block_on(table.get_many_typed_async(&[b"a", b"missing", b"c"]));
    assert_eq!(typed_many.len(), 3);
    assert!(matches!(
        typed_many[0].as_ref().unwrap(),
        Some(TypedValue::Raw(v)) if v == b"1"
    ));
    assert!(typed_many[1].as_ref().unwrap().is_none());
    assert!(matches!(
        typed_many[2].as_ref().unwrap(),
        Some(TypedValue::Raw(v)) if v == b"3"
    ));

    drop(table);
    drop(app);
    db.close().unwrap();
}

/// 回归: list_prefix_async 对含 `\x00` 的 prefix 不会被截断.
///
/// 场景: 4 个 user key 前 7 字节相同, 只差第 8 字节; 第 1~3 字节全为 0x00.
/// 误传 C 字符串语义时 prefix 会被截短, 命中全部 key. Rust `starts_with`
/// 是字节比较, 应只返回 1 条.
#[test]
fn list_prefix_async_with_nul_bytes() {
    let temp = tempfile::tempdir().unwrap();
    let options = EmbeddedOptions::new(temp.path());
    let db = NexusDb::open(options).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app.create_table("kv").unwrap();

    let common = [0x00u8, 0x00, 0x00, 0x12, 0xE8, 0x93, 0x70];
    let ids: &[&[u8]] = &[b"\x01", b"\x02", b"\x03", b"\x04"];
    for id in ids {
        let mut k = common.to_vec();
        k.extend_from_slice(id);
        table.set(&k, b"v").unwrap();
    }

    // 单独查每个 subject: 必须恰好 1 条.
    for id in ids {
        let mut prefix = common.to_vec();
        prefix.extend_from_slice(id);
        let got = pollster::block_on(table.list_prefix_async(&prefix)).unwrap();
        assert_eq!(
            got.len(),
            1,
            "prefix {prefix:?} matched {} keys, expected 1",
            got.len()
        );
        assert_eq!(got[0], prefix);
    }

    drop(table);
    drop(app);
    db.close().unwrap();
}

/// ⭐ Async 跨 shard 正确性: 在 num_shards=2 下批量写, list_async 收齐
/// (验证 fan-out + 归并不丢 key, 不重复).
#[test]
fn async_cross_shard_correctness() {
    let temp = tempfile::tempdir().unwrap();
    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 3;
    let db = NexusDb::open(options).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app.create_table("sharded").unwrap();

    // 20 个 key, 跨 3 shard 分布
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..20)
        .map(|i| {
            let k = format!("k{i:02}");
            let v = format!("v{i}");
            (k.into_bytes(), v.into_bytes())
        })
        .collect();
    let entry_refs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let results = pollster::block_on(table.set_many_async(&entry_refs));
    assert!(results.iter().all(|r| r.is_ok()));

    // list_async 应收齐 20 个
    let all = pollster::block_on(table.list_async()).unwrap();
    assert_eq!(all.len(), 20);

    // 升序排列 (BTree 序: k00 < k01 < ... < k19)
    let expected: Vec<Vec<u8>> = (0..20).map(|i| format!("k{i:02}").into_bytes()).collect();
    assert_eq!(all, expected);

    // 范围 [k05, k15) 闭开: 10 个
    let range = pollster::block_on(table.list_range_async(b"k05", b"k15", 0)).unwrap();
    assert_eq!(range.len(), 10);
    assert_eq!(range[0], b"k05".to_vec());
    assert_eq!(range[9], b"k14".to_vec());

    drop(table);
    drop(app);
    db.close().unwrap();
}
