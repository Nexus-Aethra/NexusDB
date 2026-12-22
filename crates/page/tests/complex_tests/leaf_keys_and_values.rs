use super::*;

/// 测试包含 \0 字节的 key (二进制安全).
#[test]
fn leaf_insert_binary_keys_with_null_bytes() {
    let mut page = leaf_new();
    let keys: Vec<Vec<u8>> = vec![
        vec![0x00, 0x01, 0x02],
        vec![0xFF, 0xFE, 0xFD],
        vec![0x00, 0x00, 0x00],
        vec![0xFF, 0xFF, 0xFF],
        vec![0x00, b'a', 0x00, b'b', 0x00],
        vec![0x80, 0x81, 0x82, 0x83],
    ];

    for (i, key) in keys.iter().enumerate() {
        leaf_insert(&mut page, key, format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), keys.len() as u16);

    for (i, key) in keys.iter().enumerate() {
        assert_eq!(leaf_get(&page, key).unwrap(), format!("v{i}").as_bytes());
    }
}

/// 测试 1 字节 key (最短可能 key).
#[test]
fn leaf_insert_single_byte_keys() {
    let mut page = leaf_new();
    let bytes: Vec<u8> = (0u8..=255).collect();
    for &b in &bytes {
        leaf_insert(&mut page, &[b], &[b]).unwrap();
    }
    assert_eq!(page_key_count(&page), bytes.len() as u16);

    for &b in &bytes {
        assert_eq!(leaf_get(&page, &[b]).unwrap(), vec![b]);
    }
}

/// 高前缀压缩: 所有 key 共享长前缀.
#[test]
fn leaf_high_prefix_compression() {
    let mut page = leaf_new();
    let common_prefix = b"very.long.common.prefix.that.is.shared.by.all.keys/";
    for i in 0..200 {
        let mut key = common_prefix.to_vec();
        key.extend_from_slice(format!("item_{i:06}").as_bytes());
        leaf_insert(&mut page, &key, format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 200);

    for i in 0..200 {
        let mut key = common_prefix.to_vec();
        key.extend_from_slice(format!("item_{i:06}").as_bytes());
        assert_eq!(leaf_get(&page, &key).unwrap(), format!("v{i}").as_bytes());
    }
}

/// 无共同前缀: 每次插入都是全新前缀, 触发段分裂.
#[test]
fn leaf_no_common_prefix() {
    let mut page = leaf_new();
    // 256 个完全不同前缀的 key
    for i in 0..256 {
        // 构造完全不同的前缀 (高位字节不同)
        let hi = (i / 16) as u8;
        let lo = (i % 16) as u8;
        let key = [hi, lo, 0xAA, 0xBB, 0xCC];
        leaf_insert(&mut page, &key, &[i as u8]).unwrap();
    }
    assert_eq!(page_key_count(&page), 256);

    for i in 0..256 {
        let hi = (i / 16) as u8;
        let lo = (i % 16) as u8;
        let key = [hi, lo, 0xAA, 0xBB, 0xCC];
        assert_eq!(leaf_get(&page, &key).unwrap(), vec![i as u8]);
    }
}

/// 短前缀 → 长前缀 → 短前缀循环插入, 验证段状态正确.
#[test]
fn leaf_alternating_short_long_prefix() {
    let mut page = leaf_new();
    // 短前缀 keys
    for i in 0..50 {
        let key = format!("s{i}");
        leaf_insert(&mut page, key.as_bytes(), format!("s{i}").as_bytes()).unwrap();
    }
    // 长前缀 keys (字典序在 s 之后)
    for i in 0..50 {
        let key = format!("longerprefix_{i:04}_zzzz");
        leaf_insert(&mut page, key.as_bytes(), format!("l{i}").as_bytes()).unwrap();
    }
    // 再插短前缀 (字典序在最前)
    for i in 0..50 {
        let key = format!("a{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("a{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 150);

    // 全部验证
    for i in 0..50 {
        let key = format!("a{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("a{i}").as_bytes()
        );
        let key = format!("s{i}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("s{i}").as_bytes()
        );
        let key = format!("longerprefix_{i:04}_zzzz");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("l{i}").as_bytes()
        );
    }
}

/// value 长度从 0 到 200 字节, 测试 varint 编码.
#[test]
fn leaf_value_size_variation() {
    let mut page = leaf_new();
    let mut keys: Vec<Vec<u8>> = Vec::new();
    let mut values: Vec<Vec<u8>> = Vec::new();
    for i in 0..50 {
        // value 长度 = i*4, 从 0 字节到 196 字节
        let value: Vec<u8> = vec![b'x'; i * 4];
        let key = format!("vk_{i:04}");
        match leaf_insert(&mut page, key.as_bytes(), &value) {
            Ok(()) => {
                keys.push(key.into_bytes());
                values.push(value);
            }
            Err(_) => break, // page 满了
        }
    }
    assert!(
        keys.len() >= 20,
        "should insert at least 20 keys, got {}",
        keys.len()
    );

    for (i, (key, expected)) in keys.iter().zip(values.iter()).enumerate() {
        let got = leaf_get(&page, key).unwrap();
        assert_eq!(got, *expected, "value mismatch at i={i}");
    }
}

/// 空 value 插入.
#[test]
fn leaf_empty_value_insert() {
    let mut page = leaf_new();
    for i in 0..50 {
        let key = format!("k_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), b"").unwrap();
    }
    assert_eq!(page_key_count(&page), 50);

    for i in 0..50 {
        let key = format!("k_{i:04}");
        let got = leaf_get(&page, key.as_bytes()).unwrap();
        assert!(got.is_empty(), "value at {i} should be empty, got {got:?}");
    }
}
