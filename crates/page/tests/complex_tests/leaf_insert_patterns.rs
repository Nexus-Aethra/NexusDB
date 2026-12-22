use super::*;

/// 反复在头部插入 (key 越来越小), 验证段分裂能正确处理.
#[test]
fn leaf_insert_at_head_repeatedly() {
    let mut page = leaf_new();

    // 第一次: 插 0..50
    for i in 0..50 {
        let key = format!("k_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 50);

    // 第二轮: 反复在头部插 (每次让最小 key 更小)
    // 先插 m_0000..m_0049 (< k_0000)
    for i in 0..50 {
        let key = format!("m_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("m{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 100);

    // 再插 l_0000..l_0049 (< m_0000)
    for i in 0..50 {
        let key = format!("l_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("l{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 150);

    // 继续插更小: a_*, 0_*
    for i in 0..50 {
        let key = format!("a_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("a{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 200);

    // 全量验证 (按 key 升序)
    // 期望顺序: a_0000..a_0049, k_0000..k_0049, l_0000..l_0049, m_0000..m_0049
    for i in 0..50 {
        let key = format!("a_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("a{i}").as_bytes()
        );
    }
    for i in 0..50 {
        let key = format!("k_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v{i}").as_bytes()
        );
    }
    for i in 0..50 {
        let key = format!("l_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("l{i}").as_bytes()
        );
    }
    for i in 0..50 {
        let key = format!("m_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("m{i}").as_bytes()
        );
    }
}

/// 在头部连续插入 1 个 char 的 key, 触发大量分裂.
#[test]
fn leaf_insert_single_char_keys_head() {
    let mut page = leaf_new();

    // 按字典序插入单字符 keys
    let chars: Vec<u8> = (b'a'..=b'z')
        .chain(b'A'..=b'Z')
        .chain(b'0'..=b'9')
        .collect();
    for &c in &chars {
        let key = [c];
        leaf_insert(&mut page, &key, &[c]).unwrap();
    }
    assert_eq!(page_key_count(&page), chars.len() as u16);

    // 全部能查到
    for &c in &chars {
        let key = [c];
        assert_eq!(leaf_get(&page, &key).unwrap(), vec![c]);
    }
}

/// 反复在中间插入 (单数索引), 验证段内插入位置正确.
#[test]
fn leaf_insert_in_middle_repeatedly() {
    let mut page = leaf_new();

    // 先插 0, 2, 4, 6, ..., 198 (偶数)
    for i in (0..200).step_by(2) {
        let key = format!("k_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 100);

    // 在每个偶数之间插奇数
    for i in (1..200).step_by(2) {
        let key = format!("k_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 200);

    // 全部能查到, 顺序正确
    for i in 0..200 {
        let key = format!("k_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v{i}").as_bytes()
        );
    }
}

/// 反复 insert + delete 同一个 key, 验证 page 状态可复用.
#[test]
fn leaf_insert_delete_same_key_reuse() {
    let mut page = leaf_new();
    for round in 0..100 {
        let key = format!("k_{round:04}");
        let val = format!("v_{round}_payload_data");
        leaf_insert(&mut page, key.as_bytes(), val.as_bytes()).unwrap();
        assert_eq!(page_key_count(&page), 1);
        assert_eq!(leaf_get(&page, key.as_bytes()).unwrap(), val.as_bytes());
        let deleted = leaf_delete(&mut page, key.as_bytes()).unwrap();
        assert!(deleted);
        assert_eq!(page_key_count(&page), 0);
        assert!(leaf_get(&page, key.as_bytes()).is_none());
    }
}

/// 删除后立即重新插入相同 key 但不同 value, 验证覆盖行为.
#[test]
fn leaf_delete_then_reinsert_different_value() {
    let mut page = leaf_new();
    for i in 0..50 {
        let key = format!("k_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v1_{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 50);

    // 删一半
    for i in (0..50).step_by(2) {
        let key = format!("k_{i:04}");
        leaf_delete(&mut page, key.as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 25);

    // 重新插入相同 key, 不同 value
    for i in (0..50).step_by(2) {
        let key = format!("k_{i:04}");
        let result = leaf_insert(&mut page, key.as_bytes(), format!("v2_{i}").as_bytes());
        // 当前设计: 应该成功 (因为之前的 key 已删除)
        assert!(result.is_ok(), "reinsert at {i} should succeed: {result:?}");
    }
    assert_eq!(page_key_count(&page), 50);

    // 验证 value 是新值
    for i in (0..50).step_by(2) {
        let key = format!("k_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v2_{i}").as_bytes()
        );
    }
    for i in (1..50).step_by(2) {
        let key = format!("k_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v1_{i}").as_bytes()
        );
    }
}
