use super::*;

/// 拒绝空 key 插入 (哨兵专用).
#[test]
fn leaf_reject_empty_key() {
    let mut page = leaf_new();
    let result = leaf_insert(&mut page, b"", b"v");
    assert!(result.is_err(), "empty key should be rejected");
}

/// 拒绝重复 key (覆盖未实现).
#[test]
fn leaf_reject_duplicate_key() {
    let mut page = leaf_new();
    leaf_insert(&mut page, b"foo", b"1").unwrap();
    let result = leaf_insert(&mut page, b"foo", b"2");
    assert!(result.is_err(), "duplicate key should be rejected");
    // 验证值没被覆盖
    assert_eq!(leaf_get(&page, b"foo").unwrap(), b"1");
}

/// 删除不存在的 key 返回 false, 不改变 page 状态.
#[test]
fn leaf_delete_nonexistent_idempotent() {
    let mut page = leaf_new();
    leaf_insert(&mut page, b"a", b"1").unwrap();
    leaf_insert(&mut page, b"c", b"3").unwrap();

    let d1 = leaf_delete(&mut page, b"b").unwrap();
    assert!(!d1, "delete non-existent should return false");
    assert_eq!(page_key_count(&page), 2);

    // 再删一次仍然 false
    let d2 = leaf_delete(&mut page, b"b").unwrap();
    assert!(!d2);

    // 已有 keys 仍能查到
    assert_eq!(leaf_get(&page, b"a").unwrap(), b"1");
    assert_eq!(leaf_get(&page, b"c").unwrap(), b"3");
}

/// 单 key page 反复 insert / delete / reinsert, 验证哨兵 + 单 item 状态.
#[test]
fn leaf_single_key_churn() {
    let mut page = leaf_new();
    for round in 0..100 {
        let key = format!("k_{round}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{round}").as_bytes()).unwrap();
        assert_eq!(page_key_count(&page), 1);
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v{round}").as_bytes()
        );
        let deleted = leaf_delete(&mut page, key.as_bytes()).unwrap();
        assert!(deleted);
        assert_eq!(page_key_count(&page), 0);
        assert!(leaf_get(&page, key.as_bytes()).is_none());
    }
}
