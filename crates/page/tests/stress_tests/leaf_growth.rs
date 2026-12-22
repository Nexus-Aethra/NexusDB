use super::*;

#[test]
fn leaf_mass_insert_then_query_all() {
    let mut page = leaf_new();
    let n = 80;

    // Phase 1: 批量插入
    for i in 0..n {
        let key = format!("user_profile_{i:04}");
        let val = format!("data_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), val.as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), n);

    // Phase 2: 全量查询, 验证都能查到
    for i in 0..n {
        let key = format!("user_profile_{i:04}");
        let expected = format!("data_{i:04}");
        let got = leaf_get(&page, key.as_bytes()).unwrap();
        assert_eq!(got, expected.as_bytes(), "key {i} mismatch");
    }
}

#[test]
fn leaf_incremental_insert_and_verify() {
    let mut page = leaf_new();

    // Phase 1: 初始 80 个
    for i in 0..80 {
        let key = format!("k_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 80);

    // 验证初始 80
    for i in 0..80 {
        let key = format!("k_{i:04}");
        assert!(leaf_get(&page, key.as_bytes()).is_some());
    }

    // Phase 2: 再插入 80 个
    for i in 80..160 {
        let key = format!("k_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 160);

    // Phase 3: 验证全部 160 个 (包括旧 + 新)
    for i in 0..160 {
        let key = format!("k_{i:04}");
        let expected = format!("v{i}");
        let got = leaf_get(&page, key.as_bytes()).unwrap();
        assert_eq!(got, expected.as_bytes(), "after incremental, key {i} wrong");
    }
}

#[test]
fn leaf_split_then_incremental_insert_and_query() {
    let mut left = leaf_new();

    // Phase 1: 插入足够多 key 直到可以 split
    let n = 60;
    for i in 0..n {
        let key = format!("item_{i:05}");
        leaf_insert(&mut left, key.as_bytes(), format!("val{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&left), n);

    // Phase 2: split
    let mut right = leaf_new();
    let _sk = leaf_split(&mut left, &mut right).unwrap();
    let left_count = page_key_count(&left);
    let right_count = page_key_count(&right);
    assert_eq!(left_count + right_count, n);

    // 验证 split 后左右都能正确查询
    for i in 0..left_count {
        let key = format!("item_{i:05}");
        assert!(
            leaf_get(&left, key.as_bytes()).is_some(),
            "left missing key {i}"
        );
    }
    for i in left_count..n {
        let key = format!("item_{i:05}");
        assert!(
            leaf_get(&right, key.as_bytes()).is_some(),
            "right missing key {i}"
        );
    }

    // Phase 3: split 后增量插入到 right
    let extra = 30;
    for i in n..n + extra {
        let key = format!("item_{i:05}");
        leaf_insert(&mut right, key.as_bytes(), format!("val{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&right), right_count + extra);

    // Phase 4: 验证 right 上所有 key (旧 + 新)
    for i in left_count..n + extra {
        let key = format!("item_{i:05}");
        let expected = format!("val{i}");
        let got = leaf_get(&right, key.as_bytes()).unwrap();
        assert_eq!(
            got,
            expected.as_bytes(),
            "right after incremental, key {i} wrong"
        );
    }

    // Phase 5: 验证 left 上的 key 没受影响
    for i in 0..left_count {
        let key = format!("item_{i:05}");
        let expected = format!("val{i}");
        let got = leaf_get(&left, key.as_bytes()).unwrap();
        assert_eq!(
            got,
            expected.as_bytes(),
            "left corrupted after right insert, key {i} wrong"
        );
    }
}

#[test]
fn leaf_delete_interleaved_with_insert_and_query() {
    let mut page = leaf_new();

    // Phase 1: 批量插入 80 个
    for i in 0..80 {
        let key = format!("del_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("val{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 80);

    // Phase 2: 删除所有偶数 key
    for i in (0..80).step_by(2) {
        let key = format!("del_{i:04}");
        let deleted = leaf_delete(&mut page, key.as_bytes()).unwrap();
        if !deleted {
            eprintln!(
                "delete failed at i={i} key={key:?} key_count={}",
                page_key_count(&page)
            );
        }
        assert!(deleted, "delete failed at i={i}");
    }
    assert_eq!(page_key_count(&page), 40);

    // Phase 3: 验证偶数 key 已删, 奇数 key 仍在
    for i in 0..80 {
        let key = format!("del_{i:04}");
        if i % 2 == 0 {
            assert!(
                leaf_get(&page, key.as_bytes()).is_none(),
                "key {i} should be deleted"
            );
        } else {
            let expected = format!("val{i}");
            assert_eq!(
                leaf_get(&page, key.as_bytes()).unwrap(),
                expected.as_bytes()
            );
        }
    }

    // Phase 4: 增量插入新 key
    for i in 80..120 {
        let key = format!("del_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("val{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 80);

    // Phase 5: 验证最终状态
    for i in 0..120 {
        let key = format!("del_{i:04}");
        if i < 80 && i % 2 == 0 {
            assert!(leaf_get(&page, key.as_bytes()).is_none());
        } else {
            let expected = format!("val{i}");
            assert_eq!(
                leaf_get(&page, key.as_bytes()).unwrap(),
                expected.as_bytes()
            );
        }
    }
}
