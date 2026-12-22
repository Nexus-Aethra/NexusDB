use super::*;

#[test]
fn split_divides_items_between_two_pages() {
    let mut left = leaf_new();
    for i in 0..20 {
        let key = format!("k_{i:04}");
        leaf_insert(&mut left, key.as_bytes(), b"v").unwrap();
    }
    assert_eq!(page_key_count(&left), 20);

    let mut right = leaf_new();
    let split_key = leaf_split(&mut left, &mut right).unwrap();

    // 核心不变量: left + right = 20 keys, 且两侧都非空
    let left_count = page_key_count(&left) as usize;
    let right_count = page_key_count(&right) as usize;
    assert_eq!(left_count + right_count, 20);
    assert!(left_count > 0 && right_count > 0);

    // split_key 正确划分: left 的所有 key < split_key, right 的所有 key >= split_key
    // 验证 split_key 在 right 中能找到, 在 left 中找不到
    assert!(leaf_get(&left, &split_key).is_none());
    assert!(leaf_get(&right, &split_key).is_some());

    // 验证所有原始 key 仍然可以在某一侧找到
    for i in 0..20 {
        let key = format!("k_{i:04}");
        let in_left = leaf_get(&left, key.as_bytes()).is_some();
        let in_right = leaf_get(&right, key.as_bytes()).is_some();
        assert!(in_left || in_right, "key {} not found in either page", key);
        assert!(!(in_left && in_right), "key {} found in both pages", key);
    }
}

#[test]
fn page_full_returns_error() {
    let mut page = leaf_new();
    let mut inserted = 0;
    // 试图插到满
    for i in 0..1000 {
        let key = format!("{:010}", i);
        match leaf_insert(
            &mut page,
            key.as_bytes(),
            b"very_long_value_payload_xxxxxxxxxxxxxxxxx",
        ) {
            Ok(()) => inserted += 1,
            Err(page::PageError::PageFull) => break,
            Err(e) => panic!("unexpected error: {e:?}"),
        }
    }
    assert!(inserted > 0, "should insert at least one");
    println!("inserted {inserted} items before page full");
}
