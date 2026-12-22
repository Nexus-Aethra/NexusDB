use super::*;

#[test]
fn empty_page_has_no_keys() {
    let page = leaf_new();
    assert_eq!(page_key_count(&page), 0);
    assert_eq!(page_type(&page), PageType::Leaf);
    assert!(leaf_get(&page, b"any").is_none());
    assert!(page_free_space(&page) > 0);
}

#[test]
fn insert_and_get_single_key() {
    let mut page = leaf_new();
    leaf_insert(&mut page, b"hello", b"world").unwrap();
    assert_eq!(page_key_count(&page), 1);

    let v = leaf_get(&page, b"hello").expect("key should exist");
    assert_eq!(v, b"world");
}

#[test]
fn get_nonexistent_returns_none() {
    let mut page = leaf_new();
    leaf_insert(&mut page, b"alpha", b"a").unwrap();
    leaf_insert(&mut page, b"bravo", b"b").unwrap();
    leaf_insert(&mut page, b"charlie", b"c").unwrap();
    assert!(leaf_get(&page, b"delta").is_none());
}

#[test]
fn update_with_returns_old_value_and_preserves_absent_key() {
    let mut page = leaf_new();
    leaf_insert(&mut page, b"alpha", b"before").unwrap();

    let old = leaf_update_with(&mut page, b"alpha", b"after", |value| value.to_vec()).unwrap();
    assert_eq!(old, Some(b"before".to_vec()));
    assert_eq!(leaf_get(&page, b"alpha"), Some(b"after".to_vec()));

    let absent = leaf_update_with(&mut page, b"missing", b"value", |value| value.to_vec()).unwrap();
    assert_eq!(absent, None);
    assert!(leaf_get(&page, b"missing").is_none());
}

#[test]
fn page_index_locates_last_eligible_segment_with_binary_search() {
    let index = PageIndex {
        key_count: 0,
        segments: vec![
            page::Segment {
                first_item_off: 0,
                item_count: 1,
                first_full_key: vec![],
            },
            page::Segment {
                first_item_off: 1,
                item_count: 1,
                first_full_key: b"cat".to_vec(),
            },
            page::Segment {
                first_item_off: 2,
                item_count: 1,
                first_full_key: b"mango".to_vec(),
            },
            page::Segment {
                first_item_off: 3,
                item_count: 1,
                first_full_key: b"zoo".to_vec(),
            },
        ],
    };
    assert_eq!(index.locate_segment(b"ant"), 0);
    assert_eq!(index.locate_segment(b"cat"), 1);
    assert_eq!(index.locate_segment(b"moon"), 2);
    assert_eq!(index.locate_segment(b"zoo"), 3);
    assert_eq!(index.locate_segment(b"zzzz"), 3);
}

#[test]
fn many_keys_insert_get() {
    let mut page = leaf_new();
    let n = 100;
    for i in 0..n {
        let key = format!("key_{i:04}");
        let val = format!("value_{i}");
        leaf_insert(&mut page, key.as_bytes(), val.as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), n);

    // 全部能查到
    for i in 0..n {
        let key = format!("key_{i:04}");
        let expected = format!("value_{i}");
        let got = leaf_get(&page, key.as_bytes()).unwrap();
        assert_eq!(got, expected.as_bytes());
    }
}

#[test]
fn delete_existing_key() {
    let mut page = leaf_new();
    leaf_insert(&mut page, b"a", b"1").unwrap();
    leaf_insert(&mut page, b"b", b"2").unwrap();
    leaf_insert(&mut page, b"c", b"3").unwrap();

    let deleted = leaf_delete(&mut page, b"b").unwrap();
    assert!(deleted);
    assert_eq!(page_key_count(&page), 2);
    assert!(leaf_get(&page, b"b").is_none());
    assert_eq!(leaf_get(&page, b"a").unwrap(), b"1");
    assert_eq!(leaf_get(&page, b"c").unwrap(), b"3");
}

#[test]
fn delete_nonexistent_returns_false() {
    let mut page = leaf_new();
    leaf_insert(&mut page, b"x", b"1").unwrap();
    let deleted = leaf_delete(&mut page, b"y").unwrap();
    assert!(!deleted);
    assert_eq!(page_key_count(&page), 1);
}

#[test]
fn prefix_compression_works() {
    let mut page = leaf_new();
    // 长公共前缀 keys
    let keys: Vec<Vec<u8>> = vec![
        b"user_profile_alice".to_vec(),
        b"user_profile_bob".to_vec(),
        b"user_profile_carol".to_vec(),
        b"user_profile_dave".to_vec(),
    ];
    for (i, k) in keys.iter().enumerate() {
        leaf_insert(&mut page, k, format!("data{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 4);

    // 全部能查到
    for (i, k) in keys.iter().enumerate() {
        let v = leaf_get(&page, k).unwrap();
        assert_eq!(v, format!("data{i}").as_bytes());
    }
}
