use super::*;

#[test]
fn leaf_checkpoint_integrity_under_many_splits() {
    let mut page = leaf_new();
    let n = 100; // 触发多次 checkpoint 分裂

    // Phase 1: 大量插入
    for i in 0..n {
        let key = format!("cp_test_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("d{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), n);

    // Phase 2: 检查 checkpoint header
    let (hdr, _) = read_checkpoint_header(&page);
    assert!(
        hdr.checkpoint_count >= 1,
        "should have at least 1 checkpoint"
    );

    // Phase 3: 全量查询, 确保二分查找正确
    for i in 0..n {
        let key = format!("cp_test_{i:04}");
        let expected = format!("d{i}");
        let got = leaf_get(&page, key.as_bytes()).unwrap();
        assert_eq!(
            got,
            expected.as_bytes(),
            "checkpoint integrity fail at key {i}"
        );
    }
}

#[test]
fn leaf_long_common_prefix_stress() {
    let mut page = leaf_new();
    let n = 80;

    // 所有 key 共享超长前缀 (强制前缀压缩发挥最大作用)
    for i in 0..n {
        let key = format!("company.department.team.member.user_{i:08}_profile");
        leaf_insert(&mut page, key.as_bytes(), format!("u{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), n);

    // 全量查询
    for i in 0..n {
        let key = format!("company.department.team.member.user_{i:08}_profile");
        let expected = format!("u{i}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            expected.as_bytes()
        );
    }
}

#[test]
fn leaf_split_twice_then_verify() {
    let mut page = leaf_new();

    // 插入 80 个 key
    let total = 80;
    for i in 0..total {
        let key = format!("multi_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), total);

    // 第一次 split
    let mut right1 = leaf_new();
    let _sk1 = leaf_split(&mut page, &mut right1).unwrap();
    let c1 = page_key_count(&page);
    let c2 = page_key_count(&right1);
    assert_eq!(c1 + c2, total);

    // 第二次 split (再分裂 right1)
    let mut right2 = leaf_new();
    let _sk2 = leaf_split(&mut right1, &mut right2).unwrap();
    let c2a = page_key_count(&right1);
    let c3 = page_key_count(&right2);
    assert_eq!(c2a + c3, c2);

    // 验证三片都能正确查询
    // page 存 0..c1
    for i in 0..c1 {
        let key = format!("multi_{i:04}");
        assert!(
            leaf_get(&page, key.as_bytes()).is_some(),
            "piece1 missing {i}"
        );
    }
    // right1 存 c1..c1+c2a
    for i in c1..c1 + c2a {
        let key = format!("multi_{i:04}");
        assert!(
            leaf_get(&right1, key.as_bytes()).is_some(),
            "piece2 missing {i}"
        );
    }
    // right2 存 c1+c2a..total
    for i in c1 + c2a..total {
        let key = format!("multi_{i:04}");
        assert!(
            leaf_get(&right2, key.as_bytes()).is_some(),
            "piece3 missing {i}"
        );
    }
}

#[test]
fn leaf_page_full_gradual() {
    let mut page = leaf_new();
    let mut inserted = 0;

    // 一直插到满, 验证 page_free_space 递减
    let mut prev_free = page_free_space(&page);
    for i in 0..2000 {
        let key = format!("fill_{i:08}");
        let val = format!("value_payload_{i:04}_padding");
        match leaf_insert(&mut page, key.as_bytes(), val.as_bytes()) {
            Ok(()) => {
                inserted += 1;
                let new_free = page_free_space(&page);
                assert!(new_free <= prev_free, "free space should not increase");
                prev_free = new_free;
            }
            Err(page::PageError::PageFull) => break,
            Err(e) => panic!("unexpected: {e:?}"),
        }
    }
    assert!(
        inserted > 50,
        "should insert a reasonable number before full"
    );
    println!("leaf_page_full_gradual: inserted {inserted} keys, free space = {prev_free}");
}
