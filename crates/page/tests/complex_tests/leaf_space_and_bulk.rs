use super::*;

/// 多次 insert 后 free_off 单调增加, delete 后 free_off 减小.
#[test]
fn leaf_free_off_monotonic() {
    let mut page = leaf_new();
    let mut prev_free = page_free_off(&page);

    for i in 0..50 {
        let key = format!("f_{i:04}");
        let val = format!("v{i}");
        leaf_insert(&mut page, key.as_bytes(), val.as_bytes()).unwrap();
        let new_free = page_free_off(&page);
        assert!(
            new_free >= prev_free,
            "free_off should not decrease on insert"
        );
        prev_free = new_free;
    }

    // 删一些, free_off 应该减小
    for i in (0..50).step_by(2) {
        let key = format!("f_{i:04}");
        leaf_delete(&mut page, key.as_bytes()).unwrap();
    }
    let new_free = page_free_off(&page);
    assert!(
        new_free < prev_free,
        "free_off should decrease after delete"
    );
}

/// free_space 持续减少, 不会变负.
#[test]
fn leaf_free_space_never_negative() {
    let mut page = leaf_new();
    for i in 0..100 {
        let key = format!("fs_{i:04}");
        let val = vec![b'x'; 50];
        if leaf_insert(&mut page, key.as_bytes(), &val).is_err() {
            break;
        }
        let fs = page_free_space(&page);
        // free_space 是 cp_start - free_off, 应 >= 0
        assert!(fs <= page.len(), "free_space should not exceed page size");
    }
}

/// 插 500 个然后立即验证 (触发多次段分裂).
#[test]
fn leaf_insert_500_verify_all() {
    let mut page = leaf_new();
    for i in 0..500 {
        let key = format!("big_{i:05}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i:05}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 500);

    let (hdr, _) = read_checkpoint_header(&page);
    assert!(
        hdr.checkpoint_count >= 10,
        "500 keys should have many segments"
    );

    // 全量验证
    for i in 0..500 {
        let key = format!("big_{i:05}");
        let got = leaf_get(&page, key.as_bytes()).unwrap();
        assert_eq!(got, format!("v{i:05}").as_bytes());
    }
}

/// 插 500 个, 删一半, 再插 500 个, 全量验证.
#[test]
fn leaf_500_delete_half_then_500_more() {
    let mut page = leaf_new();
    for i in 0..500 {
        let key = format!("x_{i:05}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 500);

    // 删一半
    for i in (0..500).step_by(2) {
        let key = format!("x_{i:05}");
        leaf_delete(&mut page, key.as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 250);

    // 再插 500 个
    for i in 500..1000 {
        let key = format!("x_{i:05}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 750);

    // 全量验证: 奇数(0..500) 仍存在 (偶数被删了), 500..1000 全部存在
    for i in (1..500).step_by(2) {
        let key = format!("x_{i:05}");
        let got = leaf_get(&page, key.as_bytes());
        assert!(got.is_some(), "odd key {i} should still exist");
        assert_eq!(got.unwrap(), format!("v{i}").as_bytes());
    }
    // 偶数(0..500) 应不存在
    for i in (0..500).step_by(2) {
        let key = format!("x_{i:05}");
        assert!(
            leaf_get(&page, key.as_bytes()).is_none(),
            "even key {i} should be deleted"
        );
    }
    for i in 500..1000 {
        let key = format!("x_{i:05}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v{i}").as_bytes()
        );
    }
}

/// 模拟 B+Tree 叶子层: split 多页, 每页插删, 验证全局一致性.
#[test]
fn leaf_bptree_layer_simulation() {
    use std::collections::BTreeMap;

    let mut pages: Vec<[u8; page::PAGE_SIZE]> = vec![leaf_new()];
    let mut truth: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

    // Phase 1: 插 200 个, 在第一页满了之后自动 split (简化: 我们手动 split)
    for i in 0..200 {
        let key = format!("k_{i:05}");
        let val = format!("v{i}");
        // 找到合适的 page (按 key 范围)
        // 简化: 总是插最后一页
        let last = pages.len() - 1;
        match leaf_insert(&mut pages[last], key.as_bytes(), val.as_bytes()) {
            Ok(()) => {
                truth.insert(key.into_bytes(), val.into_bytes());
            }
            Err(_) => {
                // 满了, split
                let mut new_page = leaf_new();
                let _ = leaf_split(&mut pages[last], &mut new_page).unwrap();
                pages.push(new_page);
                // 重试 insert
                let key_bytes = format!("k_{i:05}");
                let val_bytes = format!("v{i}");
                leaf_insert(
                    &mut pages[last + 1],
                    key_bytes.as_bytes(),
                    val_bytes.as_bytes(),
                )
                .unwrap();
                truth.insert(key_bytes.into_bytes(), val_bytes.into_bytes());
            }
        }
    }

    // 全局验证: 每个 key 都能在某一页找到
    for (k, v) in &truth {
        let mut found = false;
        for p in &pages {
            if let Some(got) = leaf_get(p, k) {
                assert_eq!(&got, v, "value mismatch for key {:?}", k);
                found = true;
                break;
            }
        }
        assert!(found, "key {:?} not found in any page", k);
    }

    // 总 key_count 应等于 truth 大小
    let total: u16 = pages.iter().map(|p| page_key_count(p)).sum();
    assert_eq!(total as usize, truth.len());
}

/// 删到只剩 0 个 key, 再从 0 开始插, 验证 init_sentinel 路径.
#[test]
fn leaf_delete_all_then_insert_fresh() {
    let mut page = leaf_new();
    for i in 0..30 {
        let key = format!("a_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    // 全部删
    for i in 0..30 {
        let key = format!("a_{i:04}");
        leaf_delete(&mut page, key.as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 0);

    // 重新插
    for i in 0..30 {
        let key = format!("b_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 30);
    for i in 0..30 {
        let key = format!("b_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v{i}").as_bytes()
        );
    }
}
