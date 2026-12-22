use super::*;

/// 测试 5: 大量 insert/delete chaos 不会触发 page 损坏.
#[test]
fn leaf_chaos_with_steal_scenario() {
    use std::collections::HashSet;
    let mut page = leaf_new();
    let mut live: HashSet<String> = HashSet::new();

    // 初始插入 50 items
    for i in 0..50u32 {
        let key = format!("k_{:04}", i);
        leaf_insert(&mut page, key.as_bytes(), b"v").unwrap();
        live.insert(key);
    }

    // 删 cp[0] 中 keys 直到 cp[0] < MIN
    let initial_idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    let cp0_real = (initial_idx.segments[0].item_count - 1) as u32;
    for i in 0..cp0_real.saturating_sub(3) {
        let key = format!("k_{:04}", i);
        if leaf_delete(&mut page, key.as_bytes()).unwrap() {
            live.remove(&key);
        }
    }

    // 此时 cp[0] 应该 < MIN. 继续插入新 keys, 看是否触发 steal
    for i in 50..70u32 {
        let key = format!("k_{:04}", i);
        leaf_insert(&mut page, key.as_bytes(), b"v").unwrap();
        live.insert(key);
    }

    // 验证所有 live keys 都能读出
    for key in &live {
        let v = leaf_get(&page, key.as_bytes());
        assert_eq!(v, Some(b"v".to_vec()), "key {} should have value 'v'", key);
    }

    // 验证 PageIndex 一致
    assert_page_index_loadable(&page, ItemKind::Leaf);
}

/// 测试 6: internal page 同样支持 steal.
#[test]
fn internal_steal_basic() {
    let mut page = internal_new();

    // 第一次插入: page 是空的, 需要 first_child. 用 vpid as first_child.
    page_set_vpid(&mut page, 999);

    // 插 50 separators
    for (next_vpid, i) in (1000_u64..).zip(0..50u32) {
        let key = format!("k_{:04}", i);
        internal_insert(&mut page, key.as_bytes(), next_vpid).unwrap();
    }

    let idx = PageIndex::load(&page, ItemKind::Internal).unwrap();
    eprintln!("[INTERNAL INITIAL] segs={}", idx.segments.len());
    for (i, s) in idx.segments.iter().enumerate() {
        eprintln!("  cp[{}] count={}", i, s.item_count);
    }

    // 删 cp[0] 中所有 keys (即前 32 个 separators)
    let cp0_count = idx.segments[0].item_count;
    let cp0_real = (cp0_count - 1) as u32; // 减去哨兵
    for i in 0..cp0_real {
        let key = format!("k_{:04}", i);
        let deleted = internal_delete(&mut page, key.as_bytes()).unwrap();
        assert!(deleted, "delete should succeed for k_{:04}", i);
    }

    // 验证 PageIndex 一致
    assert_page_index_loadable(&page, ItemKind::Internal);

    // 验证剩下 keys 都能定位到 child
    for i in cp0_real..50u32 {
        let key = format!("k_{:04}", i);
        let vpid = page::internal_child(&page, key.as_bytes());
        assert!(vpid.is_some(), "key k_{:04} should have a child", i);
    }
}

/// 辅助: 验证 PageError 类型.
#[allow(dead_code)]
fn _error_type_check(e: PageError) -> String {
    format!("{:?}", e)
}
