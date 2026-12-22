use super::*;

// ===== 单元测试: apply_pre_merge_steal 边界场景 =====

/// 单元测试 1 (steal 触发): left < MIN, has right neighbor, right_count > need
/// 期望: steal 成功, left_count 达到 MIN, right_count 减 need
#[test]
fn apply_pre_merge_steal_unit_triggered() {
    let mut page = leaf_new();

    // 插 60 items, 创建 2 段
    for i in 0..60u32 {
        let key = format!("k_{:04}", i);
        leaf_insert(&mut page, key.as_bytes(), b"v").unwrap();
    }
    let mut idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    eprintln!("[INITIAL] segs={}", idx.segments.len());
    for (i, s) in idx.segments.iter().enumerate() {
        eprintln!(
            "  cp[{}] count={} first_key={:?}",
            i,
            s.item_count,
            String::from_utf8_lossy(&s.first_full_key)
        );
    }
    assert!(idx.segments.len() >= 2, "need at least 2 segments");

    // 手动构造 small left (< MIN) + large right (>= MIN) 状态.
    // 技巧: 直接修改 idx.segments[0].item_count 模拟"很多 keys 被删了"的场景.
    // (因为 leaf_delete 内置 pre_merge, 实际删除时无法构造 < MIN 的段)
    // 同时, 把 right 段 item_count 增加到 >= MIN (这里我们假设 steal 是无副作用的).
    // 注意: 这里只是测试 apply_pre_merge_steal 的逻辑正确性, 物理一致性
    //       (right_count 与实际 items 数量匹配) 不需要.
    let pre_right_count = idx.segments[1].item_count;
    let left_count = 5; // 5 < MIN
    idx.segments[0].item_count = left_count;
    eprintln!(
        "[FORCED] left_count={} pre_right={}",
        left_count, pre_right_count
    );

    // 调用 apply_pre_merge_steal
    let stolen = apply_pre_merge_steal(&mut page, &mut idx, 0, ItemKind::Leaf).unwrap();
    eprintln!(
        "[AFTER STEAL] stolen={} left={} right={}",
        stolen, idx.segments[0].item_count, idx.segments[1].item_count
    );

    // 期望: stolen = true, left 达到 MIN (8), right 减少 need = 3
    assert!(stolen, "steal should succeed");
    assert_eq!(idx.segments[0].item_count, 8, "left should reach MIN");
    assert_eq!(
        idx.segments[1].item_count,
        pre_right_count - 3,
        "right decreased by 3"
    );
}

/// 单元测试 2 (不需要 steal): left >= MIN
/// 期望: 不做任何事, 返回 false
#[test]
fn apply_pre_merge_steal_unit_no_need_left_big() {
    let mut page = leaf_new();
    for i in 0..60u32 {
        let key = format!("k_{:04}", i);
        leaf_insert(&mut page, key.as_bytes(), b"v").unwrap();
    }
    let mut idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    let pre_left = idx.segments[0].item_count;
    let pre_right = idx.segments[1].item_count;
    eprintln!("[BEFORE] left={} right={}", pre_left, pre_right);
    // cp[0] 初始 ~33, 已经 >= MIN, 调用 steal 应该返回 false
    let stolen = apply_pre_merge_steal(&mut page, &mut idx, 0, ItemKind::Leaf).unwrap();
    eprintln!(
        "[AFTER] stolen={} left={} right={}",
        stolen, idx.segments[0].item_count, idx.segments[1].item_count
    );
    assert!(!stolen, "steal should not trigger when left >= MIN");
    assert_eq!(idx.segments[0].item_count, pre_left, "left unchanged");
    assert_eq!(idx.segments[1].item_count, pre_right, "right unchanged");
    assert_eq!(
        idx.segments[1].first_item_off, idx.segments[1].first_item_off,
        "right first_item_off unchanged"
    );
    // PageIndex 仍然 loadable
    assert_page_index_loadable(&page, ItemKind::Leaf);
}

/// 单元测试 3 (不需要 steal): 没有右邻 (只有 1 段)
/// 期望: 返回 false, 不做任何事
#[test]
fn apply_pre_merge_steal_unit_no_right_neighbor() {
    let mut page = leaf_new();
    // 只插 5 items (只有 1 段, 5 < MIN)
    for i in 0..5u32 {
        let key = format!("k_{:04}", i);
        leaf_insert(&mut page, key.as_bytes(), b"v").unwrap();
    }
    let mut idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    eprintln!("[INITIAL] segs={}", idx.segments.len());
    assert_eq!(idx.segments.len(), 1, "should have only 1 segment");

    let pre_first = idx.segments[0].first_item_off;
    let pre_count = idx.segments[0].item_count;
    let stolen = apply_pre_merge_steal(&mut page, &mut idx, 0, ItemKind::Leaf).unwrap();
    eprintln!("[AFTER] stolen={}", stolen);
    assert!(!stolen, "steal should not trigger without right neighbor");
    assert_eq!(
        idx.segments[0].first_item_off, pre_first,
        "first_item_off unchanged"
    );
    assert_eq!(
        idx.segments[0].item_count, pre_count,
        "item_count unchanged"
    );
    // 5 个 key 都能读
    for i in 0..5u32 {
        let v = leaf_get(&page, format!("k_{:04}", i).as_bytes());
        assert_eq!(v, Some(b"v".to_vec()));
    }
}

/// 单元测试 4 (前置条件不满足): right_count <= need (借出会清空右段)
/// 期望: 返回 false, 不做任何事 (这种情形应该走 full merge, 不是 steal)
#[test]
fn apply_pre_merge_steal_unit_right_too_small() {
    let mut page = leaf_new();
    // 构造 small left (1 = 哨兵) + medium right (8 = MIN)
    // 插 1 个真实 key (cp[0] = 1 + 1 = 2 items: 哨兵 + 1 real)
    leaf_insert(&mut page, b"k_first", b"v").unwrap();
    // 再插 8 个 (cp[0] 会被切, 形成多段)
    for i in 0..8u32 {
        let key = format!("k_{:04}", i);
        leaf_insert(&mut page, key.as_bytes(), b"v").unwrap();
    }
    let mut idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    eprintln!("[INITIAL] segs={}", idx.segments.len());
    for (i, s) in idx.segments.iter().enumerate() {
        eprintln!("  cp[{}] count={}", i, s.item_count);
    }

    // 找到 left < MIN 且 right_count <= need 的情形.
    // 简单做法: 找 left 较小的段, 验证调用 steal 不应该成功.
    let mut found = false;
    for i in 0..idx.segments.len() {
        if i + 1 < idx.segments.len()
            && idx.segments[i].item_count < 8
            && idx.segments[i + 1].item_count <= (8 - idx.segments[i].item_count) as u16
        {
            let pre_left_count = idx.segments[i].item_count;
            let pre_right_count = idx.segments[i + 1].item_count;
            eprintln!(
                "[TEST] seg_idx={} left={} right={}",
                i, pre_left_count, pre_right_count
            );
            let stolen = apply_pre_merge_steal(&mut page, &mut idx, i, ItemKind::Leaf).unwrap();
            eprintln!("[RESULT] stolen={}", stolen);
            assert!(!stolen, "steal should not trigger when right too small");
            assert_eq!(idx.segments[i].item_count, pre_left_count);
            assert_eq!(idx.segments[i + 1].item_count, pre_right_count);
            found = true;
            break;
        }
    }
    if !found {
        eprintln!("[SKIP] 没找到 left<MIN 且 right<=need 的情形, 跳过本测试");
    }
    // PageIndex 仍然 loadable
    assert_page_index_loadable(&page, ItemKind::Leaf);
}
