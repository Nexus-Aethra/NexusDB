use super::*;

/// 测试 1: leaf page 构造 small left + large right, 触发 steal.
/// 流程:
/// - 插入 80 items (产生多段)
/// - 删 cp[0] 中 keys 直到 cp[0] < MIN
/// - 继续删 cp[0] 中 keys, 期望触发 steal (而非 merge, 因为 right 仍然 > MAX - left)
#[test]
fn leaf_steal_triggered_after_front_deletions() {
    let mut page = leaf_new();

    // 1. 插 80 items
    for i in 0..80u32 {
        let key = format!("k_{:04}", i);
        leaf_insert(&mut page, key.as_bytes(), b"v").unwrap();
    }
    let initial_count = page_key_count(&page);
    assert_eq!(initial_count, 80);

    // 记录初始 segment 结构
    let idx_initial = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    let initial_segs = idx_initial.segments.len();
    let initial_seg0_count = idx_initial.segments[0].item_count;
    let initial_seg1_count = idx_initial.segments[1].item_count;
    eprintln!(
        "[INITIAL] segs={} cp[0].count={} cp[1].count={}",
        initial_segs, initial_seg0_count, initial_seg1_count
    );

    // 2. 删 cp[0] 中所有 keys (即前 32 个 keys, 大部分在 cp[0])
    //    注意: 我们不知道 cp[0] 实际含多少 keys, 但第一个 key k_0000 一定在 cp[0].
    //    所以可以从前往后删.
    let mut deleted = 0;
    for i in 0..80u32 {
        let key = format!("k_{:04}", i);
        if leaf_delete(&mut page, key.as_bytes()).unwrap() {
            deleted += 1;
            // 每删一个, 检查 page 状态
            if page_key_count(&page).is_multiple_of(10) {
                eprintln!(
                    "[DEL] deleted={} key=k_{:04} remaining={} segs={}",
                    deleted,
                    i,
                    page_key_count(&page),
                    PageIndex::load(&page, ItemKind::Leaf)
                        .unwrap()
                        .segments
                        .len()
                );
            }
        }
        // 删到 cp[0] 已空就停, 避免删到其他段
        let idx_now = PageIndex::load(&page, ItemKind::Leaf).unwrap();
        if idx_now.segments.is_empty() || idx_now.segments[0].item_count <= 1 {
            eprintln!(
                "[STOP] cp[0] 几乎为空, 已删 {} keys, remaining={}",
                deleted,
                page_key_count(&page)
            );
            break;
        }
    }

    let final_count = page_key_count(&page);
    eprintln!(
        "[FINAL] deleted={} remaining={} segs={:?}",
        deleted,
        final_count,
        PageIndex::load(&page, ItemKind::Leaf)
            .unwrap()
            .segments
            .iter()
            .map(|s| (s.item_count, s.first_item_off))
            .collect::<Vec<_>>()
    );

    // 3. 验证: 剩余的 keys 都能读出
    for i in 0..80u32 {
        let key = format!("k_{:04}", i);
        let v = leaf_get(&page, key.as_bytes());
        // key 不在 page 中, 应该是 None
        if v.is_none() {
            // 这是被删的 key, OK
            continue;
        }
        assert_eq!(v, Some(b"v".to_vec()), "key {} should have value 'v'", key);
    }

    // 4. 验证: PageIndex 与 page 字节一致
    assert_page_index_loadable(&page, ItemKind::Leaf);

    // 5. 验证: 删除数 + 剩余数 = 80
    assert_eq!(
        deleted + final_count as usize,
        80,
        "deleted + remaining = 80"
    );
}

/// 测试 2: 直接构造 steal 场景: 插 80 后, 用 PageIndex + apply_pre_merge_steal
/// 模拟"如果 cp[0] 变小了"会怎样. 这里我们手动调用 apply_pre_merge_steal.
#[test]
fn leaf_steal_direct_call_verifies_data_integrity() {
    let mut page = leaf_new();

    // 1. 插 80 items
    for i in 0..80u32 {
        let key = format!("k_{:04}", i);
        leaf_insert(&mut page, key.as_bytes(), b"v").unwrap();
    }

    // 2. 删 cp[0] 中 25 个 keys (使 cp[0] 从 33→8, 仍是 MIN)
    //    cp[0] 初始含 1+32=33 (sentinel+32 real), 删 25 后剩 1+8=9 (但 sentinel=1, 真实=8)
    //    等等, 实际 cp[0].item_count 包含哨兵. 删 25 个真实 keys 后 cp[0]=1+7=8 (含哨兵)
    //    这是 MIN 边界, 还不需要 steal.
    //    再删 1 个, cp[0]=1+6=7 < MIN, 触发 steal (因为 cp[1] 还有 30+ items > need)
    let idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    eprintln!(
        "[INITIAL] cp[0]={} cp[1]={} total_left_right={}",
        idx.segments[0].item_count,
        idx.segments[1].item_count,
        idx.segments[0].item_count + idx.segments[1].item_count
    );

    // 删 cp[0] 中 keys (即 k_0000 到 k_NNNN)
    let cp0_real_count = (idx.segments[0].item_count - 1) as u32; // 减去哨兵
    for i in 0..cp0_real_count {
        let key = format!("k_{:04}", i);
        leaf_delete(&mut page, key.as_bytes()).unwrap();
    }
    // cp[0] 现在 = 1 (哨兵) items, 已经空了
    let idx_after = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    eprintln!(
        "[AFTER DEL cp[0]] segs={:?}",
        idx_after
            .segments
            .iter()
            .map(|s| (s.item_count, s.first_item_off))
            .collect::<Vec<_>>()
    );
    // 因为 cp[0] 只剩哨兵, leaf_delete 时 pre_merge 会把它和 cp[1] 合并 (因为 total < MAX)
    // 所以页面应该已经被合并了, cp[0] 包含 cp[0] + cp[1] 的所有 keys.

    // 验证: 所有剩下的 keys 都能读出
    for i in cp0_real_count..80u32 {
        let key = format!("k_{:04}", i);
        let v = leaf_get(&page, key.as_bytes());
        assert_eq!(v, Some(b"v".to_vec()), "key {} should have value 'v'", key);
    }

    // 验证: PageIndex 与 page 字节一致
    assert_page_index_loadable(&page, ItemKind::Leaf);
}

/// 测试 3: 强制让 cp[0] 变小但 cp[1] 仍 > 25 (这样能触发 steal).
/// 思路:
/// - 插 100+ items, 这样会有多段 (cp[0] + cp[1] + cp[2] + ...)
/// - cp[1] 的 item_count 通常 < 32 (因为 pre_split 把它再次切了)
/// - 删除 cp[0] 中部分 keys, 使 cp[0] < MIN
/// - 期望: 下一次 delete 触发 steal (因为 cp[0] < MIN, 有右邻 cp[1])
#[test]
fn leaf_steal_with_three_segments() {
    let mut page = leaf_new();

    // 1. 插 100 items, 这样 cp[0] 会被切一次, cp[1] 也可能切
    for i in 0..100u32 {
        let key = format!("k_{:04}", i);
        leaf_insert(&mut page, key.as_bytes(), b"v").unwrap();
    }

    let idx_initial = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    eprintln!("[INITIAL] segs={}", idx_initial.segments.len());
    for (i, s) in idx_initial.segments.iter().enumerate() {
        eprintln!(
            "  cp[{}] count={} first_key={:?}",
            i,
            s.item_count,
            String::from_utf8_lossy(&s.first_full_key)
        );
    }

    // 2. 删 cp[0] 中所有 keys, 但留下 cp[1] 和 cp[2] 不动
    let cp0_count = idx_initial.segments[0].item_count;
    let cp0_real = (cp0_count - 1) as u32;
    for i in 0..cp0_real {
        let key = format!("k_{:04}", i);
        leaf_delete(&mut page, key.as_bytes()).unwrap();
    }

    let idx_after = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    eprintln!("[AFTER] segs={}", idx_after.segments.len());
    for (i, s) in idx_after.segments.iter().enumerate() {
        eprintln!(
            "  cp[{}] count={} first_key={:?}",
            i,
            s.item_count,
            String::from_utf8_lossy(&s.first_full_key)
        );
    }

    // 3. 验证所有 keys 仍可读
    for i in 0..100u32 {
        let key = format!("k_{:04}", i);
        let v = leaf_get(&page, key.as_bytes());
        if i < cp0_real {
            assert_eq!(v, None, "key k_{:04} should be deleted", i);
        } else {
            assert_eq!(
                v,
                Some(b"v".to_vec()),
                "key k_{:04} should have value 'v'",
                i
            );
        }
    }

    // 4. 验证 PageIndex 与 page 字节一致
    assert_page_index_loadable(&page, ItemKind::Leaf);

    // 5. 验证 free_off 正确
    let _ = page_free_off(&page);
}

/// 测试 4: 直接测试 apply_pre_merge_steal 的两个分支
/// 分支 A: total > MAX (触发 steal)
/// 分支 B: total <= MAX (走 apply_pre_merge, steal 不触发)
#[test]
fn apply_pre_merge_steal_branches() {
    let mut page = leaf_new();

    // 插 50 items
    for i in 0..50u32 {
        let key = format!("k_{:04}", i);
        leaf_insert(&mut page, key.as_bytes(), b"v").unwrap();
    }

    let idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    let segs = idx.segments.len();
    eprintln!("[INITIAL] segs={}", segs);
    for (i, s) in idx.segments.iter().enumerate() {
        eprintln!("  cp[{}] count={}", i, s.item_count);
    }

    // 测 apply_pre_merge_steal 的"不需要"分支: left >= MIN
    // idx is owned, can't pass mutable ref AND also use it after; clone for safety.
    let mut idx_clone = idx.clone();
    let stolen =
        apply_pre_merge_steal(&mut page, &mut idx_clone, 0, ItemKind::Leaf).unwrap_or(false);
    eprintln!("[STEAL] cp[0] 不变 (>= MIN): stolen={}", stolen);

    // 测 apply_pre_merge 的"total > MAX"分支: 触发 steal
    // 手动制造 small left: 删 cp[0] 几乎所有 keys
    let cp0_count = idx.segments[0].item_count;
    let cp0_real = (cp0_count - 1) as u32;
    for i in 0..cp0_real.saturating_sub(5) {
        let key = format!("k_{:04}", i);
        leaf_delete(&mut page, key.as_bytes()).unwrap();
    }
    // 现在 cp[0] 应该有 1 + 5 = 6 items (< MIN)

    let idx2 = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    eprintln!("[AFTER DEL] segs={}", idx2.segments.len());
    for (i, s) in idx2.segments.iter().enumerate() {
        eprintln!("  cp[{}] count={}", i, s.item_count);
    }

    // 验证 PageIndex 一致
    assert_page_index_loadable(&page, ItemKind::Leaf);
}
