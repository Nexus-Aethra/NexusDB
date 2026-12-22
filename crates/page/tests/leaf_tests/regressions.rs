use super::*;

/// ⭐ 回归: leaf_update 更新「段首 item」时必须保持 shared=0 自包含不变量.
///
/// Bug (2026-07-26, memtier 发现): target 是段首时段内扫描第一个就命中,
/// prev_ptr 被初始化为 target 自身 → prev_key == key → 重编码 shared=len-1,
/// 破坏段首不变量, 后续 PageIndex::load 报
/// "segment head item must have shared=0, got shared=15".
/// memtier 的长公共前缀 key ("memtier-XXXXXXXX") + 覆盖写必现.
#[test]
fn update_segment_head_keeps_shared_zero() {
    use page::leaf_update;

    let mut page = leaf_new();
    // 长公共前缀 key (模拟 memtier-XXXXXXXX), 插入 60 个触发 pre_split 出多段
    for i in 0..60 {
        let key = format!("memtier-{i:08}");
        leaf_insert(
            &mut page,
            key.as_bytes(),
            b"v_initial_00000000000000000000000",
        )
        .unwrap();
    }
    let idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    assert!(
        idx.segments.len() >= 2,
        "need multiple segments, got {}",
        idx.segments.len()
    );

    // 逐个更新每个段的段首 key (不同长度 value 覆盖快/慢两条路径)
    let heads: Vec<Vec<u8>> = idx.segments[1..]
        .iter()
        .map(|s| s.first_full_key.clone())
        .collect();
    for (i, head) in heads.iter().enumerate() {
        // 慢路径 (长度变化)
        let new_val = format!("v_updated_{i}");
        assert!(leaf_update(&mut page, head, new_val.as_bytes()).unwrap());
        // 每次更新后 PageIndex 必须仍能加载 (段首 shared=0 不变量)
        PageIndex::load(&page, ItemKind::Leaf)
            .unwrap_or_else(|e| panic!("PageIndex::load after update {i}: {e}"));
        assert_eq!(
            leaf_get(&page, head).unwrap(),
            new_val.as_bytes(),
            "head {i} value mismatch"
        );
        // 快路径 (同长度覆盖)
        let same_len: Vec<u8> = new_val.bytes().rev().collect();
        assert!(leaf_update(&mut page, head, &same_len).unwrap());
        assert_eq!(leaf_get(&page, head).unwrap(), same_len.as_slice());
    }

    // 全量 key 仍可读 (无邻居损坏)
    for i in 0..60 {
        let key = format!("memtier-{i:08}");
        assert!(leaf_get(&page, key.as_bytes()).is_some(), "key {i} lost");
    }
}

/// ⭐ 审计 P2 (2026-10-17): `leaf_get_with` 曾用固定 1000 步迭代上限 —
/// 单段 item 数超 1000 时, 对**存在的 key** 也会返回 None (假 miss →
/// 静默丢数据). bulk split / 索引重建可产出这样的大段.
///
/// 造法: 顺序插 1200 个 key (物理连续), 再把 cp 数组合并成单段
/// (item_count = 1201, 含哨兵), 模拟大段页.
#[test]
fn leaf_get_with_scans_segment_larger_than_1000_items() {
    const N: usize = 1200;
    let mut page = leaf_new();
    for i in 0..N {
        let key = format!("k{i:05}");
        leaf_insert(&mut page, key.as_bytes(), b"v").expect("insert");
    }
    assert_eq!(page_key_count(&page), N as u16);

    // 合并成单段 (bulk split 大段形态): cp[0] 含哨兵 + 全部真实 item
    let idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    let total: u16 = idx.segments.iter().map(|s| s.item_count).sum();
    let merged = PageIndex {
        key_count: idx.key_count,
        segments: vec![page::Segment {
            first_item_off: PAGE_HEADER_SIZE as u16,
            item_count: total,
            first_full_key: Vec::new(),
        }],
    };
    merged.write_back(&mut page).unwrap();
    // 合并后索引自洽 (单段, item_count 含哨兵)
    let reloaded = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    assert_eq!(reloaded.segments.len(), 1);
    assert_eq!(reloaded.segments[0].item_count, total);

    // 跨过旧 1000 步上限的 key 必须命中 (旧实现从 k01000 起全部假 miss)
    for i in [0usize, 1, 500, 999, 1000, 1001, N - 2, N - 1] {
        let key = format!("k{i:05}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).as_deref(),
            Some(b"v".as_slice()),
            "key {key} 应命中 (单段 {total} item, 超过旧 1000 步上限)"
        );
    }
    // 不存在的 key 仍返回 None (不会死循环 / 误命中后续段)
    assert!(leaf_get(&page, b"zzzzz").is_none());
    assert!(leaf_get(&page, b"").is_none(), "空 key 保留给哨兵");
    // 段内 scan 同样覆盖全段
    let mut scanned = 0usize;
    let flow = leaf_scan_from(&page, b"k01000", &mut |_k, _v| {
        scanned += 1;
        core::ops::ControlFlow::<()>::Continue(())
    });
    assert!(
        matches!(flow, core::ops::ControlFlow::Continue(())),
        "扫描应自然扫尽本页"
    );
    assert_eq!(scanned, N - 1000, "scan_from 应覆盖 k01000..k01199");
}
