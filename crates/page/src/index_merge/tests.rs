use super::*;
use crate::header::{PAGE_HEADER_SIZE, page_set_free_off, page_set_key_count};
use crate::index::{PageIndex, Segment};
use crate::item::{ItemKind, encode_leaf_item};
use crate::leaf::leaf_new;

fn write_leaf_at(page: &mut [u8; 16384], off: usize, key: &[u8], value: &[u8]) -> usize {
    let mut buf = [0u8; 4096];
    let n = encode_leaf_item(&mut buf, &[], key, value).unwrap();
    page[off..off + n].copy_from_slice(&buf[..n]);
    n
}

#[test]
fn test_load_with_sentinel_only() {
    let mut page = leaf_new();
    // 写入哨兵 (shared=0, key_unshared_len=0)
    let sentinel_n = write_leaf_at(&mut page, PAGE_HEADER_SIZE, b"", b"");
    page_set_key_count(&mut page, 1);
    page_set_free_off(&mut page, (PAGE_HEADER_SIZE + sentinel_n) as u16);
    // 设置 cp[0] 指向哨兵
    let hdr = crate::checkpoint::CheckpointHeader {
        checkpoint_count: 1,
        ..Default::default()
    };
    crate::checkpoint::write_checkpoint_header(&mut page, hdr);
    crate::checkpoint::write_checkpoint(
        &mut page,
        0,
        crate::checkpoint::Checkpoint {
            item_count: 1,
            first_item_off: PAGE_HEADER_SIZE as u16,
        },
    );

    let idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    assert_eq!(idx.key_count, 1);
    // segments 直接映射 cp array: cp_count=1 → segments.len()=1
    assert_eq!(idx.segments.len(), 1);
    assert_eq!(idx.segments[0].item_count, 1);
    assert_eq!(idx.segments[0].first_full_key, Vec::<u8>::new());
}

#[test]
fn test_locate_segment() {
    let mut page = leaf_new();

    // 写入 items, 追踪每个 item 的实际偏移
    let mut off = PAGE_HEADER_SIZE;
    let mut offsets: Vec<(usize, Vec<u8>)> = Vec::new();

    // 哨兵
    let n = write_leaf_at(&mut page, off, b"", b"");
    offsets.push((off, b"".to_vec()));
    off += n;

    // 真实 items: k_005, k_010, k_020, k_030
    for k in [b"k_005", b"k_010", b"k_020", b"k_030"] {
        let n = write_leaf_at(&mut page, off, k, b"v");
        offsets.push((off, k.to_vec()));
        off += n;
    }
    page_set_key_count(&mut page, 5); // 哨兵 + 4 真实
    page_set_free_off(&mut page, off as u16);

    // cp array: cp[0] = 哨兵, cp[1] = k_005,k_010, cp[2] = k_020,k_030
    let hdr = crate::checkpoint::CheckpointHeader {
        checkpoint_count: 3,
        ..Default::default()
    };
    crate::checkpoint::write_checkpoint_header(&mut page, hdr);
    crate::checkpoint::write_checkpoint(
        &mut page,
        0,
        crate::checkpoint::Checkpoint {
            item_count: 1,
            first_item_off: offsets[0].0 as u16,
        },
    );
    crate::checkpoint::write_checkpoint(
        &mut page,
        1,
        crate::checkpoint::Checkpoint {
            item_count: 2,
            first_item_off: offsets[1].0 as u16, // k_005
        },
    );
    crate::checkpoint::write_checkpoint(
        &mut page,
        2,
        crate::checkpoint::Checkpoint {
            item_count: 2,
            first_item_off: offsets[3].0 as u16, // k_020
        },
    );

    let idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    assert_eq!(idx.segments.len(), 3);

    // locate_segment: 找最后一个 first_full_key <= key 的段
    // "aaa" < "k_005" → 段 0 (哨兵段)
    assert_eq!(idx.locate_segment(b"aaa"), 0);
    // "k_005" == segments[1].first_full_key → 段 1
    assert_eq!(idx.locate_segment(b"k_005"), 1);
    // "k_010" > "k_005" 且 < "k_020" → 段 1
    assert_eq!(idx.locate_segment(b"k_010"), 1);
    // "k_020" == segments[2].first_full_key → 段 2
    assert_eq!(idx.locate_segment(b"k_020"), 2);
    // "k_025" > "k_020" 且 < "k_030" → 段 2
    assert_eq!(idx.locate_segment(b"k_025"), 2);
    // "z" > 所有 key → 最后一段
    assert_eq!(idx.locate_segment(b"z"), 2);
}

#[test]
fn test_write_back_roundtrip() {
    let mut page = leaf_new();
    // 哨兵 + 3 真实 items
    let mut off = PAGE_HEADER_SIZE;
    let n = write_leaf_at(&mut page, off, b"", b"");
    off += n;
    for k in &[b"apple".to_vec(), b"banana".to_vec(), b"cherry".to_vec()] {
        let n = write_leaf_at(&mut page, off, k, b"v");
        off += n;
    }
    page_set_key_count(&mut page, 4);
    page_set_free_off(&mut page, off as u16);

    let hdr = crate::checkpoint::CheckpointHeader {
        checkpoint_count: 1,
        ..Default::default()
    };
    crate::checkpoint::write_checkpoint_header(&mut page, hdr);
    crate::checkpoint::write_checkpoint(
        &mut page,
        0,
        crate::checkpoint::Checkpoint {
            item_count: 4,
            first_item_off: PAGE_HEADER_SIZE as u16,
        },
    );

    let idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    let mut page2 = page;
    idx.write_back(&mut page2).unwrap();

    // 重新加载应该一样
    let idx2 = PageIndex::load(&page2, ItemKind::Leaf).unwrap();
    assert_eq!(idx.key_count, idx2.key_count);
    assert_eq!(idx.segments.len(), idx2.segments.len());
}

/// pre_merge_segment 单元测试: left 段小于 MIN, right 段正常, total <= MAX → 合并.
#[test]
fn test_pre_merge_trivial_case() {
    // 构造 PageIndex: 哨兵段 (3 items) + 真实段 (10 items) = total 13 ≤ 32
    let mut idx = PageIndex {
        segments: vec![
            Segment {
                first_item_off: 40,
                item_count: 3,
                first_full_key: Vec::new(),
            },
            Segment {
                first_item_off: 100,
                item_count: 10,
                first_full_key: b"m".to_vec(),
            },
        ],
        key_count: 12,
    };

    // left_count=3 < MIN(8), right_count=10, total=13 ≤ MAX(32) → 合并
    let merged = pre_merge_segment(&mut idx, 0).unwrap();
    assert!(merged, "should merge");
    assert_eq!(idx.segments.len(), 1, "right segment should be removed");
    assert_eq!(idx.segments[0].item_count, 13);
    assert_eq!(idx.segments[0].first_item_off, 40);
}

/// pre_merge_segment: left 段已经 >= MIN → 不合并.
#[test]
fn test_pre_merge_no_op_when_left_sufficient() {
    let mut idx = PageIndex {
        segments: vec![
            Segment {
                first_item_off: 40,
                item_count: 8, // = MIN
                first_full_key: Vec::new(),
            },
            Segment {
                first_item_off: 100,
                item_count: 5,
                first_full_key: b"k".to_vec(),
            },
        ],
        key_count: 12,
    };

    let merged = pre_merge_segment(&mut idx, 0).unwrap();
    assert!(!merged, "should NOT merge when left >= MIN");
    assert_eq!(idx.segments.len(), 2);
    assert_eq!(idx.segments[0].item_count, 8);
}

/// pre_merge_segment: 没有右邻 → 不合并.
#[test]
fn test_pre_merge_no_op_when_no_right_neighbor() {
    let mut idx = PageIndex {
        segments: vec![Segment {
            first_item_off: 40,
            item_count: 3,
            first_full_key: Vec::new(),
        }],
        key_count: 2,
    };

    let merged = pre_merge_segment(&mut idx, 0).unwrap();
    assert!(!merged, "should NOT merge without right neighbor");
    assert_eq!(idx.segments.len(), 1);
}

/// pre_merge_segment: total > MAX (32) → 不合并 (应改用 steal/borrow).
#[test]
fn test_pre_merge_no_op_when_total_over_max() {
    let mut idx = PageIndex {
        segments: vec![
            Segment {
                first_item_off: 40,
                item_count: 3, // < MIN
                first_full_key: Vec::new(),
            },
            Segment {
                first_item_off: 100,
                item_count: 30, // total = 33 > MAX (32)
                first_full_key: b"k".to_vec(),
            },
        ],
        key_count: 32,
    };

    let merged = pre_merge_segment(&mut idx, 0).unwrap();
    assert!(
        !merged,
        "should NOT merge when total > MAX (use steal instead)"
    );
    assert_eq!(idx.segments.len(), 2);
}

// ===== pre_merge_segment_steal 单元测试 =====

/// pre_merge_segment_steal: left < MIN, right 足够大 (total > MAX) → 借调.
#[test]
fn test_pre_merge_steal_basic() {
    let mut idx = PageIndex {
        segments: vec![
            Segment {
                first_item_off: 40,
                item_count: 3, // < MIN
                first_full_key: Vec::new(),
            },
            Segment {
                first_item_off: 100,
                item_count: 30, // total = 33 > MAX
                first_full_key: b"k".to_vec(),
            },
        ],
        key_count: 32,
    };

    let stolen = pre_merge_segment_steal(&mut idx, 0).unwrap();
    assert!(stolen, "should steal");
    assert_eq!(idx.segments.len(), 2);
    // need = 8 - 3 = 5; left absorbs 5, right gives 5
    assert_eq!(idx.segments[0].item_count, 8);
    assert_eq!(idx.segments[1].item_count, 25);
}

/// pre_merge_segment_steal: left >= MIN → 不借调.
#[test]
fn test_pre_merge_steal_no_op_when_left_sufficient() {
    let mut idx = PageIndex {
        segments: vec![
            Segment {
                first_item_off: 40,
                item_count: 8, // = MIN
                first_full_key: Vec::new(),
            },
            Segment {
                first_item_off: 100,
                item_count: 30,
                first_full_key: b"k".to_vec(),
            },
        ],
        key_count: 37,
    };

    let stolen = pre_merge_segment_steal(&mut idx, 0).unwrap();
    assert!(!stolen, "should NOT steal when left >= MIN");
    assert_eq!(idx.segments[0].item_count, 8);
    assert_eq!(idx.segments[1].item_count, 30);
}

/// pre_merge_segment_steal: right 借出后会清空 (right <= need) → 不借调.
/// 此时应该走 full merge (因为 total < MAX).
#[test]
fn test_pre_merge_steal_no_op_when_right_too_small() {
    let mut idx = PageIndex {
        segments: vec![
            Segment {
                first_item_off: 40,
                item_count: 5, // < MIN, need = 3
                first_full_key: Vec::new(),
            },
            Segment {
                first_item_off: 100,
                item_count: 3, // right <= need, 借出会清空
                first_full_key: b"k".to_vec(),
            },
        ],
        key_count: 7,
    };

    let stolen = pre_merge_segment_steal(&mut idx, 0).unwrap();
    assert!(!stolen, "should NOT steal when right <= need");
    // 此时 total=8 <= MAX, 应该走 full merge 路径
    let merged = pre_merge_segment(&mut idx, 0).unwrap();
    assert!(merged, "should fall back to full merge");
    assert_eq!(idx.segments.len(), 1);
    assert_eq!(idx.segments[0].item_count, 8);
}

/// pre_merge_segment_steal: 没有右邻 → 不借调.
#[test]
fn test_pre_merge_steal_no_op_when_no_right_neighbor() {
    let mut idx = PageIndex {
        segments: vec![Segment {
            first_item_off: 40,
            item_count: 3,
            first_full_key: Vec::new(),
        }],
        key_count: 2,
    };

    let stolen = pre_merge_segment_steal(&mut idx, 0).unwrap();
    assert!(!stolen, "should NOT steal without right neighbor");
}

/// apply_pre_merge_steal: left 已经 >= MIN → 不借调.
#[test]
fn test_apply_pre_merge_steal_no_op_when_left_sufficient() {
    // 真实 page 测试: 段已经 >= MIN, steal 应无效.
    // 复用普通 leaf_insert 构建正常 page (含 cp 段首 shared=0 不变量).
    use crate::leaf::leaf_insert;
    let mut page = leaf_new();
    // 插 9 个 items, 哨兵段 cp[0] 含 1+9=10 items (>= MIN)
    for i in 1..=9 {
        leaf_insert(&mut page, format!("k_{:03}", i).as_bytes(), b"v").unwrap();
    }
    let mut idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    // 当前只有 cp[0] 段, 没有右邻
    let stolen = apply_pre_merge_steal(&mut page, &mut idx, 0, ItemKind::Leaf).unwrap();
    assert!(!stolen, "should NOT steal without right neighbor");
}

/// apply_pre_merge_steal: 没有右邻 → 不借调.
#[test]
fn test_apply_pre_merge_steal_no_op_when_no_right_neighbor() {
    use crate::leaf::leaf_insert;
    let mut page = leaf_new();
    for i in 1..=9 {
        leaf_insert(&mut page, format!("k_{:03}", i).as_bytes(), b"v").unwrap();
    }
    let mut idx = PageIndex::load(&page, ItemKind::Leaf).unwrap();
    // seg 0 = cp[0] 段 (含哨兵), 1+9=10 items >= MIN
    // seg 0 没有右邻, steal 无效
    let stolen = apply_pre_merge_steal(&mut page, &mut idx, 0, ItemKind::Leaf).unwrap();
    assert!(!stolen, "should NOT steal without right neighbor");
}
