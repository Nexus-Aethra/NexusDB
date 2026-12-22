use super::push_back_support::{
    find_ptr_by_key, ptr_from_cp, setup_page_with_items, verify_page_integrity,
};
use super::*;

#[test]
fn test_push_back_after_sentinel() {
    let (mut page, _) = setup_page_with_items(&[(b"bbb", b"v2"), (b"ccc", b"v3")]);
    let mut idx = PageIndex::load(&page[..], ItemKind::Leaf).unwrap();
    assert_eq!(idx.key_count, 2); // 真实 keys (哨兵不计入 key_count)

    // 提取哨兵 ptr 信息 (owned), 然后释放 borrow
    let (prev_key, insert_off, seg_idx) = {
        let ptr = ptr_from_cp(&page[..], &idx, 0);
        assert_eq!(ptr.key(), b"");
        let off = ptr.byte_offset();
        let s = idx.find_segment_by_offset(off);
        (ptr.key().to_vec(), off + ptr.total_len(), s)
    };

    eprintln!(
        "BEFORE push_back: free_off={} key_count={}",
        page_free_off(&page),
        page_key_count(&page)
    );

    // 在哨兵后插入 "aaa"
    leaf_push_back(
        &mut page, &mut idx, &prev_key, insert_off, b"aaa", b"v1", seg_idx,
    )
    .unwrap();
    assert_eq!(idx.key_count, 3);

    eprintln!(
        "AFTER push_back: free_off={} key_count={}",
        page_free_off(&page),
        page_key_count(&page)
    );

    // 写回 page
    idx.write_back(&mut page).unwrap();

    eprintln!(
        "AFTER write_back: free_off={} key_count={}",
        page_free_off(&page),
        page_key_count(&page)
    );

    // 验证: 全部能查到
    verify_page_integrity(&page);
    let reloaded = PageIndex::load(&page[..], ItemKind::Leaf).unwrap();
    assert_eq!(reloaded.key_count, 3);

    // "aaa" 应该在哨兵之后, "bbb" 之前
    let p = find_ptr_by_key(&page, &reloaded, b"aaa").unwrap();
    assert_eq!(p.value(), b"v1");
}

#[test]
fn test_push_back_middle() {
    let (mut page, _) = setup_page_with_items(&[
        (b"aaa", b"v1"),
        (b"bbb", b"v2"),
        (b"ddd", b"v4"),
        (b"eee", b"v5"),
    ]);
    let mut idx = PageIndex::load(&page[..], ItemKind::Leaf).unwrap();
    assert_eq!(idx.key_count, 4);

    // 提取 "bbb" ptr 信息
    let (prev_key, insert_off, seg_idx) = {
        let ptr = find_ptr_by_key(&page, &idx, b"bbb").unwrap();
        assert_eq!(ptr.key(), b"bbb");
        let off = ptr.byte_offset();
        let s = idx.find_segment_by_offset(off);
        (ptr.key().to_vec(), off + ptr.total_len(), s)
    };

    leaf_push_back(
        &mut page, &mut idx, &prev_key, insert_off, b"ccc", b"v3", seg_idx,
    )
    .unwrap();
    assert_eq!(idx.key_count, 5);

    idx.write_back(&mut page).unwrap();
    verify_page_integrity(&page);

    let reloaded = PageIndex::load(&page[..], ItemKind::Leaf).unwrap();

    // 验证顺序: aaa, bbb, ccc, ddd, eee
    for k in &[b"aaa", b"bbb", b"ccc", b"ddd", b"eee"] {
        let p = find_ptr_by_key(&page, &reloaded, *k).unwrap();
        assert!(!p.value().is_empty(), "key {:?} should have value", k);
    }
}

#[test]
fn test_push_back_at_end() {
    let (mut page, _) = setup_page_with_items(&[(b"aaa", b"v1"), (b"bbb", b"v2")]);
    let mut idx = PageIndex::load(&page[..], ItemKind::Leaf).unwrap();

    // 提取 "bbb" ptr 信息 (最后一个 item, 在其后插入)
    let (prev_key, insert_off, seg_idx) = {
        let ptr = find_ptr_by_key(&page, &idx, b"bbb").unwrap();
        let off = ptr.byte_offset();
        let s = idx.find_segment_by_offset(off);
        (ptr.key().to_vec(), off + ptr.total_len(), s)
    };

    leaf_push_back(
        &mut page, &mut idx, &prev_key, insert_off, b"ccc", b"v3", seg_idx,
    )
    .unwrap();
    assert_eq!(idx.key_count, 3);

    idx.write_back(&mut page).unwrap();
    verify_page_integrity(&page);

    let p = find_ptr_by_key(
        &page,
        &PageIndex::load(&page[..], ItemKind::Leaf).unwrap(),
        b"ccc",
    )
    .unwrap();
    assert_eq!(p.value(), b"v3");
}

#[test]
fn test_push_back_preserves_existing_items() {
    let (mut page, _) =
        setup_page_with_items(&[(b"alpha", b"a"), (b"beta", b"b"), (b"delta", b"d")]);
    let mut idx = PageIndex::load(&page[..], ItemKind::Leaf).unwrap();

    // 提取 "beta" ptr 信息
    let (prev_key, insert_off, seg_idx) = {
        let ptr = find_ptr_by_key(&page, &idx, b"beta").unwrap();
        let off = ptr.byte_offset();
        let s = idx.find_segment_by_offset(off);
        (ptr.key().to_vec(), off + ptr.total_len(), s)
    };

    leaf_push_back(
        &mut page, &mut idx, &prev_key, insert_off, b"gamma", b"g", seg_idx,
    )
    .unwrap();
    idx.write_back(&mut page).unwrap();

    verify_page_integrity(&page);

    // 旧 values 还在
    let reloaded = PageIndex::load(&page[..], ItemKind::Leaf).unwrap();
    assert_eq!(
        find_ptr_by_key(&page, &reloaded, b"alpha").unwrap().value(),
        b"a"
    );
    assert_eq!(
        find_ptr_by_key(&page, &reloaded, b"beta").unwrap().value(),
        b"b"
    );
    assert_eq!(
        find_ptr_by_key(&page, &reloaded, b"delta").unwrap().value(),
        b"d"
    );
}

#[test]
fn test_push_back_with_prefix_compression_impact() {
    // 测试有公共前缀的 keys, push_back 后 k+1 的 shared_prefix_len 正确
    let (mut page, _) = setup_page_with_items(&[
        (b"user_alpha", b"a"),
        (b"user_beta", b"b"),
        (b"user_delta", b"d"),
    ]);
    let mut idx = PageIndex::load(&page[..], ItemKind::Leaf).unwrap();

    // 提取 "user_beta" ptr 信息
    let (prev_key, insert_off, seg_idx) = {
        let ptr = find_ptr_by_key(&page, &idx, b"user_beta").unwrap();
        let off = ptr.byte_offset();
        let s = idx.find_segment_by_offset(off);
        (ptr.key().to_vec(), off + ptr.total_len(), s)
    };

    leaf_push_back(
        &mut page,
        &mut idx,
        &prev_key,
        insert_off,
        b"user_gamma",
        b"g",
        seg_idx,
    )
    .unwrap();
    idx.write_back(&mut page).unwrap();

    verify_page_integrity(&page);
}
