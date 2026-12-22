use super::*;

// ===== leaf_push_back 测试 =====

/// 工具: 创建一个含哨兵的 page, 写入一批 items (带正确前缀压缩).
/// 返回 (page, sentinel_n).
pub(super) fn setup_page_with_items(items: &[(&[u8], &[u8])]) -> ([u8; PAGE_SIZE], usize) {
    let mut page = leaf_new();
    let mut off = PAGE_HEADER_SIZE;

    // 哨兵
    let mut buf = [0u8; 4096];
    let sentinel_n = encode_leaf_item(&mut buf, &[], b"", b"").unwrap();
    page[off..off + sentinel_n].copy_from_slice(&buf[..sentinel_n]);
    off += sentinel_n;
    let mut prev_key = b"".to_vec();

    // 真实 items (带前缀压缩: 用 prev_key 编码)
    for (k, v) in items {
        let n = encode_leaf_item(&mut buf, &prev_key, k, v).unwrap();
        page[off..off + n].copy_from_slice(&buf[..n]);
        off += n;
        prev_key = k.to_vec();
    }

    page_set_key_count(&mut page, items.len() as u16);
    page_set_free_off(&mut page, off as u16);

    // cp[0] 指向哨兵 (含哨兵 + 所有 items 作为一个段)
    let hdr = CheckpointHeader {
        checkpoint_count: 1,
        ..Default::default()
    };
    write_checkpoint_header(&mut page, hdr);
    write_checkpoint(
        &mut page,
        0,
        Checkpoint {
            // cp[0].item_count 包含哨兵 + 真实 items
            item_count: (1 + items.len()) as u16,
            first_item_off: PAGE_HEADER_SIZE as u16,
        },
    );

    (page, sentinel_n)
}

/// 验证 page 的 item 编码正确性: 按序 decode, 检查 shared_prefix_len 与 key.
pub(super) fn verify_page_integrity(page: &[u8]) {
    let free_off = page_free_off(page) as usize;
    let mut off = PAGE_HEADER_SIZE;
    let mut prev_key = Vec::new();
    let mut i = 0;

    // 循环到 free_off (可能含哨兵)
    while off < free_off {
        let (item, n) = decode_item(page, off, ItemKind::Leaf).unwrap();
        let full = match item.full_key(&prev_key) {
            Ok(k) => k,
            Err(e) => panic!("corrupt item: {e}"),
        };

        let actual_shared = std::iter::zip(&prev_key, &full)
            .take_while(|(a, b)| a == b)
            .count();
        assert_eq!(
            item.shared_prefix_len as usize,
            actual_shared,
            "item {i}: key={:?}, expected shared={} got {}",
            String::from_utf8_lossy(&full),
            actual_shared,
            item.shared_prefix_len
        );

        off += n;
        prev_key = full;
        i += 1;
    }

    assert_eq!(off, free_off, "items consume exactly up to free_off");
}

/// 工具: 从 cp 段首构造 LeafItemPtr
pub(super) fn ptr_from_cp<'a>(page: &'a [u8], idx: &PageIndex, seg_idx: usize) -> LeafItemPtr<'a> {
    LeafItemPtr::new(page, idx.segments[seg_idx].first_item_off as usize).unwrap()
}

/// 工具: 在 page 中顺序遍历找到 key 对应的 LeafItemPtr
pub(super) fn find_ptr_by_key<'a>(
    page: &'a [u8],
    idx: &PageIndex,
    target_key: &[u8],
) -> Option<LeafItemPtr<'a>> {
    let seg_idx = idx.locate_segment(target_key);
    let mut ptr = ptr_from_cp(page, idx, seg_idx);
    loop {
        if ptr.key() == target_key {
            return Some(ptr);
        }
        ptr = ptr.next().ok()??;
    }
}
