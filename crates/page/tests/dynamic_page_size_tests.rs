//! Runtime page-layout coverage for every supported page size.

use page::{
    CHECKPOINT_HEADER_SIZE, ItemKind, PAGE_FOOTER_SIZE, PAGE_SIZE, PageError, PageIndex, PageType,
    SUPPORTED_PAGE_SIZES, internal_child, internal_insert, internal_new_sized, internal_split,
    leaf_get, leaf_insert, leaf_new_sized, leaf_split, page_declared_page_size, page_init_header,
    page_key_count, page_set_vpid, page_type, read_checkpoint_header,
};

type LeafItems = Vec<(Vec<u8>, Vec<u8>)>;

fn leaf_fixture(page_size: usize) -> (Vec<u8>, LeafItems) {
    let mut page = leaf_new_sized(page_size);
    let value = vec![0x5Au8; 256];
    let mut inserted = Vec::new();
    let mut i = 0u32;
    loop {
        let key = format!("leaf-key-{i:08}").into_bytes();
        match leaf_insert(&mut page, &key, &value) {
            Ok(()) => inserted.push((key, value.clone())),
            Err(PageError::PageFull) => break,
            Err(e) => panic!("leaf_insert failed at {page_size}: {e:?}"),
        }
        i += 1;
        assert!(i < 10_000, "page never filled");
    }
    assert!(inserted.len() >= 2, "need at least two items to split");
    (page, inserted)
}

#[test]
fn leaf_layout_and_split_cover_all_page_sizes() {
    for &page_size in &SUPPORTED_PAGE_SIZES {
        assert_eq!(
            page_declared_page_size(&leaf_new_sized(page_size)),
            Some(page_size)
        );
        let (mut left, inserted) = leaf_fixture(page_size);
        let mut right = leaf_new_sized(page_size);
        let split_key = leaf_split(&mut left[..], &mut right[..]).expect("leaf split");
        assert_eq!(left.len(), page_size);
        assert_eq!(right.len(), page_size);
        assert_eq!(page_type(&left), PageType::Leaf);
        assert_eq!(page_type(&right), PageType::Leaf);
        let split_off = left.len() - PAGE_FOOTER_SIZE - CHECKPOINT_HEADER_SIZE;
        assert_eq!(read_checkpoint_header(&left).1, split_off);
        assert_eq!(read_checkpoint_header(&right).1, split_off);
        PageIndex::load(&left, ItemKind::Leaf).expect("left index");
        PageIndex::load(&right, ItemKind::Leaf).expect("right index");
        for (key, value) in inserted {
            let page = if key < split_key { &left } else { &right };
            let other = if key < split_key { &right } else { &left };
            assert_eq!(
                leaf_get(page, &key).as_deref(),
                Some(value.as_slice()),
                "size={page_size}"
            );
            assert!(
                leaf_get(other, &key).is_none(),
                "key in both halves: size={page_size}"
            );
        }
    }
}

#[test]
fn internal_layout_and_split_cover_all_page_sizes() {
    for &page_size in &SUPPORTED_PAGE_SIZES {
        let mut left = internal_new_sized(page_size);
        assert_eq!(page_declared_page_size(&left), Some(page_size));
        page_set_vpid(&mut left, 100);
        let mut seps = Vec::new();
        let mut i = 0u32;
        loop {
            let key = format!("separator-with-a-long-shared-prefix-{i:08}").into_bytes();
            let child = 1_000 + i as u64;
            match internal_insert(&mut left, &key, child) {
                Ok(()) => seps.push((key, child)),
                Err(PageError::PageFull) => break,
                Err(e) => panic!("internal_insert failed at {page_size}: {e:?}"),
            }
            i += 1;
            assert!(i < 10_000, "internal page never filled");
        }
        assert!(seps.len() >= 2, "need at least two separators to split");
        let mut right = internal_new_sized(page_size);
        let split_key = internal_split(&mut left[..], &mut right[..]).expect("internal split");
        assert_eq!(right.len(), page_size);
        PageIndex::load(&left, ItemKind::Internal).expect("left index");
        PageIndex::load(&right, ItemKind::Internal).expect("right index");
        assert!(page_key_count(&left) > 0 && page_key_count(&right) > 0);
        assert_eq!(internal_child(&left, b"a").unwrap(), 100);
        for (key, child) in seps {
            let page = if key < split_key { &left } else { &right };
            assert_eq!(internal_child(page, &key), Some(child), "size={page_size}");
        }
    }
}

#[test]
fn legacy_header_zero_means_sixteen_kib() {
    let mut page = [0u8; PAGE_SIZE];
    page_init_header(&mut page, PageType::Leaf);
    page[0x22..0x24].copy_from_slice(&[0, 0]);
    assert_eq!(page_declared_page_size(&page), Some(PAGE_SIZE));
}
