use super::*;
use crate::alloc::{PidAllocator, VpidAllocator};
use crate::chunk_lru::ChunkList;
use crate::chunk_writer::{ChunkWriter, NowChunks};
use crate::meta_cache::MetaCache;
use crate::pager_tree::chunk_offset;
use crate::types::{CHUNK_SIZE, PAGE_SIZE, PageKey};

#[test]
fn page_write_batch_max_pages_limit() {
    let mut b = PageWriteBatch::new();
    for i in 0..MAX_BATCH_PAGES {
        b.add(
            i as u64,
            crate::page_pool::PageBuf::from_array([0u8; PAGE_SIZE]),
        );
    }
    assert_eq!(b.len(), MAX_BATCH_PAGES);

    // 第 17 个应 panic
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut b = PageWriteBatch::new();
        for i in 0..MAX_BATCH_PAGES + 1 {
            b.add(
                i as u64,
                crate::page_pool::PageBuf::from_array([0u8; PAGE_SIZE]),
            );
        }
    }));
    assert!(result.is_err(), "超过 16 page 应 panic");
}

#[test]
fn travel_tree_record_and_lookup() {
    let mut t = TravelTree::new();
    t.record(b"key1".to_vec(), 100);
    t.record(b"key2".to_vec(), 200);
    assert_eq!(t.lookup(b"key1"), Some(100));
    assert_eq!(t.lookup(b"key2"), Some(200));
    assert_eq!(t.lookup(b"key3"), None);
}

#[test]
fn travel_tree_record_overwrites() {
    let mut t = TravelTree::new();
    t.record(b"k".to_vec(), 1);
    t.record(b"k".to_vec(), 2);
    assert_eq!(t.lookup(b"k"), Some(2));
}

#[test]
fn travel_tree_range_update() {
    let mut t = TravelTree::new();
    // 三条记录, value 都是 5 (old_vpid)
    t.record(b"a".to_vec(), 5);
    t.record(b"m".to_vec(), 5);
    t.record(b"z".to_vec(), 5);
    // 另一条 value 是 9, 不应被 range_update 影响
    t.record(b"b".to_vec(), 9);

    // range_update: [b, n) → 10, 但 b 的 value 是 9, 不应被更新
    t.range_update(b"b", b"n", 5, 10);

    assert_eq!(t.lookup(b"a"), Some(5), "a 不在 [b, n), 不变");
    assert_eq!(t.lookup(b"m"), Some(10), "m 在 [b, n), 应更新为 10");
    assert_eq!(t.lookup(b"z"), Some(5), "z 不在 [b, n), 不变");
    assert_eq!(t.lookup(b"b"), Some(9), "b 的 value 不是 5, 不变");
}

#[test]
fn travel_tree_find_all_with_vpid() {
    let mut t = TravelTree::new();
    t.record(b"x".to_vec(), 7);
    t.record(b"y".to_vec(), 8);
    t.record(b"z".to_vec(), 7);
    let mut found = t.find_all_with_vpid(7);
    found.sort();
    assert_eq!(found, vec![b"x".to_vec(), b"z".to_vec()]);
}

#[test]
fn travel_tree_guard_drops_unregister() {
    let tmp = tempfile::tempdir().unwrap();
    let mate = tmp.path().join("page.mate");
    std::fs::File::create(&mate).unwrap();
    let meta = MetaCache::open(&mate).unwrap();
    let block = tmp.path().join("000001.block");
    std::fs::File::create(&block)
        .unwrap()
        .set_len(10 * 1024 * 1024)
        .unwrap();
    let mut pager = Pager::new(
        tmp.path().to_path_buf(),
        meta,
        VpidAllocator::new(0),
        PidAllocator::new(0, 0, 0),
        ChunkList::new(8),
        NowChunks::new(),
        ChunkWriter::new(&block).unwrap(),
    );

    assert!(pager.travel_trees.is_empty(), "初始 travel_trees 应为空");

    // 创建 guard, 验证在 guard 持有时 travel_trees 有 1 个 entry
    {
        let mut guard = pager.travel_tree_guard(42);
        guard.tree().record(b"x".to_vec(), 100);
        assert_eq!(guard.tree().len(), 1);
    }
    // guard 离开作用域, drop 自动 unregister
    assert!(
        pager.travel_trees.is_empty(),
        "guard drop 后 travel_trees 应为空"
    );

    // 多次创建销毁 guard, 不应泄漏
    for i in 0..5u64 {
        {
            let mut _g = pager.travel_tree_guard(i);
            assert_eq!(_g.tree().len(), 0, "新 guard 的 tree 初始为空");
            _g.tree().record(b"k".to_vec(), i);
            assert_eq!(_g.tree().len(), 1);
        }
        // guard drop 后 travel_trees 应清空
        assert!(
            pager.travel_trees.is_empty(),
            "guard {} drop 后 travel_trees 应为空, got {}",
            i,
            pager.travel_trees.len()
        );
    }
    // 5 个 guard 都 drop
    assert!(
        pager.travel_trees.is_empty(),
        "5 个 guard drop 后 travel_trees 应为空, got {}",
        pager.travel_trees.len()
    );
}

#[test]
fn chunk_offset_per_file() {
    // ⭐ 修复 (2026-07-21): 每个 .block 文件独立 offset 空间.
    // file 0, chunk 0 → offset 0 (file 0 内的 offset)
    assert_eq!(
        chunk_offset(PageKey {
            file_id: 0,
            chunk_idx: 0
        }),
        0
    );
    // file 0, chunk 5 → 5MB (file 0 内的 offset, 不是全局)
    assert_eq!(
        chunk_offset(PageKey {
            file_id: 0,
            chunk_idx: 5
        }),
        5 * CHUNK_SIZE as u64
    );
    // file 1, chunk 0 → 0 (file 1 内的 offset, file_id 决定哪个文件)
    assert_eq!(
        chunk_offset(PageKey {
            file_id: 1,
            chunk_idx: 0
        }),
        0
    );
    // file 1, chunk 3 → 3MB (file 1 内的 offset)
    assert_eq!(
        chunk_offset(PageKey {
            file_id: 1,
            chunk_idx: 3
        }),
        3 * CHUNK_SIZE as u64
    );
}
