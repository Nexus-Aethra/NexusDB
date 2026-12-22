use super::*;

#[test]
fn chunk_list_multi_file_id_isolation() {
    // 不同 file_id 的 chunk 在 LRU 里独立
    let mut list = ChunkList::new(8);
    let k_file0_chunk0 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };
    let k_file1_chunk0 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 1,
        chunk_idx: 0,
    };
    list.insert(k_file0_chunk0, vec![1u8; 1024 * 1024]);
    list.insert(k_file1_chunk0, vec![2u8; 1024 * 1024]);
    assert!(list.contains(&k_file0_chunk0));
    assert!(list.contains(&k_file1_chunk0));
    assert_ne!(
        list.peek(&k_file0_chunk0).unwrap().as_ref()[0],
        list.peek(&k_file1_chunk0).unwrap().as_ref()[0],
        "different files should hold different bytes"
    );
}

#[test]
fn chunk_list_eviction_is_lru_correct_under_repeated_access() {
    // 反复访问同一 key 应阻止它被淘汰
    let mut list = ChunkList::new(2);
    let k1 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };
    let k2 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 1,
    };
    let k3 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 2,
    };

    list.insert(k1, vec![0u8; 1024 * 1024]);
    list.insert(k2, vec![0u8; 1024 * 1024]);

    // 反复访问 k1 (10 次)
    for _ in 0..10 {
        let _ = list.peek(&k1).expect("k1 should remain");
    }

    // 加 k3: 应淘汰 k2 (现在最旧), k1 保持
    list.insert(k3, vec![0u8; 1024 * 1024]);
    assert!(list.contains(&k1), "k1 promoted to front, must remain");
    assert!(!list.contains(&k2), "k2 now oldest, evicted");
    assert!(list.contains(&k3));
}

#[test]
fn chunk_list_concurrent_arc_readers_share_same_bytes() {
    // 多 reader (clone Arc) 共享同一 chunk, 字节不可变.
    // 测试: Arc::strong_count 正确递增, 内容一致.
    let mut list = ChunkList::new(4);
    let k = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };
    list.insert(k, vec![7u8; 1024 * 1024]);

    let arc1 = list.peek(&k).unwrap();
    assert_eq!(std::sync::Arc::strong_count(&arc1), 2, "list + arc1");

    let arc2 = list.peek(&k).unwrap();
    assert_eq!(std::sync::Arc::strong_count(&arc1), 3, "list + arc1 + arc2");

    let arc3 = list.peek(&k).unwrap();
    assert_eq!(std::sync::Arc::strong_count(&arc1), 4);

    drop(arc2);
    assert_eq!(std::sync::Arc::strong_count(&arc1), 3);

    drop(arc3);
    assert_eq!(std::sync::Arc::strong_count(&arc1), 2);
}

#[test]
fn chunk_list_insert_then_invalidate_releases_arc() {
    let mut list = ChunkList::new(4);
    let k = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };
    list.insert(k, vec![0u8; 1024 * 1024]);

    let arc = list.peek(&k).unwrap();
    assert_eq!(std::sync::Arc::strong_count(&arc), 2);

    // invalidate 不应立刻 drop chunk 字节 (因 arc 还持有)
    list.invalidate(&k);
    assert!(!list.contains(&k));
    assert_eq!(std::sync::Arc::strong_count(&arc), 1, "list dropped");

    // arc 仍有效 (drop 后才真释放)
    assert_eq!(arc.len(), 1024 * 1024);
}

#[test]
fn chunk_list_eviction_keeps_pinned_arc_alive() {
    let mut list = ChunkList::new(2);
    let k1 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };
    list.insert(k1, vec![0u8; 1024 * 1024]);

    let arc_k1 = list.peek(&k1).unwrap();
    assert_eq!(arc_k1.len(), 1024 * 1024);

    // 插满再插触发 evict k1, 但 arc_k1 仍应有效 (Arc 引用计数)
    let k2 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 1,
    };
    list.insert(k2, vec![0u8; 1024 * 1024]);
    let k3 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 2,
    };
    list.insert(k3, vec![0u8; 1024 * 1024]);

    assert!(!list.contains(&k1), "k1 evicted from list");
    // 但 arc_k1 字节仍有效 (Arc 引用计数保证)
    assert_eq!(
        arc_k1[0], 0,
        "evicted chunk's bytes still accessible via Arc"
    );
}

#[test]
fn chunk_list_get_or_load_then_insert_deduplicates() {
    // get_or_load 后再 insert 同一 key: 不应重复, Arc 共享
    let mut list = ChunkList::new(4);
    let k = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };

    let arc1 = list
        .get_or_load(k, || Ok::<_, std::io::Error>(vec![1u8; 1024 * 1024]))
        .unwrap();

    // insert 同一 key 不同 bytes: 应 hit (move to front) 不重复插入
    list.insert(k, vec![2u8; 1024 * 1024]);

    let arc2 = list.peek(&k).unwrap();
    assert!(
        std::sync::Arc::ptr_eq(&arc1, &arc2),
        "insert after get_or_load should not duplicate (Arc shared)"
    );
    assert_eq!(arc2[0], 1, "first load wins (LSM immutability)");
}

#[test]
fn chunk_list_capacity_one_evicts_on_each_insert() {
    let mut list = ChunkList::new(1);
    let k1 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };
    let k2 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 1,
    };

    list.insert(k1, vec![1u8; 1024 * 1024]);
    assert_eq!(list.len(), 1);
    assert!(list.contains(&k1));

    list.insert(k2, vec![2u8; 1024 * 1024]);
    assert_eq!(list.len(), 1, "capacity 1 must evict");
    assert!(!list.contains(&k1));
    assert!(list.contains(&k2));
}

#[test]
fn chunk_list_invalidate_nonexistent_is_noop() {
    let mut list = ChunkList::new(4);
    let k = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 99,
    };
    list.invalidate(&k); // 不应 panic
    assert_eq!(list.len(), 0);
}

#[test]
fn chunk_list_chunk_size_mismatch_panics() {
    let mut list = ChunkList::new(4);
    let k = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };
    // 1MB 是硬约束, 给错大小应 debug_assert (panic in debug)
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        list.insert(k, vec![0u8; 100]);
    }));
    assert!(
        result.is_err(),
        "insert with wrong chunk size should panic in debug"
    );
}
