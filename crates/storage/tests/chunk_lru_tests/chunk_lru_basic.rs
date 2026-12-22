use super::*;

#[test]
fn chunk_list_insert_and_get() {
    let mut list = ChunkList::new(8);
    let key = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };
    let mut chunk = vec![0u8; 1024 * 1024];
    chunk[0] = 42;
    list.insert(key, chunk);

    let arc = list.peek(&key).expect("inserted chunk must be peekable");
    assert_eq!(arc[0], 42);
    assert_eq!(arc.len(), 1024 * 1024);
}

#[test]
fn chunk_list_lru_newest_at_front() {
    let mut list = ChunkList::new(8);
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
    list.insert(k1, vec![0u8; 1024 * 1024]);
    list.insert(k2, vec![0u8; 1024 * 1024]);

    let order = list.order();
    assert_eq!(order[0], k2, "newest should be at front");
    assert_eq!(order[1], k1);
}

#[test]
fn chunk_list_evicts_oldest_on_overflow() {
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
    list.insert(k3, vec![0u8; 1024 * 1024]);

    assert_eq!(list.len(), 2);
    assert!(!list.contains(&k1), "k1 (oldest) should be evicted");
    assert!(list.contains(&k2));
    assert!(list.contains(&k3));
}

#[test]
fn chunk_list_hit_moves_key_to_front() {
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
    let _ = list.peek(&k1).expect("k1 should be cached");
    list.insert(k3, vec![0u8; 1024 * 1024]);
    assert!(list.contains(&k1), "k1 promoted to front, still cached");
    assert!(!list.contains(&k2), "k2 now oldest, should be evicted");
    assert!(list.contains(&k3));
}

#[test]
fn chunk_list_invalidate_removes_entry() {
    let mut list = ChunkList::new(2);
    let k1 = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };
    list.insert(k1, vec![0u8; 1024 * 1024]);
    list.invalidate(&k1);
    assert_eq!(list.len(), 0);
    assert!(!list.contains(&k1));
    assert!(list.peek(&k1).is_none());
}

#[test]
fn chunk_list_get_or_load_hit() {
    run_async(async move {
        let mut list = ChunkList::new(8);
        let k = ChunkKey {
            db: DEFAULT_DB_ID,
            file_id: 0,
            chunk_idx: 0,
        };
        list.insert(k, vec![1u8; 1024 * 1024]);

        let loaded_count = std::cell::Cell::new(0u32);
        let arc = list
            .get_or_load(k, || {
                loaded_count.set(loaded_count.get() + 1);
                Ok::<_, std::io::Error>(vec![0u8; 1024 * 1024])
            })
            .unwrap();
        assert_eq!(arc[0], 1, "should return cached");
        assert_eq!(loaded_count.get(), 0, "load_fn should NOT be called on hit");
    });
}

#[test]
fn chunk_list_get_or_load_miss() {
    let mut list = ChunkList::new(8);
    let k = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0,
    };
    let mut data = vec![7u8; 1024 * 1024];
    data[100] = 99;

    let arc = list
        .get_or_load(k, || Ok::<_, std::io::Error>(data.clone()))
        .unwrap();
    assert_eq!(arc[100], 99);
    assert_eq!(list.len(), 1);
    // 再次 hit, load_fn panic 测试不调
    let arc2 = list
        .get_or_load(k, || panic!("load_fn should not be called on second hit"))
        .unwrap();
    assert_eq!(arc2[100], 99);
    assert!(
        std::sync::Arc::ptr_eq(&arc, &arc2),
        "peek/get_or_load must return same Arc"
    );
}

#[test]
fn chunk_list_peek_returns_arc() {
    let mut list = ChunkList::new(4);
    let k = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 1,
        chunk_idx: 3,
    };
    list.insert(k, vec![5u8; 1024 * 1024]);

    let arc = list.peek(&k).unwrap();
    let arc2 = list.peek(&k).unwrap();
    assert!(
        std::sync::Arc::ptr_eq(&arc, &arc2),
        "peek must return clone Arc, sharing bytes"
    );
    assert_eq!(arc[0], 5);
}

#[test]
fn chunk_list_capacity_limit() {
    let mut list = ChunkList::new(3);
    for i in 0..3 {
        list.insert(
            ChunkKey {
                db: DEFAULT_DB_ID,
                file_id: 0,
                chunk_idx: i,
            },
            vec![0u8; 1024 * 1024],
        );
    }
    assert_eq!(list.len(), 3);
    assert_eq!(list.capacity(), 3);

    list.insert(
        ChunkKey {
            db: DEFAULT_DB_ID,
            file_id: 0,
            chunk_idx: 3,
        },
        vec![0u8; 1024 * 1024],
    );
    assert_eq!(list.len(), 3, "eviction must keep size at capacity");
    assert!(!list.contains(&ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0
    }));
}

#[test]
fn chunk_list_insert_from_write_queue_drains_completed() {
    let mut list = ChunkList::new(4);
    let mut wq = WriteQueue::new();
    let k1 = PageKey {
        file_id: 0,
        chunk_idx: 0,
    };
    let k2 = PageKey {
        file_id: 0,
        chunk_idx: 1,
    };
    wq.enqueue(WriteHandle::new(k1, vec![1u8; 1024 * 1024]));
    wq.enqueue(WriteHandle::new(k2, vec![2u8; 1024 * 1024]));
    wq.mark_completed(k1);
    wq.mark_completed(k2);

    let drained = wq.drain_completed();
    for h in drained {
        list.insert_from_write_queue(h.key, h.chunk);
    }
    assert_eq!(list.len(), 2);
    assert!(list.contains(&ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 0
    }));
    assert!(list.contains(&ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 0,
        chunk_idx: 1
    }));
}

#[test]
fn chunk_list_order_helper() {
    let mut list = ChunkList::new(3);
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
    list.insert(k1, vec![0u8; 1024 * 1024]);
    list.insert(k2, vec![0u8; 1024 * 1024]);
    let order = list.order();
    assert_eq!(order, vec![k2, k1], "newest first");
}
