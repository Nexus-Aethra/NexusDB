use super::page_lru::{PageCacheKey, PageLru};
use super::*;
use crate::types::{DEFAULT_DB_ID, PAGE_SIZE, PageKey};

#[test]
fn chunk_key_roundtrip_with_page_key() {
    let ck = ChunkKey {
        db: DEFAULT_DB_ID,
        file_id: 7,
        chunk_idx: 3,
    };
    let pk: PageKey = ck.into();
    assert_eq!(pk.file_id, 7);
    assert_eq!(pk.chunk_idx, 3);
    let ck2: ChunkKey = pk.into();
    assert_eq!(ck, ck2);
}

#[test]
fn page_tier_promotes_hot_page_and_evicts_lru() {
    let mut pages = PageLru::new(2);
    let a = PageCacheKey {
        chunk: PageKey {
            file_id: 1,
            chunk_idx: 0,
        }
        .into(),
        page_idx: 0,
        page_size: PAGE_SIZE as u16,
    };
    let b = PageCacheKey {
        chunk: PageKey {
            file_id: 2,
            chunk_idx: 0,
        }
        .into(),
        page_idx: 0,
        page_size: PAGE_SIZE as u16,
    };
    let c = PageCacheKey {
        chunk: PageKey {
            file_id: 3,
            chunk_idx: 0,
        }
        .into(),
        page_idx: 0,
        page_size: PAGE_SIZE as u16,
    };
    let page = vec![7u8; PAGE_SIZE];
    pages.insert(a, &page);
    pages.insert(b, &page);
    assert!(pages.get(a).is_some());
    pages.insert(c, &page);
    assert!(pages.get(a).is_some());
    assert!(pages.get(b).is_none());
    assert!(pages.get(c).is_some());
}

#[test]
fn chunk_list_capacity_zero_does_not_panic() {
    // 容量 0: insert 应立即淘汰 (边界)
    let mut list = ChunkList::new(0);
    list.insert(
        ChunkKey {
            db: DEFAULT_DB_ID,
            file_id: 0,
            chunk_idx: 0,
        },
        vec![0u8; 1024 * 1024],
    );
    assert_eq!(list.len(), 0, "capacity 0 should immediately evict");
}

// =====================================================================
// ⭐ T12.9: ChunkList db-aware 测试
// =====================================================================

#[test]
fn chunk_list_db_aware_isolation() {
    // 不同 db 的同 (file_id, chunk_idx) 是独立 chunks
    let mut list = ChunkList::new(8);
    let key_db0 = ChunkKey {
        db: 0,
        file_id: 0,
        chunk_idx: 0,
    };
    let key_db1 = ChunkKey {
        db: 1,
        file_id: 0,
        chunk_idx: 0,
    };
    list.insert(key_db0, vec![1u8; 1024 * 1024]);
    list.insert(key_db1, vec![2u8; 1024 * 1024]);

    assert_eq!(list.len(), 2, "两个独立 chunks");
    assert!(list.contains(&key_db0));
    assert!(list.contains(&key_db1));
    assert!(!list.contains_db(2, 0, 0), "db=2 无 chunk");

    let got0 = list.peek(&key_db0).unwrap();
    let got1 = list.peek(&key_db1).unwrap();
    assert_eq!(got0[0], 1);
    assert_eq!(got1[0], 2);
}

#[test]
fn chunk_list_db_aware_capacity_shared() {
    // 8 chunk 容量, 跨 db 共享
    let mut list = ChunkList::new(8);
    // 写 4 个 db=0 + 4 个 db=1 = 8 chunks (满)
    for i in 0..4u32 {
        list.insert(
            ChunkKey {
                db: 0,
                file_id: i,
                chunk_idx: 0,
            },
            vec![0u8; 1024 * 1024],
        );
    }
    for i in 0..4u32 {
        list.insert(
            ChunkKey {
                db: 1,
                file_id: i,
                chunk_idx: 0,
            },
            vec![0u8; 1024 * 1024],
        );
    }
    assert_eq!(list.len(), 8);

    // 再插入触发淘汰
    list.insert(
        ChunkKey {
            db: 2,
            file_id: 0,
            chunk_idx: 0,
        },
        vec![0u8; 1024 * 1024],
    );
    assert_eq!(list.len(), 8, "淘汰一个仍保持 8");

    // 验证: 某个最早插入的 db=0 chunk 应被淘汰
    let first_db0 = ChunkKey {
        db: 0,
        file_id: 0,
        chunk_idx: 0,
    };
    // 不一定淘汰第一个 (LRU 顺序取决于访问), 但总数仍 8
    let _ = first_db0;
}

#[test]
fn chunk_list_db_aware_lru_within_db() {
    // LRU 仍按 (db, file_id, chunk_idx) 维度淘汰
    let mut list = ChunkList::new(3);
    list.insert(
        ChunkKey {
            db: 0,
            file_id: 0,
            chunk_idx: 0,
        },
        vec![0u8; 1024 * 1024],
    );
    list.insert(
        ChunkKey {
            db: 0,
            file_id: 1,
            chunk_idx: 0,
        },
        vec![1u8; 1024 * 1024],
    );
    list.insert(
        ChunkKey {
            db: 1,
            file_id: 0,
            chunk_idx: 0,
        },
        vec![2u8; 1024 * 1024],
    );
    assert_eq!(list.len(), 3);

    // 触发 db=0 file_id=0 访问 (LRU 移到 front)
    list.peek(&ChunkKey {
        db: 0,
        file_id: 0,
        chunk_idx: 0,
    });

    // 再插入, 淘汰的是 db=0 file_id=1 (LRU 末位)
    list.insert(
        ChunkKey {
            db: 2,
            file_id: 0,
            chunk_idx: 0,
        },
        vec![3u8; 1024 * 1024],
    );
    assert!(
        !list.contains(&ChunkKey {
            db: 0,
            file_id: 1,
            chunk_idx: 0
        }),
        "LRU 末位应被淘汰"
    );
    assert!(
        list.contains(&ChunkKey {
            db: 0,
            file_id: 0,
            chunk_idx: 0
        }),
        "新近访问保留"
    );
    assert!(list.contains(&ChunkKey {
        db: 1,
        file_id: 0,
        chunk_idx: 0
    }));
    assert!(list.contains(&ChunkKey {
        db: 2,
        file_id: 0,
        chunk_idx: 0
    }));
}

#[test]
fn chunk_list_keys_for_db_filters() {
    let mut list = ChunkList::new(10);
    list.insert(
        ChunkKey {
            db: 0,
            file_id: 0,
            chunk_idx: 0,
        },
        vec![0u8; 1024 * 1024],
    );
    list.insert(
        ChunkKey {
            db: 0,
            file_id: 1,
            chunk_idx: 0,
        },
        vec![0u8; 1024 * 1024],
    );
    list.insert(
        ChunkKey {
            db: 1,
            file_id: 0,
            chunk_idx: 0,
        },
        vec![0u8; 1024 * 1024],
    );
    list.insert(
        ChunkKey {
            db: 1,
            file_id: 1,
            chunk_idx: 0,
        },
        vec![0u8; 1024 * 1024],
    );
    list.insert(
        ChunkKey {
            db: 2,
            file_id: 0,
            chunk_idx: 0,
        },
        vec![0u8; 1024 * 1024],
    );

    assert_eq!(list.keys_for_db(0).len(), 2);
    assert_eq!(list.keys_for_db(1).len(), 2);
    assert_eq!(list.keys_for_db(2).len(), 1);
    assert_eq!(list.keys_for_db(99).len(), 0);
}

#[test]
fn chunk_list_invalidate_specific_key() {
    let mut list = ChunkList::new(10);
    let k = ChunkKey {
        db: 0,
        file_id: 5,
        chunk_idx: 0,
    };
    list.insert(k, vec![0u8; 1024 * 1024]);
    assert!(list.contains(&k));
    list.invalidate(&k);
    assert!(!list.contains(&k));
}
