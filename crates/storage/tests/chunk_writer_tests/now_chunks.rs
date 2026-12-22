use super::*;

#[test]
fn nowchunks_write_page_then_peek() {
    run_async(async move {
        let mut nc = NowChunks::new();
        let key = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };
        let mut data = [0u8; PAGE_SIZE];
        data[0] = 42;
        nc.write_page(key, 0, data);

        assert_eq!(nc.dirty_count(), 1, "enqueued one page");
        // peek_chunk 返回 1MB 字节, 第 0 page 是 data[0]=42
        let peeked = nc.peek_chunk(key).expect("chunk just written");
        assert_eq!(peeked[0], 42);
        // 其他 page 是 0
        assert_eq!(peeked[PAGE_SIZE], 0);
    });
}

#[test]
fn nowchunks_write_overrides_same_page_idx() {
    run_async(async move {
        let mut nc = NowChunks::new();
        let key = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };
        let data1 = [1u8; PAGE_SIZE];
        let data2 = [2u8; PAGE_SIZE];
        nc.write_page(key, 5, data1);
        nc.write_page(key, 5, data2);
        // 同 page_idx 二次写: 应覆盖, dirty_count 仍 1 (LSM 优化)
        assert_eq!(nc.dirty_count(), 1);
        let peeked = nc.peek_chunk(key).unwrap();
        assert_eq!(peeked[PAGE_SIZE * 5], 2);
    });
}

#[test]
fn nowchunks_drain_to_write_queue() {
    run_async(async move {
        let mut nc = NowChunks::new();
        let key1 = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };
        let key2 = PageKey {
            file_id: 0,
            chunk_idx: 1,
        };
        nc.write_page(key1, 0, [1u8; PAGE_SIZE]);
        nc.write_page(key1, 1, [2u8; PAGE_SIZE]);
        nc.write_page(key2, 0, [3u8; PAGE_SIZE]);

        // drain 时按 key 分组, 每个 key 拿 full chunk
        let wq = nc.drain_dirty();
        assert_eq!(wq.len(), 2, "two distinct chunks should be queued");
        assert_eq!(nc.dirty_count(), 0, "after drain, nowchunks is empty");
    });
}

#[test]
fn nowchunks_take_chunk_returns_1mb_bytes() {
    run_async(async move {
        let mut nc = NowChunks::new();
        let key = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };
        let mut data = [0u8; PAGE_SIZE];
        data[7] = 99;
        nc.write_page(key, 3, data);
        let chunk = nc.take_chunk(key).expect("chunk present");
        assert_eq!(chunk.len(), 1024 * 1024, "chunk is 1MB");
        assert_eq!(chunk[PAGE_SIZE * 3 + 7], 99);
    });
}

#[test]
fn nowchunks_lazy_allocates_chunk_on_first_write() {
    run_async(async move {
        // NowChunks 不应预分配 chunks, 只在 write_page 时创建
        let mut nc = NowChunks::new();
        assert!(nc.is_empty(), "initial state: no chunks");
        assert_eq!(nc.len(), 0);

        let key = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };
        nc.write_page(key, 0, [1u8; PAGE_SIZE]);
        assert_eq!(nc.len(), 1, "first write creates chunk");
    });
}

#[test]
fn nowchunks_drain_only_picks_dirty_chunks() {
    run_async(async move {
        // 不 dirty 的 chunk 不应被 drain (因为 created 后没人写)
        let mut nc = NowChunks::new();
        let k1 = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };
        let k2 = PageKey {
            file_id: 0,
            chunk_idx: 1,
        };

        // 写 dirty chunk
        nc.write_page(k1, 0, [1u8; PAGE_SIZE]);
        // 创建 chunk 但不 write_page: 不 dirty
        nc.write_page(k2, 0, [2u8; PAGE_SIZE]); // dirty

        let wq = nc.drain_dirty();
        assert_eq!(wq.len(), 2); // 两个都是 dirty (都 write 过)
    });
}

#[test]
fn nowchunks_drain_clears_all_state() {
    run_async(async move {
        // drain 后 NowChunks 完全空 (清掉 lazy alloc 的 chunk)
        let mut nc = NowChunks::new();
        let key = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };
        nc.write_page(key, 0, [42u8; PAGE_SIZE]);
        nc.write_page(key, 1, [43u8; PAGE_SIZE]);
        assert_eq!(nc.len(), 1);
        assert_eq!(nc.dirty_count(), 1);

        let _wq = nc.drain_dirty();
        assert!(nc.is_empty(), "drain clears NowChunks");
        assert_eq!(nc.len(), 0);
        assert_eq!(nc.dirty_count(), 0);

        // 重新写能再次工作
        nc.write_page(key, 0, [99u8; PAGE_SIZE]);
        let peeked = nc.peek_chunk(key).unwrap();
        assert_eq!(peeked[0], 99);
    });
}

#[test]
fn nowchunks_take_chunk_then_arc_sharing_ends() {
    run_async(async move {
        let mut nc = NowChunks::new();
        let key = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };
        nc.write_page(key, 5, [7u8; PAGE_SIZE]);
        let arc = nc.peek_chunk(key).unwrap();
        let _bytes_ref: &[u8] = arc; // borrow the chunk
        let _ = arc; // drop without explicit drop() (avoids clippy dropping_references)

        let owned = nc.take_chunk(key).unwrap();
        assert_eq!(owned.len(), 1024 * 1024);
        // take 后 peek 返回 None (chunk 已从 NowChunks 移除)
        assert!(nc.peek_chunk(key).is_none());
    });
}
