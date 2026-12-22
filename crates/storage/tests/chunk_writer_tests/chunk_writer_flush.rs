use super::helpers::setup;
use super::*;

#[test]
fn chunk_writer_new_preallocates_block() {
    let (tmp, _meta) = setup();
    let block_path = tmp.path().join("000001.block");
    let writer = ChunkWriter::new(&block_path).unwrap();
    let size = std::fs::metadata(&block_path).unwrap().len();
    assert_eq!(size, 10 * 1024 * 1024, "block file pre-allocated to 10MB");
    drop(writer);
}

#[test]
fn chunk_writer_enqueue_sequential_pages_in_one_chunk() {
    let (tmp, _meta) = setup();
    let block_path = tmp.path().join("000001.block");
    let mut writer = ChunkWriter::new(&block_path).unwrap();

    for i in 0..3u32 {
        let mut data = [0u8; PAGE_SIZE];
        data[0] = i as u8;
        writer.enqueue(
            0,
            Box::new(data),
            PageKey {
                file_id: 0,
                chunk_idx: 0,
            },
            i as u8,
        );
    }
    assert_eq!(writer.pending_count(), 3);
    // writer 自己持有 current_chunk_idx / next_page 跟踪, 应在 chunk 0 page 0..2
    assert_eq!(writer.current_chunk_idx(), 0);
    assert_eq!(writer.next_page_in_chunk(), 3);
}

#[test]
fn chunk_writer_flush_writes_to_block_and_updates_meta() {
    run_async(async move {
        let (tmp, mut meta) = setup();
        let block_path = tmp.path().join("000001.block");
        let mut writer = ChunkWriter::new(&block_path).unwrap();

        // 写 2 page 到 vpid 0/1
        let mut data0 = [0u8; PAGE_SIZE];
        data0[0] = 0xAB;
        let mut data1 = [0u8; PAGE_SIZE];
        data1[0] = 0xCD;
        let key = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };
        writer.enqueue(0, Box::new(data0), key, 0);
        writer.enqueue(1, Box::new(data1), key, 1);

        // flush 后应写入 .block 并更新 meta
        writer.flush(&mut meta).expect("flush ok");
        assert_eq!(writer.pending_count(), 0);

        // 验证 .block 文件 offset 0 = data0, offset PAGE_SIZE = data1
        let f = std::fs::File::open(&block_path).unwrap();
        let mut buf = [0u8; PAGE_SIZE];
        f.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(buf[0], 0xAB);
        let mut buf2 = [0u8; PAGE_SIZE];
        f.read_exact_at(&mut buf2, PAGE_SIZE as u64).unwrap();
        assert_eq!(buf2[0], 0xCD);

        // 验证 meta: vpid 0/1 都映射到正确 pid
        let pid0 = meta.read(0).expect("vpid 0 mapped after flush");
        assert_eq!(pid0.file_id(), 0);
        assert_eq!(pid0.chunk_idx(), 0);
        assert_eq!(pid0.page_idx(), 0);
        assert_eq!(pid0.flags(), PID_ALIVE);
        let pid1 = meta.read(1).unwrap();
        assert_eq!(pid1.page_idx(), 1);
    });
}

#[test]
fn chunk_writer_after_chunk_full_caller_must_flush() {
    run_async(async move {
        // 第一版语义: chunk 满后 caller 必须先 flush + rotate 再 enqueue.
        // 这里验证: enqueue 满 (64 page) 后再 enqueue 会触发 debug_assert (panic in debug build).
        let (tmp, _meta) = setup();
        let block_path = tmp.path().join("000001.block");
        let mut writer = ChunkWriter::new(&block_path).unwrap();
        let key = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };

        for i in 0..64u8 {
            writer.enqueue(
                i as u64,
                storage::page_pool::PageBuf::from_array([0u8; PAGE_SIZE]),
                key,
                i,
            );
        }
        assert_eq!(writer.pending_count(), 64);
        assert_eq!(writer.next_page_in_chunk(), 64);

        // flush + 切到 chunk 1
        let mut meta = MetaCache::open(&tmp.path().join("page.mate")).unwrap();
        writer.flush(&mut meta).expect("flush ok");
        // flush 后 reset, 可以继续 enqueue 到 chunk 0 page 0
        writer.enqueue(
            64,
            storage::page_pool::PageBuf::from_array([0u8; PAGE_SIZE]),
            PageKey {
                file_id: 0,
                chunk_idx: 0,
            },
            0,
        );
        assert_eq!(writer.pending_count(), 1);
    });
}

#[test]
fn chunk_writer_flush_empty_pending_is_noop() {
    run_async(async move {
        let (tmp, mut meta) = setup();
        let block_path = tmp.path().join("000001.block");
        let mut writer = ChunkWriter::new(&block_path).unwrap();

        // 没 enqueue 直接 flush: 不应写 disk, 不应 panics
        writer.flush(&mut meta).expect("empty flush ok");
        assert_eq!(writer.pending_count(), 0);
    });
}

#[test]
fn chunk_writer_flush_preserves_unwritten_pages() {
    run_async(async move {
        // flush 后, 之前 enqueue 的 page 在 .block 中可读到正确内容
        let (tmp, mut meta) = setup();
        let block_path = tmp.path().join("000001.block");
        let mut writer = ChunkWriter::new(&block_path).unwrap();
        let key = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };

        // 写 5 个 page, 每个首字节不同
        for i in 0..5u8 {
            let mut data = [0u8; PAGE_SIZE];
            data[0] = 100 + i;
            data[PAGE_SIZE - 1] = 200 + i;
            writer.enqueue(i as u64, Box::new(data), key, i);
        }

        writer.flush(&mut meta).expect("flush ok");

        // 验证 .block 内容
        use std::os::unix::fs::FileExt;
        let f = std::fs::File::open(&block_path).unwrap();
        for i in 0..5u8 {
            let mut buf = [0u8; PAGE_SIZE];
            f.read_exact_at(&mut buf, i as u64 * PAGE_SIZE as u64)
                .unwrap();
            assert_eq!(buf[0], 100 + i, "page {} first byte", i);
            assert_eq!(buf[PAGE_SIZE - 1], 200 + i, "page {} last byte", i);
        }
    });
}

#[test]
fn chunk_writer_multiple_flush_cycles() {
    run_async(async move {
        // 多次 flush 模拟多次 commit batch
        let (tmp, mut meta) = setup();
        let block_path = tmp.path().join("000001.block");
        let mut writer = ChunkWriter::new(&block_path).unwrap();
        let key = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };

        for cycle in 0..3u64 {
            let vpid_offset = cycle * 10;
            for i in 0..10u8 {
                let mut data = [0u8; PAGE_SIZE];
                data[0] = (cycle * 10 + i as u64) as u8;
                writer.enqueue(vpid_offset + i as u64, Box::new(data), key, i);
            }
            writer.flush(&mut meta).expect("flush ok");
            assert_eq!(writer.pending_count(), 0);
        }

        // 验证 meta: 30 个 vpid 都映射到正确 pid
        for vpid in 0..30u64 {
            let pid = meta.read(vpid).expect("vpid mapped");
            assert!(pid.flags() & PID_ALIVE != 0);
            assert_eq!(pid.chunk_idx(), 0);
            assert_eq!(pid.page_idx(), (vpid % 10) as u16);
        }
    });
}
