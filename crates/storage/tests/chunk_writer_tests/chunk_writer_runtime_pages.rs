use super::helpers::{expected_pid_flags, runtime_page, setup};
use super::*;

#[test]
fn chunk_writer_runtime_page_sizes_roundtrip_and_pid_flags() {
    for page_size in [4 * 1024, 8 * 1024, PAGE_SIZE, 32 * 1024] {
        let (tmp, mut meta) = setup();
        let block_path = tmp.path().join("000001.block");
        let mut writer = ChunkWriter::new(&block_path).unwrap();
        let key = PageKey {
            file_id: 0,
            chunk_idx: 2,
        };
        let pages: Vec<_> = (0..3).map(|i| runtime_page(page_size, 40 + i)).collect();

        for (page_idx, page) in pages.iter().enumerate() {
            writer
                .enqueue_sized(page_idx as u64, page.clone().into(), key, page_idx as u16)
                .unwrap();
        }
        assert_eq!(writer.current_page_size(), page_size);
        assert_eq!(writer.current_capacity(), pages_per_chunk_for(page_size));
        writer.flush(&mut meta).unwrap();

        let file = std::fs::File::open(&block_path).unwrap();
        for (page_idx, expected) in pages.iter().enumerate() {
            let vpid = page_idx as u64;
            let pid = meta.read(vpid).expect("runtime-sized vpid mapped");
            assert_eq!(pid.file_id(), key.file_id);
            assert_eq!(pid.chunk_idx(), key.chunk_idx);
            assert_eq!(pid.page_idx(), page_idx as u16);
            assert_eq!(pid_page_size(&pid), page_size);
            assert_eq!(pid.flags(), expected_pid_flags(page_size));
            assert_eq!(
                pid_to_offset(&pid),
                key.chunk_idx as u64 * CHUNK_SIZE as u64 + page_idx as u64 * page_size as u64
            );

            let mut actual = vec![0u8; page_size];
            file.read_exact_at(&mut actual, pid_to_offset(&pid))
                .unwrap();
            assert_eq!(actual.as_slice(), expected.as_slice());
        }
    }
}

#[test]
fn chunk_writer_runtime_page_sizes_full_chunk_then_next_chunk() {
    for page_size in [4 * 1024, 8 * 1024, PAGE_SIZE, 32 * 1024] {
        let (tmp, mut meta) = setup();
        let block_path = tmp.path().join("000001.block");
        let mut writer = ChunkWriter::new(&block_path).unwrap();
        let key0 = PageKey {
            file_id: 0,
            chunk_idx: 0,
        };
        let capacity = pages_per_chunk_for(page_size);

        for page_idx in 0..capacity {
            writer
                .enqueue_sized(
                    page_idx as u64,
                    runtime_page(page_size, page_idx as u8).into(),
                    key0,
                    page_idx as u16,
                )
                .unwrap();
        }
        assert_eq!(writer.pending_count(), capacity);
        assert_eq!(writer.next_page_in_chunk(), capacity);
        assert_eq!(writer.current_capacity(), capacity);

        let err = writer
            .enqueue_sized(
                capacity as u64,
                runtime_page(page_size, 0xEE).into(),
                key0,
                capacity as u16,
            )
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("capacity"));
        assert_eq!(writer.pending_count(), capacity);
        writer.flush(&mut meta).unwrap();

        let key1 = PageKey {
            file_id: 0,
            chunk_idx: 1,
        };
        writer
            .enqueue_sized(
                capacity as u64,
                runtime_page(page_size, 0x77).into(),
                key1,
                0,
            )
            .unwrap();
        writer.flush(&mut meta).unwrap();

        let last = meta.read((capacity - 1) as u64).unwrap();
        assert_eq!(last.chunk_idx(), 0);
        assert_eq!(last.page_idx(), (capacity - 1) as u16);
        assert_eq!(last.flags(), expected_pid_flags(page_size));
        assert_eq!(pid_to_offset(&last), CHUNK_SIZE as u64 - page_size as u64);

        let next = meta.read(capacity as u64).unwrap();
        assert_eq!(next.chunk_idx(), 1);
        assert_eq!(next.page_idx(), 0);
        assert_eq!(next.flags(), expected_pid_flags(page_size));
        assert_eq!(pid_to_offset(&next), CHUNK_SIZE as u64);

        let file = std::fs::File::open(&block_path).unwrap();
        let mut last_page = vec![0u8; page_size];
        file.read_exact_at(&mut last_page, pid_to_offset(&last))
            .unwrap();
        assert_eq!(last_page[0], (capacity - 1) as u8);
        assert_eq!(last_page[page_size / 2], ((capacity - 1) as u8) ^ 0x5A);
        assert_eq!(last_page[page_size - 1], ((capacity - 1) as u8) ^ 0xA5);
    }
}

#[test]
fn chunk_writer_rejects_mixed_page_sizes_and_early_chunk_switch() {
    let (tmp, mut meta) = setup();
    let block_path = tmp.path().join("000001.block");
    let mut writer = ChunkWriter::new(&block_path).unwrap();
    let key0 = PageKey {
        file_id: 0,
        chunk_idx: 0,
    };
    let key1 = PageKey {
        file_id: 0,
        chunk_idx: 1,
    };
    writer
        .enqueue_sized(0, runtime_page(4 * 1024, 0x11).into(), key0, 0)
        .unwrap();

    let mixed = writer
        .enqueue_sized(1, runtime_page(8 * 1024, 0x22).into(), key0, 1)
        .unwrap_err();
    assert_eq!(mixed.kind(), std::io::ErrorKind::InvalidInput);
    assert!(mixed.to_string().contains("homogeneous"));
    assert_eq!(writer.pending_count(), 1);
    assert_eq!(writer.current_page_size(), 4 * 1024);
    assert_eq!(writer.next_page_in_chunk(), 1);

    let switched = writer
        .enqueue_sized(1, runtime_page(4 * 1024, 0x33).into(), key1, 0)
        .unwrap_err();
    assert_eq!(switched.kind(), std::io::ErrorKind::InvalidInput);
    assert!(switched.to_string().contains("before flush"));
    assert_eq!(writer.pending_count(), 1);
    assert_eq!(writer.current_chunk_idx(), 0);

    writer.flush(&mut meta).unwrap();
    let mixed_after_flush = writer
        .enqueue_sized(1, runtime_page(PAGE_SIZE, 0x44).into(), key0, 1)
        .unwrap_err();
    assert_eq!(mixed_after_flush.kind(), std::io::ErrorKind::InvalidInput);
    assert!(mixed_after_flush.to_string().contains("homogeneous"));

    // 新 chunk 可以使用不同页长, 但同一 writer 内 chunk 0 仍保持 4 KiB.
    writer
        .enqueue_sized(1, runtime_page(8 * 1024, 0x55).into(), key1, 0)
        .unwrap();
    writer.flush(&mut meta).unwrap();
    assert_eq!(pid_page_size(&meta.read(0).unwrap()), 4 * 1024);
    assert_eq!(pid_page_size(&meta.read(1).unwrap()), 8 * 1024);
}
