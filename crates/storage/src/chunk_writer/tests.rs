use super::chunk_buf::ChunkBuf;
use super::*;
use crate::types::{BLOCK_SIZE, CHUNK_SIZE, DEFAULT_DB_ID, PAGE_SIZE, PageKey};

#[test]
fn chunk_buf_write_page_offset() {
    let mut c = ChunkBuf::new(PAGE_SIZE);
    let data = [42u8; PAGE_SIZE];
    c.write_page(3, &data);
    assert_eq!(c.page_count, 1);
    assert_eq!(c.data[PAGE_SIZE * 3], 42);
    // 其他 page 仍是 0
    assert_eq!(c.data[0], 0);
}

#[test]
fn nowchunks_chunk_isolation() {
    let mut nc = NowChunks::new();
    let k1 = PageKey {
        file_id: 0,
        chunk_idx: 0,
    };
    let k2 = PageKey {
        file_id: 0,
        chunk_idx: 1,
    };
    nc.write_page(k1, 0, [1u8; PAGE_SIZE]);
    nc.write_page(k2, 0, [2u8; PAGE_SIZE]);
    assert_eq!(nc.peek_chunk(k1).unwrap()[0], 1);
    assert_eq!(nc.peek_chunk(k2).unwrap()[0], 2);
}

#[test]
fn write_queue_mark_completed_idempotent() {
    let mut wq = WriteQueue::new();
    let k = PageKey {
        file_id: 0,
        chunk_idx: 0,
    };
    let h = WriteHandle::new(k, vec![0u8; CHUNK_SIZE]);
    wq.enqueue(h);
    wq.mark_completed(k);
    wq.mark_completed(k); // 第二次: 没效果 (already removed)
    let drained = wq.drain_completed();
    assert_eq!(drained.len(), 1);
}

// =====================================================================
// ⭐ T12.10: ChunkWriter per-(db, file_id) 测试
// =====================================================================

#[test]
fn chunk_writer_register_per_db_paths() {
    let tmp = tempfile::tempdir().unwrap();
    let default_path = tmp.path().join("000001.block");
    std::fs::File::create(&default_path).unwrap();
    let mut writer = ChunkWriter::new(&default_path).unwrap();

    // 默认 db=0 + file_id=0 注册
    assert_eq!(writer.registered_files(), vec![(DEFAULT_DB_ID, 0)]);

    // 注册 db=1 的 file_id=0
    let db1_path = tmp.path().join("db1_000001.block");
    writer.register_db_block(1, 0, db1_path.clone()).unwrap();
    assert_eq!(writer.registered_files(), vec![(0, 0), (1, 0)]);

    // 注册 db=0 的 file_id=1 (替换)
    let db0_f1_path = tmp.path().join("db0_file1.block");
    writer.register_db_block(0, 1, db0_f1_path).unwrap();
    assert_eq!(writer.registered_files().len(), 3);

    // block_dir 仍兼容返回 default db 路径
    assert_eq!(writer.block_dir(), default_path.parent().unwrap());
}

#[test]
fn chunk_writer_register_db_block_creates_file() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("db_new/000001.block");
    assert!(!db_path.exists(), "path 不应预先存在");

    let default_path = tmp.path().join("default.block");
    std::fs::File::create(&default_path).unwrap();
    let mut writer = ChunkWriter::new(&default_path).unwrap();

    // 注册新 db 路径, 应自动创建并预分配 10MB
    writer.register_db_block(2, 0, db_path.clone()).unwrap();
    assert!(db_path.exists(), "register 应创建 .block 文件");
    let size = std::fs::metadata(&db_path).unwrap().len();
    assert_eq!(size, BLOCK_SIZE as u64, "register 应预分配 10MB");
}

#[test]
fn chunk_writer_register_db_block_preserves_existing() {
    // 已存在的 .block 文件不应被 truncate 清空
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("db_existing.block");
    std::fs::File::create(&db_path).unwrap();
    std::fs::write(&db_path, b"important data").unwrap();

    let default_path = tmp.path().join("default.block");
    std::fs::File::create(&default_path).unwrap();
    let mut writer = ChunkWriter::new(&default_path).unwrap();
    writer.register_db_block(3, 0, db_path.clone()).unwrap();

    let content = std::fs::read(&db_path).unwrap();
    // truncate(false) → 内容应保留 (但会被 set_len 拉长到 10MB)
    let prefix = &content[..14];
    assert_eq!(prefix, b"important data", "register 不应清空已存在内容");
}
