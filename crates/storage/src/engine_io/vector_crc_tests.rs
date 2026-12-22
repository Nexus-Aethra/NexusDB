use crate::engine::StorageEngine;
use crate::segment_store::{REC_FLAG_PAYLOAD_CRC, REC_KIND_VALUE, RECORD_HEADER_SIZE};
use crate::types::KV_TAG_VEC;

fn open_engine(dir: &std::path::Path) -> StorageEngine {
    let opts = crate::engine::OpenOptions {
        block_root: dir.to_path_buf(),
        block_dir: None,
        db_name: Some("default".to_string()),
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: crate::types::IoBackend::StdFs,
        io_config: crate::types::IoBackendConfig::default(),
        wal_mode: crate::wal::WalMode::default(),
    };
    let mut engine = pollster::block_on(StorageEngine::open(opts)).unwrap();
    pollster::block_on(engine.create_db("default")).unwrap();
    pollster::block_on(engine.create_table("default", "default")).unwrap();
    engine
}

#[test]
fn vector_put_enables_payload_crc_and_detects_corruption() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    let mut stored = vec![KV_TAG_VEC];
    stored.extend(crate::vector::encode(
        &crate::vector::VectorMeta::new(4),
        &[1.0, 2.0, 3.0, 4.0],
    ));
    pollster::block_on(engine.table_put("default", "default", b"v", &stored)).unwrap();
    pollster::block_on(engine.flush()).unwrap();

    let backend = engine.segment_backends.get("default").unwrap();
    let active_id = backend.segments.active_id();
    let records = backend.segments.scan_segment(active_id).unwrap();
    let (loc, header) = records
        .into_iter()
        .find(|(_, h)| h.kind == REC_KIND_VALUE)
        .expect("vector record");
    assert_ne!(
        header.flags & REC_FLAG_PAYLOAD_CRC,
        0,
        "vector 必须启用 payload CRC"
    );

    let path = backend
        .segments
        .dir()
        .join(format!("seg_{active_id:08}.dat"));
    use std::io::{Read, Seek, Write};
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let payload_offset = loc.offset as u64 + RECORD_HEADER_SIZE as u64;
    file.seek(std::io::SeekFrom::Start(payload_offset)).unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 0xff;
    file.seek(std::io::SeekFrom::Start(payload_offset)).unwrap();
    file.write_all(&byte).unwrap();
    file.flush().unwrap();
    drop(file);

    let err = pollster::block_on(engine.table_get("default", "default", b"v"))
        .expect_err("payload 比特翻转必须报错");
    assert!(
        err.to_string().to_ascii_lowercase().contains("crc"),
        "{err}"
    );
}
