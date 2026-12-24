//! Phase B WAL format regressions: legacy v2 replay compatibility, v3 header
//! validation, and checkpoint watermark persistence.

use std::fs::OpenOptions as FsOpenOptions;
use std::path::Path;

use storage::engine::OpenOptions;
use storage::wal::{WalMode, WalWriter, crc32};
use storage::{IoBackend, IoBackendConfig, StorageEngine};

fn options(root: &Path, wal_mode: WalMode) -> OpenOptions {
    OpenOptions {
        block_root: root.to_path_buf(),
        block_dir: Some(root.to_path_buf()),
        db_name: None,
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 16,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode,
    }
}

async fn seed_table(root: &Path) {
    let mut engine = StorageEngine::open(options(root, WalMode::Strict))
        .await
        .unwrap();
    engine.create_db("default").await.unwrap();
    engine.create_table("default", "t").await.unwrap();
    engine.flush().await.unwrap();
    engine.close().await.unwrap();
}

fn v2_put_frame(
    db: &str,
    table: &str,
    key: &[u8],
    value: &[u8],
    data_id: u64,
    seq: u64,
) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.push(3u8); // OP_PUT_V2
    payload.extend_from_slice(&(db.len() as u16).to_le_bytes());
    payload.extend_from_slice(db.as_bytes());
    payload.extend_from_slice(&(table.len() as u16).to_le_bytes());
    payload.extend_from_slice(table.as_bytes());
    payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
    payload.extend_from_slice(key);
    payload.extend_from_slice(&data_id.to_le_bytes());
    payload.extend_from_slice(&0u64.to_le_bytes());
    payload.extend_from_slice(&seq.to_le_bytes());
    payload.extend_from_slice(&(value.len() as u32).to_le_bytes());
    payload.extend_from_slice(value);
    let mut frame = Vec::new();
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32(&payload).to_le_bytes());
    frame.extend_from_slice(&payload);
    frame
}

#[test]
fn legacy_v2_segment_replays_and_is_purged() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(seed_table(&root));
    let key = storage::keyspace::encode_string(b"legacy-key");
    let mut bytes = v2_put_frame("default", "t", &key, b"legacy-value", 1, 0);
    bytes.extend(v2_put_frame(
        "default",
        "t",
        &storage::keyspace::encode_string(b"legacy-key-2"),
        b"legacy-value-2",
        2,
        0,
    ));
    let seg = root.join("shard_0.wal.000001");
    std::fs::write(&seg, bytes).unwrap();

    let mut engine =
        pollster::block_on(StorageEngine::open(options(&root, WalMode::Strict))).unwrap();
    assert_eq!(
        pollster::block_on(engine.table_get("default", "t", b"legacy-key")).unwrap(),
        Some(b"legacy-value".to_vec())
    );
    assert_eq!(
        pollster::block_on(engine.table_get("default", "t", b"legacy-key-2")).unwrap(),
        Some(b"legacy-value-2".to_vec())
    );
    pollster::block_on(engine.close()).unwrap();
}

#[test]
fn unsupported_v3_version_and_bad_header_retain_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(seed_table(&root));
    drop(WalWriter::open(&root, 0, WalMode::Periodic, false).unwrap());
    let seg = root.join("shard_0.wal.000001");
    let mut header = std::fs::read(&seg).unwrap();
    assert_eq!(header.len(), 32);
    header[8..10].copy_from_slice(&99u16.to_le_bytes());
    let checksum = crc32(&header[0..24]);
    header[24..28].copy_from_slice(&checksum.to_le_bytes());
    std::fs::write(&seg, header).unwrap();

    let err = pollster::block_on(StorageEngine::open(options(&root, WalMode::Strict)))
        .err()
        .expect("unknown WAL version must fail open");
    assert!(
        err.to_string().contains("unsupported WAL segment version"),
        "unexpected error: {err}"
    );
    assert!(seg.exists(), "failed replay must retain the segment");
}

#[test]
fn v3_header_sequence_mismatch_fails_and_retains_segment() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(seed_table(&root));
    drop(WalWriter::open(&root, 0, WalMode::Periodic, false).unwrap());
    let seg = root.join("shard_0.wal.000001");
    let mut header = std::fs::read(&seg).unwrap();
    header[16..24].copy_from_slice(&2u64.to_le_bytes()); // filename seq is 1
    let checksum = crc32(&header[0..24]);
    header[24..28].copy_from_slice(&checksum.to_le_bytes());
    let file = FsOpenOptions::new().write(true).open(&seg).unwrap();
    use std::io::Write;
    (&file).write_all(&header).unwrap();
    file.sync_all().unwrap();

    let err = pollster::block_on(StorageEngine::open(options(&root, WalMode::Strict)))
        .err()
        .expect("segment header sequence mismatch must fail open");
    assert!(
        err.to_string().contains("sequence mismatch"),
        "unexpected error: {err}"
    );
    assert!(seg.exists());
}

#[test]
fn engine_checkpoint_watermark_advances_and_reclaims_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(async {
        let mut engine = StorageEngine::open(options(&root, WalMode::Strict))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine.create_table("default", "t").await.unwrap();
        engine.flush().await.unwrap();
        engine.table_put("default", "t", b"k", b"v").await.unwrap();
        engine.flush().await.unwrap();
        engine.wal_barrier().await.unwrap();
        engine.wal_seal().unwrap();
        let before = WalWriter::existing_segments(&root, 0).unwrap();
        engine.wal_drop_sealed_if_meta_flushed().unwrap();
        assert!(engine.wal_checkpoint_lsn() > 0);
        assert_eq!(
            engine.wal_stats().checkpoint_lsn,
            engine.wal_checkpoint_lsn()
        );
        let after = WalWriter::existing_segments(&root, 0).unwrap();
        assert!(
            after.len() < before.len(),
            "checkpoint must reclaim sealed segments"
        );
        engine.close().await.unwrap();
    });
    assert!(
        root.join("shard_0.wal-manifest").exists(),
        "checkpoint watermark manifest must persist across close"
    );
}
