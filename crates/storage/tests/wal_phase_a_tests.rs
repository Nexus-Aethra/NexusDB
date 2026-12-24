//! Phase A WAL replay integrity regressions: strict torn-tail/corruption
//! classification, segment-sequence continuity, and segment retention.

use std::fs::OpenOptions as FsOpenOptions;
use std::path::Path;

use storage::engine::OpenOptions;
use storage::wal::{WalMode, WalWriter};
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

fn append_key(writer: &mut WalWriter, index: u64) {
    let key = format!("k{index}");
    let value = format!("value-{index}");
    let encoded = storage::keyspace::encode_string(key.as_bytes());
    writer
        .append_put_v2(
            "default",
            "t",
            &encoded,
            value.as_bytes(),
            index + 1,
            0,
            index,
        )
        .unwrap();
}

/// Append records until at least `min_segments` segments exist and the final
/// segment is non-empty (i.e. the last record was not rolled into a new empty
/// current segment). Returns the number of keys written.
fn build_segments(root: &Path, min_segments: usize, limit: u64) -> u64 {
    let mut writer =
        WalWriter::open_with_segment_limit(root, 0, WalMode::Periodic, false, limit).unwrap();
    let mut index = 0u64;
    loop {
        append_key(&mut writer, index);
        pollster::block_on(writer.flush_and_sync()).unwrap();
        index += 1;
        let segs = WalWriter::existing_segments(root, 0).unwrap();
        // A v3 segment always has a 32-byte header; the final segment must
        // also carry at least one record so tail truncation hits a record.
        let last_nonempty = segs
            .last()
            .and_then(|path| std::fs::metadata(path).ok())
            .is_some_and(|meta| meta.len() > 32);
        if segs.len() >= min_segments && last_nonempty {
            return index;
        }
        assert!(index < 500, "could not build {min_segments} WAL segments");
    }
}

fn truncate_tail(path: &Path, bytes: u64) {
    let len = std::fs::metadata(path).unwrap().len();
    assert!(len > bytes);
    let file = FsOpenOptions::new().write(true).open(path).unwrap();
    file.set_len(len - bytes).unwrap();
    file.sync_all().unwrap();
}

fn flip_last_byte(path: &Path) {
    let mut bytes = std::fs::read(path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    std::fs::write(path, bytes).unwrap();
}

#[test]
fn torn_tail_is_allowed_only_on_final_segment() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(seed_table(&root));
    let key_count = build_segments(&root, 2, 180);
    let segments = WalWriter::existing_segments(&root, 0).unwrap();
    assert!(segments.len() >= 2);
    truncate_tail(segments.last().unwrap(), 3);

    let mut engine =
        pollster::block_on(StorageEngine::open(options(&root, WalMode::Strict))).unwrap();
    for i in 0..key_count - 1 {
        let key = format!("k{i}");
        let expected = format!("value-{i}");
        let got = pollster::block_on(engine.table_get("default", "t", key.as_bytes())).unwrap();
        assert_eq!(
            got,
            Some(expected.into_bytes()),
            "key {key} lost after final-segment torn-tail replay"
        );
    }
    let last_key = format!("k{}", key_count - 1);
    let got = pollster::block_on(engine.table_get("default", "t", last_key.as_bytes())).unwrap();
    assert_eq!(got, None, "torn record must not be partially applied");

    // A successful replay purges old segments and starts a fresh empty one.
    let remaining = WalWriter::existing_segments(&root, 0).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(std::fs::metadata(&remaining[0]).unwrap().len(), 32);
    pollster::block_on(engine.close()).unwrap();
}

#[test]
fn torn_tail_in_non_final_segment_fails_and_retains_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(seed_table(&root));
    build_segments(&root, 2, 180);
    let segments = WalWriter::existing_segments(&root, 0).unwrap();
    assert!(segments.len() >= 2);
    truncate_tail(&segments[0], 3);

    let err = pollster::block_on(StorageEngine::open(options(&root, WalMode::Strict)))
        .err()
        .expect("torn tail in a non-final segment must fail open");
    assert!(
        err.to_string().contains("torn tail in non-final segment")
            || err.to_string().contains("corrupt at offset"),
        "unexpected error: {err}"
    );
    assert!(
        segments.iter().all(|path| path.exists()),
        "failed replay must retain every WAL segment"
    );
}

#[test]
fn crc_corruption_in_final_segment_fails_and_retains_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(seed_table(&root));
    build_segments(&root, 1, 1 << 20);
    let segments = WalWriter::existing_segments(&root, 0).unwrap();
    assert_eq!(segments.len(), 1);
    flip_last_byte(&segments[0]);

    let err = pollster::block_on(StorageEngine::open(options(&root, WalMode::Strict)))
        .err()
        .expect("complete frame with bad CRC must fail open");
    assert!(
        err.to_string().contains("corrupt at offset"),
        "unexpected error: {err}"
    );
    assert!(segments.iter().all(|path| path.exists()));
}

#[test]
fn crc_corruption_in_older_segment_fails_and_retains_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(seed_table(&root));
    build_segments(&root, 2, 180);
    let segments = WalWriter::existing_segments(&root, 0).unwrap();
    assert!(segments.len() >= 2);
    flip_last_byte(&segments[0]);

    let err = pollster::block_on(StorageEngine::open(options(&root, WalMode::Strict)))
        .err()
        .expect("corrupt older segment must fail open");
    assert!(
        err.to_string().contains("corrupt at offset"),
        "unexpected error: {err}"
    );
    assert!(segments.iter().all(|path| path.exists()));
}

#[test]
fn segment_sequence_gap_fails_and_retains_remaining_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(seed_table(&root));
    build_segments(&root, 3, 180);
    let segments = WalWriter::existing_segments(&root, 0).unwrap();
    assert!(segments.len() >= 3);
    std::fs::remove_file(&segments[1]).unwrap();
    let remaining: Vec<_> = WalWriter::existing_segments(&root, 0).unwrap();
    assert!(!remaining.contains(&segments[1]));

    let err = pollster::block_on(StorageEngine::open(options(&root, WalMode::Strict)))
        .err()
        .expect("segment sequence gap must fail open");
    assert!(
        err.to_string().contains("missing WAL segment"),
        "unexpected error: {err}"
    );
    assert!(remaining.iter().all(|path| path.exists()));
}
