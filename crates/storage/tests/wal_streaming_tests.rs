//! WAL streaming decoder and vector checkpoint regression tests.

use std::collections::HashSet;
use std::io::Cursor;
use std::path::{Path, PathBuf};

use storage::engine::OpenOptions;
use storage::vector::{VectorMeta, VectorMetric, encode};
use storage::vector_table::VectorIndexType;
use storage::wal::{
    WalMode, WalRecordStream, WalWriter, decode_records, decode_records_iter, scan_txn_commits,
};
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

fn payload(values: &[f32]) -> Vec<u8> {
    let mut meta = VectorMeta::new(values.len() as u32);
    meta.metric = Some(VectorMetric::L2);
    encode(&meta, values)
}

fn collect_stream(bytes: &[u8]) -> Vec<storage::wal::WalRecord> {
    let mut stream = WalRecordStream::new(Cursor::new(bytes));
    let mut out = Vec::new();
    while let Some(record) = stream.next_record().unwrap() {
        out.push(record);
    }
    out
}

fn sample_wal_bytes(root: &Path) -> (Vec<PathBuf>, Vec<u8>) {
    pollster::block_on(async {
        let mut writer = WalWriter::open(root, 0, WalMode::Periodic, false).unwrap();
        writer
            .append_put_v2("db", "tbl", b"k1", b"value-1", 1, 0, 1)
            .unwrap();
        writer.append_del_v2("db", "tbl", b"k2", 2, 0, 2).unwrap();
        writer.append_txn_commit("db", "tbl", 77, 3).unwrap();
        writer
            .append_vector_put("db", "vecs", b"vec:docs:a", &[9u8; 32], 5, Some(1), 4)
            .unwrap();
        writer.flush_and_sync().await.unwrap();
    });
    let segments = WalWriter::existing_segments(root, 0).unwrap();
    let bytes = std::fs::read(&segments[0]).unwrap();
    (segments, bytes)
}

#[test]
fn streaming_reader_and_commit_scan_match_slice_decoder() {
    let tmp = tempfile::tempdir().unwrap();
    let (_segments, bytes) = sample_wal_bytes(tmp.path());
    let expected = decode_records(&bytes);
    assert_eq!(expected.len(), 4);
    assert_eq!(decode_records_iter(&bytes).collect::<Vec<_>>(), expected);
    assert_eq!(collect_stream(&bytes), expected);

    let mut commits = HashSet::new();
    let summary = scan_txn_commits(Cursor::new(bytes.as_slice()), &mut commits).unwrap();
    assert_eq!(summary.end, storage::wal::WalSegmentEnd::CleanEof);
    assert_eq!(summary.format, storage::wal::WalFormat::V3);
    assert_eq!(commits, HashSet::from([77]));

    // Torn tail: both decoders stop at the same prefix without error.
    let truncated = &bytes[..bytes.len() - 7];
    let expected_prefix = decode_records(truncated);
    assert_eq!(collect_stream(truncated), expected_prefix);
    assert_eq!(
        decode_records_iter(truncated).collect::<Vec<_>>(),
        expected_prefix
    );

    // CRC corruption in a record: both stop before the damaged frame.
    let mut corrupted = bytes.clone();
    let header_len = 32usize;
    let first_len = header_len
        + 8
        + u32::from_le_bytes(bytes[header_len..header_len + 4].try_into().unwrap()) as usize;
    corrupted[first_len + 10] ^= 0xFF;
    let expected_corrupt = decode_records(&corrupted);
    assert_eq!(expected_corrupt.len(), 1);
    assert_eq!(collect_stream(&corrupted), expected_corrupt);

    // Corrupt huge length prefix must not allocate; stream ends cleanly.
    let huge = [0xFFu8; 8];
    assert!(collect_stream(&huge).is_empty());
}

#[test]
fn vector_checkpoint_flushes_state_and_releases_sealed_wal() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut engine = StorageEngine::open(options(root, WalMode::Strict))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine
            .create_vector_table("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        engine.flush().await.unwrap();

        let key = b"vec:docs:a";
        let value = payload(&[1.0, 0.0]);
        engine
            .vector_table_put("default", "vectors", key, &value)
            .await
            .unwrap();
        assert!(engine.has_pending_vector_checkpoint());
        engine.wal_barrier().await.unwrap();
        engine.wal_seal().unwrap();
        engine.wal_drop_sealed_if_meta_flushed().unwrap();
        assert!(
            engine.wal_sealed_bytes() > 0,
            "uncheckpointed vector writes keep sealed WAL"
        );

        assert!(engine.checkpoint_vector_tables().await.unwrap());
        assert!(!engine.has_pending_vector_checkpoint());
        assert_eq!(
            engine.wal_sealed_bytes(),
            0,
            "checkpoint must release sealed WAL"
        );
        assert!(
            !engine.checkpoint_vector_tables().await.unwrap(),
            "clean vector tables need no checkpoint"
        );
        std::mem::forget(engine);

        // WAL was released, so this checks the flushed pager/vector metadata.
        let mut engine = StorageEngine::open(options(root, WalMode::Strict))
            .await
            .unwrap();
        engine
            .ensure_vector_table_loaded("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        assert_eq!(
            engine
                .vector_table_get("default", "vectors", key)
                .await
                .unwrap(),
            Some(value)
        );
        engine.close().await.unwrap();
    });
}

#[test]
fn engine_replays_multiple_rotated_wal_segments_in_order() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut engine = StorageEngine::open(options(root, WalMode::Strict))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine.create_table("default", "t").await.unwrap();
        engine.flush().await.unwrap();
        engine.close().await.unwrap();

        let mut writer =
            WalWriter::open_with_segment_limit(root, 0, WalMode::Periodic, false, 96).unwrap();
        for i in 0..6u64 {
            let key = format!("k{i}");
            let value = format!("value-{i}");
            let encoded_key = storage::keyspace::encode_string(key.as_bytes());
            writer
                .append_put_v2("default", "t", &encoded_key, value.as_bytes(), i + 1, 0, i)
                .unwrap();
            writer.flush_and_sync().await.unwrap();
        }
        drop(writer);
        let segments = WalWriter::existing_segments(root, 0).unwrap();
        assert!(
            segments.len() >= 2,
            "expected rotated segments, got {}",
            segments.len()
        );

        let mut engine = StorageEngine::open(options(root, WalMode::Strict))
            .await
            .unwrap();
        for i in 0..6u64 {
            let key = format!("k{i}");
            let expected = format!("value-{i}");
            assert_eq!(
                engine
                    .table_get("default", "t", key.as_bytes())
                    .await
                    .unwrap(),
                Some(expected.into_bytes()),
                "key {key} was not replayed across rotated segments"
            );
        }
        engine.close().await.unwrap();
    });
}
