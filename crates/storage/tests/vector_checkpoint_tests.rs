//! Checkpoint/WAL regressions for single-layer vector tables.

use std::collections::HashMap;
use std::path::Path;

use storage::engine::OpenOptions;
use storage::vector::{VectorMeta, VectorMetric, encode};
use storage::vector_table::{
    VectorIndexType, VectorTable, VectorTableError, VectorTableMeta, decode_meta_blob,
    encode_meta_blob,
};
use storage::wal::{WalMode, crc32};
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

fn vector_key(scope: &str, id: &str) -> Vec<u8> {
    format!("vec:{scope}:{id}").into_bytes()
}

async fn open_vector_engine(root: &Path, wal_mode: WalMode) -> StorageEngine {
    let mut engine = StorageEngine::open(options(root, wal_mode)).await.unwrap();
    engine.create_db("default").await.unwrap();
    engine
        .create_vector_table("default", "vectors", VectorIndexType::Flat)
        .await
        .unwrap();
    engine.flush().await.unwrap();
    engine
}

#[test]
fn vector_checkpoint_allows_sealed_wal_drop_and_extent_reuse() {
    pollster::block_on(async {
        let wal_tmp = tempfile::tempdir().unwrap();
        let mut engine = open_vector_engine(wal_tmp.path(), WalMode::Strict).await;
        let key = vector_key("docs", "seed");
        engine
            .vector_table_put("default", "vectors", &key, &payload(&[1.0, 0.0]))
            .await
            .unwrap();
        engine.wal_barrier().await.unwrap();
        engine.wal_seal().unwrap();
        engine.wal_drop_sealed_if_meta_flushed().unwrap();
        assert!(
            engine.wal_sealed_bytes() > 0,
            "uncheckpointed vector WAL must stay"
        );
        engine.flush().await.unwrap();
        engine.wal_drop_sealed_if_meta_flushed().unwrap();
        assert_eq!(
            engine.wal_sealed_bytes(),
            0,
            "checkpointed vector table must release sealed WAL"
        );
        engine.close().await.unwrap();

        let extent_tmp = tempfile::tempdir().unwrap();
        let mut engine = open_vector_engine(extent_tmp.path(), WalMode::Off).await;
        let key_a = vector_key("docs", "a");
        let key_b = vector_key("docs", "b");
        engine
            .vector_table_put("default", "vectors", &key_a, &payload(&[1.0, 0.0]))
            .await
            .unwrap();
        engine
            .vector_table_put("default", "vectors", &key_b, &payload(&[0.0, 1.0]))
            .await
            .unwrap();
        engine.flush().await.unwrap();
        engine
            .vector_table_delete("default", "vectors", &key_a)
            .await
            .unwrap();
        engine.flush().await.unwrap();
        engine.compact_vector_tables(20).await.unwrap();
        let free = engine
            .vector_table_meta("default", "vectors")
            .unwrap()
            .free_extents[0];
        // Explicit flush commits metadata and marks free extents reusable.
        engine.flush().await.unwrap();
        let key_c = vector_key("docs", "c");
        engine
            .vector_table_put("default", "vectors", &key_c, &payload(&[0.2, 0.3]))
            .await
            .unwrap();
        engine.flush_vector_tables().await.unwrap();
        let meta = engine.vector_table_meta("default", "vectors").unwrap();
        let reused = meta.extents.last().unwrap().extent;
        assert_eq!(
            (reused.file_id, reused.start_chunk),
            (free.file_id, free.start_chunk),
            "durable free extent should be reused after checkpoint"
        );
        engine.close().await.unwrap();
    });
}

#[test]
fn off_reopen_replays_and_purges_stale_wal_before_switching_back() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut engine = open_vector_engine(root, WalMode::Strict).await;
        let key_a = vector_key("docs", "a");
        let key_b = vector_key("docs", "b");
        let old = payload(&[1.0, 0.0]);
        engine
            .vector_table_put("default", "vectors", &key_a, &old)
            .await
            .unwrap();
        engine
            .vector_table_put("default", "vectors", &key_b, &old)
            .await
            .unwrap();
        engine.wal_barrier().await.unwrap();
        engine.flush().await.unwrap();

        let stale_a = payload(&[2.0, 0.0]);
        let stale_b = payload(&[3.0, 0.0]);
        engine
            .vector_table_put("default", "vectors", &key_a, &stale_a)
            .await
            .unwrap();
        engine
            .vector_table_put("default", "vectors", &key_a, &payload(&[4.0, 0.0]))
            .await
            .unwrap();
        engine
            .vector_table_put("default", "vectors", &key_b, &stale_b)
            .await
            .unwrap();
        engine
            .vector_table_put("default", "vectors", &key_b, &payload(&[5.0, 0.0]))
            .await
            .unwrap();
        engine.wal_barrier().await.unwrap();
        std::mem::forget(engine);

        // Off reopen must still absorb and purge the stale WAL segments.
        let mut engine = StorageEngine::open(options(root, WalMode::Off))
            .await
            .unwrap();
        engine
            .ensure_vector_table_loaded("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        assert_eq!(
            engine
                .vector_table_get("default", "vectors", &key_a)
                .await
                .unwrap(),
            Some(payload(&[4.0, 0.0]))
        );
        assert!(
            !root.join("shard_0.wal.000001").exists(),
            "stale WAL segments must be purged after replay"
        );
        engine
            .vector_table_delete("default", "vectors", &key_a)
            .await
            .unwrap();
        let new_b = payload(&[0.0, 7.0]);
        engine
            .vector_table_put("default", "vectors", &key_b, &new_b)
            .await
            .unwrap();
        engine.close().await.unwrap();

        let mut engine = StorageEngine::open(options(root, WalMode::Strict))
            .await
            .unwrap();
        engine
            .ensure_vector_table_loaded("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        assert_eq!(
            engine
                .vector_table_get("default", "vectors", &key_a)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            engine
                .vector_table_get("default", "vectors", &key_b)
                .await
                .unwrap(),
            Some(new_b)
        );
        engine.close().await.unwrap();
    });
}

#[test]
fn meta_blob_wal_seq_roundtrip_and_v1_compatibility() {
    let mut meta = VectorTableMeta::new(VectorIndexType::Flat);
    meta.dim = 3;
    meta.metric = Some(VectorMetric::L2);
    meta.next_vector_id = 11;
    meta.epoch = 9;
    meta.wal_seq = 42;
    let blob = encode_meta_blob(&meta);
    let decoded = decode_meta_blob(&blob).unwrap();
    assert_eq!(decoded, meta);

    // Rebuild a v1 blob by dropping the v2 wal_seq field and recomputing CRC.
    let mut v1 = blob[..52].to_vec();
    v1.extend_from_slice(&blob[60..blob.len() - 4]);
    v1[4..6].copy_from_slice(&1u16.to_le_bytes());
    let crc = crc32(&v1);
    v1.extend_from_slice(&crc.to_le_bytes());
    let decoded_v1 = decode_meta_blob(&v1).unwrap();
    assert_eq!(decoded_v1.wal_seq, 0);
    assert_eq!(decoded_v1.dim, meta.dim);
    assert_eq!(decoded_v1.metric, meta.metric);
    assert_eq!(decoded_v1.next_vector_id, meta.next_vector_id);
    assert_eq!(decoded_v1.epoch, meta.epoch);
}

#[test]
fn put_capacity_failure_is_atomic() {
    let tmp = tempfile::tempdir().unwrap();
    let meta = VectorTableMeta::new(VectorIndexType::Flat);
    let mut table =
        VectorTable::new_loaded(1, 4096, tmp.path().to_path_buf(), meta, HashMap::new());
    let oversized = payload(&vec![1.0_f32; 1_100_000]);
    let error = table.put(b"vec:docs:big", &oversized).unwrap_err();
    assert!(matches!(error, VectorTableError::ActiveFull));
    assert_eq!(table.meta.dim, 0);
    assert_eq!(table.meta.metric, None);
    assert_eq!(table.meta.next_vector_id, 1);
    assert_eq!(table.meta.wal_seq, 0);
    assert!(table.live.is_empty());
    assert_eq!(table.active_record_count, 0);
    assert_eq!(table.active_dead_count, 0);
}

#[test]
fn scan_paths_reject_vector_table() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = open_vector_engine(tmp.path(), WalMode::Off).await;
        let key = vector_key("docs", "a");
        engine
            .vector_table_put("default", "vectors", &key, &payload(&[1.0, 0.0]))
            .await
            .unwrap();

        let open_err = engine.open_table("default", "vectors").await.unwrap_err();
        assert!(
            open_err.to_string().contains("vector table"),
            "unexpected open error: {open_err}"
        );
        let mut rows = Vec::new();
        let scan_err = engine
            .table_scan_rows_local("default", "vectors", 0, &mut rows)
            .await
            .unwrap_err();
        assert!(
            scan_err.to_string().contains("vector table"),
            "unexpected scan error: {scan_err}"
        );
        assert!(!scan_err.to_string().contains("bad page type"));
        engine.close().await.unwrap();
    });
}

#[test]
fn vector_wal_replay_error_retains_segment_across_retries() {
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
        engine.close().await.unwrap();

        let mut wal = storage::wal::WalWriter::open(root, 0, WalMode::Strict, false).unwrap();
        wal.append_vector_put(
            "default",
            "vectors",
            &vector_key("docs", "a"),
            &payload(&[1.0, 0.0]),
            1,
            Some(1),
            1,
        )
        .unwrap();
        wal.append_vector_put(
            "default",
            "vectors",
            &vector_key("docs", "b"),
            b"not-a-valid-vector",
            2,
            Some(1),
            2,
        )
        .unwrap();
        wal.append_vector_put(
            "default",
            "vectors",
            &vector_key("docs", "c"),
            &payload(&[0.0, 1.0]),
            3,
            Some(1),
            3,
        )
        .unwrap();
        wal.flush_and_sync().await.unwrap();
        drop(wal);
        let segments = storage::wal::WalWriter::existing_segments(root, 0).unwrap();
        assert!(!segments.is_empty());

        let first = StorageEngine::open(options(root, WalMode::Off)).await;
        assert!(first.is_err(), "corrupt vector WAL record must fail open");
        assert!(
            segments.iter().all(|path| path.exists()),
            "failed replay must retain WAL segments"
        );

        let second = StorageEngine::open(options(root, WalMode::Off)).await;
        assert!(
            second.is_err(),
            "retry must not skip the failed record or purge its segment"
        );
        assert!(
            segments.iter().all(|path| path.exists()),
            "retry failure must keep segments for a later retry"
        );
    });
}

#[test]
fn dropped_segment_table_state_does_not_break_vector_recreate_maintenance() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(options(tmp.path(), WalMode::Off))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine.create_table("default", "mixed").await.unwrap();
        for i in 0..65u32 {
            engine
                .table_put("default", "mixed", &i.to_le_bytes(), b"value")
                .await
                .unwrap();
        }
        for i in 0..65u32 {
            engine
                .table_delete("default", "mixed", &i.to_le_bytes())
                .await
                .unwrap();
        }
        engine.drop_table_sql("default", "mixed").await.unwrap();
        engine
            .create_vector_table("default", "mixed", VectorIndexType::Flat)
            .await
            .unwrap();
        engine.flush().await.unwrap();
        engine
            .run_segment_maintenance()
            .await
            .expect("stale segment maintenance state must be cleared on drop");
        engine.close().await.unwrap();
    });
}
