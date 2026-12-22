//! Single-layer vector table storage tests.

use std::fs;
use std::path::{Path, PathBuf};

use storage::engine::OpenOptions;
use storage::table_directory::TableFormat;
use storage::vector::{VectorMeta, VectorMetric, encode};
use storage::vector_table::{VectorIndexType, VectorTableMeta};
use storage::wal::WalMode;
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
    payload_with_metric(values, VectorMetric::L2)
}

fn payload_with_metric(values: &[f32], metric: VectorMetric) -> Vec<u8> {
    let mut meta = VectorMeta::new(values.len() as u32);
    meta.metric = Some(metric);
    encode(&meta, values)
}

fn vector_key(scope: &str, id: &str) -> Vec<u8> {
    format!("vec:{scope}:{id}").into_bytes()
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                collect_files(&path, out);
            } else {
                out.push(path);
            }
        }
    }
}

fn assert_no_legacy_arena_files(root: &Path) {
    let mut files = Vec::new();
    collect_files(root, &mut files);
    for path in files {
        let name = path.file_name().unwrap().to_string_lossy();
        assert!(
            !name.contains("arena.wal"),
            "vector storage must not create a separate arena WAL: {}",
            path.display()
        );
        assert!(
            !path.components().any(|c| c.as_os_str() == "vector_arena"),
            "vector storage must not create a separate vector_arena directory: {}",
            path.display()
        );
    }
}

#[test]
fn single_layer_table_roundtrip_uses_block_extents_and_survives_reopen() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut engine = StorageEngine::open(options(root, WalMode::Off))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine
            .create_vector_table("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();

        let entry = engine
            .table_entry("default", "vectors")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            entry.table_format(),
            Some(TableFormat::Vector {
                index_type: VectorIndexType::Flat
            })
        );
        let root_page = engine.pager_mut().read(entry.root_vpid).await.unwrap();
        assert_eq!(page::page_type(&root_page), page::PageType::VectorMeta);

        let key_a = vector_key("docs", "a");
        let key_b = vector_key("docs", "b");
        let ref_a = engine
            .vector_table_put("default", "vectors", &key_a, &payload(&[1.0, 0.0]))
            .await
            .unwrap();
        let ref_b = engine
            .vector_table_put("default", "vectors", &key_b, &payload(&[0.0, 1.0]))
            .await
            .unwrap();
        assert_eq!(ref_a.generation, 1);
        assert_eq!(ref_b.vector_id, ref_a.vector_id + 1);

        // Active records are visible before sealing.
        assert_eq!(
            engine
                .vector_table_get("default", "vectors", &key_a)
                .await
                .unwrap(),
            Some(payload(&[1.0, 0.0]))
        );

        engine.flush().await.unwrap();
        let meta = engine.vector_table_meta("default", "vectors").unwrap();
        assert_eq!(meta.extents.len(), 1);
        assert_eq!(meta.extents[0].record_count, 2);
        assert_eq!(meta.extents[0].dead_count, 0);
        let extent = meta.extents[0].extent;
        assert_eq!(extent.chunk_count, 4);
        assert!(extent.file_id >= storage::extent::EXTENT_FILE_ID_BASE);
        let extent_path = storage::extent::extent_file_path(root, extent.file_id);
        assert!(
            extent_path.exists(),
            "extent must live in an ordinary .block file"
        );
        assert_no_legacy_arena_files(root);

        // Snapshot exposes both entries and the active buffer is empty after seal.
        let snapshot = engine
            .vector_table_snapshot("default", "vectors", b"vec:docs:")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.entries.len(), 2);
        assert!(snapshot.active.is_empty());
        assert_eq!(snapshot.dim, 2);
        assert_eq!(snapshot.metric, Some(VectorMetric::L2));

        engine.close().await.unwrap();

        let mut engine = StorageEngine::open(options(root, WalMode::Off))
            .await
            .unwrap();
        engine
            .ensure_vector_table_loaded("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        assert_eq!(
            engine
                .vector_table_get("default", "vectors", &key_b)
                .await
                .unwrap(),
            Some(payload(&[0.0, 1.0]))
        );
        assert_eq!(
            engine
                .vector_table_live_count("default", "vectors")
                .unwrap(),
            2
        );
        engine.close().await.unwrap();
    });
}

#[test]
fn soft_delete_and_incremental_compaction_reclaim_dead_blocks() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut engine = StorageEngine::open(options(root, WalMode::Off))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine
            .create_vector_table("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();

        for i in 0..12u32 {
            let key = vector_key("docs", &format!("{i:02}"));
            let value = payload(&[i as f32, 1.0]);
            engine
                .vector_table_put("default", "vectors", &key, &value)
                .await
                .unwrap();
        }
        engine.flush().await.unwrap();
        let old_extent_id = engine
            .vector_table_meta("default", "vectors")
            .unwrap()
            .extents[0]
            .extent
            .extent_id;

        let mut deleted = 0;
        for i in (0..12u32).step_by(2) {
            let key = vector_key("docs", &format!("{i:02}"));
            let deleted_ref = engine
                .vector_table_delete("default", "vectors", &key)
                .await
                .unwrap();
            assert!(deleted_ref.is_some());
            deleted += 1;
        }
        assert_eq!(deleted, 6);
        engine.flush().await.unwrap();

        {
            let meta = engine.vector_table_meta("default", "vectors").unwrap();
            assert_eq!(meta.tombstones.len(), 6);
            assert_eq!(meta.extents.len(), 1);
            assert_eq!(meta.extents[0].dead_count, 6);
            assert_eq!(meta.extents[0].dead_ratio_percent(), 50);
        }

        let summary = engine.compact_vector_tables(20).await.unwrap();
        assert_eq!(summary.tables_compacted, 1);
        assert_eq!(summary.extents_rewritten, 1);
        assert_eq!(summary.records_rewritten, 6);
        assert_eq!(summary.dead_records_removed, 6);
        assert!(summary.bytes_reclaimed >= 4 * 1024 * 1024);

        let meta = engine.vector_table_meta("default", "vectors").unwrap();
        assert_eq!(meta.extents.len(), 1);
        assert_ne!(meta.extents[0].extent.extent_id, old_extent_id);
        assert_eq!(meta.extents[0].dead_count, 0);
        assert_eq!(
            engine.vector_table_live_count("default", "vectors"),
            Some(6)
        );
        for i in (0..12u32).step_by(2) {
            let key = vector_key("docs", &format!("{i:02}"));
            assert!(
                engine
                    .vector_table_get("default", "vectors", &key)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        for i in (1..12u32).step_by(2) {
            let key = vector_key("docs", &format!("{i:02}"));
            let got = engine
                .vector_table_get("default", "vectors", &key)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(got, payload(&[i as f32, 1.0]));
        }
        engine.close().await.unwrap();

        // Compaction result is durable across reopen.
        let mut engine = StorageEngine::open(options(root, WalMode::Off))
            .await
            .unwrap();
        engine
            .ensure_vector_table_loaded("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        assert_eq!(
            engine.vector_table_live_count("default", "vectors"),
            Some(6)
        );
        let key = vector_key("docs", "11");
        assert_eq!(
            engine
                .vector_table_get("default", "vectors", &key)
                .await
                .unwrap(),
            Some(payload(&[11.0, 1.0]))
        );
        engine.close().await.unwrap();
    });
}

#[test]
fn wal_replay_restores_unflushed_put_and_delete() {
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
        // Persist the catalog and vector meta before simulating a crash.
        engine.flush().await.unwrap();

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
        engine.wal_barrier().await.unwrap();
        engine
            .vector_table_delete("default", "vectors", &key_a)
            .await
            .unwrap();
        engine.wal_barrier().await.unwrap();

        // Simulated crash before any vector meta or active extent checkpoint.
        std::mem::forget(engine);

        let mut engine = StorageEngine::open(options(root, WalMode::Strict))
            .await
            .unwrap();
        engine
            .ensure_vector_table_loaded("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        assert!(
            engine
                .vector_table_get("default", "vectors", &key_a)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            engine
                .vector_table_get("default", "vectors", &key_b)
                .await
                .unwrap(),
            Some(payload(&[0.0, 1.0]))
        );
        engine.close().await.unwrap();
    });
}

#[test]
fn incoming_segment_table_is_upgraded_only_when_empty() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(options(tmp.path(), WalMode::Off))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine.create_table("default", "empty").await.unwrap();
        engine
            .ensure_vector_table_loaded("default", "empty", VectorIndexType::Flat)
            .await
            .unwrap();
        let entry = engine
            .table_entry("default", "empty")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            entry.table_format(),
            Some(TableFormat::Vector {
                index_type: VectorIndexType::Flat
            })
        );

        // A non-empty segment table must not be silently converted.
        engine.create_table("default", "mixed").await.unwrap();
        engine
            .table_put("default", "mixed", b"plain", b"value")
            .await
            .unwrap();
        let error = engine
            .ensure_vector_table_loaded("default", "mixed", VectorIndexType::Flat)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("non-vector segment data"));
        engine.close().await.unwrap();

        let _ = VectorTableMeta::new(VectorIndexType::Flat);
        let _ = payload_with_metric(&[1.0, 0.0], VectorMetric::InnerProduct);
    });
}

#[test]
fn corrupt_extent_payload_is_rejected() {
    use std::os::unix::fs::FileExt;

    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut engine = StorageEngine::open(options(root, WalMode::Off))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine
            .create_vector_table("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        let key = vector_key("docs", "a");
        engine
            .vector_table_put("default", "vectors", &key, &payload(&[1.0, 0.0]))
            .await
            .unwrap();
        engine.flush().await.unwrap();

        let extent = engine
            .vector_table_meta("default", "vectors")
            .unwrap()
            .extents[0]
            .extent;
        let path = storage::extent::extent_file_path(root, extent.file_id);
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let offset = storage::extent::extent_file_offset(&extent)
            + storage::extent::EXTENT_DATA_OFFSET as u64
            + storage::vector_table::VECTOR_RECORD_HEADER_LEN as u64
            + key.len() as u64;
        let mut byte = [0u8; 1];
        file.read_exact_at(&mut byte, offset).unwrap();
        byte[0] ^= 0x40;
        file.write_all_at(&byte, offset).unwrap();
        file.sync_data().unwrap();

        let error = engine
            .vector_table_get("default", "vectors", &key)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("crc") || error.to_string().contains("corrupt"),
            "unexpected error: {error}"
        );
        engine.close().await.unwrap();
    });
}
