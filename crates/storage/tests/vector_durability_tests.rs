//! Regression tests for vector-table WAL replay and extent durability.
//!
//! These tests cover crash-consistency bugs found during pre-merge review:
//! - sealed WAL segments must not be dropped before vector metadata checkpoints;
//! - replay must skip already-checkpointed records and tombstoned incarnations;
//! - compaction-released extents must not be reused before metadata durability;
//! - read-only vector operations must not upgrade segment tables.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use storage::engine::OpenOptions;
use storage::table_directory::TableFormat;
use storage::vector::{VectorMeta, VectorMetric, VectorRef, encode};
use storage::vector_table::{VectorIndexType, VectorTable, VectorTableMeta};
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
    let mut meta = VectorMeta::new(values.len() as u32);
    meta.metric = Some(VectorMetric::L2);
    encode(&meta, values)
}

fn vector_key(scope: &str, id: &str) -> Vec<u8> {
    format!("vec:{scope}:{id}").into_bytes()
}

fn assert_no_legacy_arena_files(root: &Path) {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, out);
                } else {
                    out.push(path);
                }
            }
        }
    }
    let mut files = Vec::new();
    walk(root, &mut files);
    for path in files {
        let name = path.file_name().unwrap().to_string_lossy();
        assert!(
            !name.contains("arena.wal")
                && !path.components().any(|c| c.as_os_str() == "vector_arena"),
            "unexpected legacy arena file: {}",
            path.display()
        );
    }
}

#[test]
fn sealed_wal_is_not_dropped_before_vector_checkpoint() {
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

        let key = vector_key("docs", "a");
        let value = payload(&[1.0, 0.0]);
        engine
            .vector_table_put("default", "vectors", &key, &value)
            .await
            .unwrap();
        engine.wal_barrier().await.unwrap();
        engine.wal_seal().unwrap();
        // The pager itself is clean, but the vector active buffer/meta is not
        // checkpointed yet; dropping the sealed WAL here would lose the put.
        engine.wal_drop_sealed_if_meta_flushed().unwrap();
        assert!(
            engine.wal_sealed_bytes() > 0,
            "vector-active WAL segment must be retained"
        );
        std::mem::forget(engine);

        let mut engine = StorageEngine::open(options(root, WalMode::Strict))
            .await
            .unwrap();
        engine
            .ensure_vector_table_loaded("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        assert_eq!(
            engine
                .vector_table_get("default", "vectors", &key)
                .await
                .unwrap(),
            Some(value)
        );
        engine.close().await.unwrap();
    });
}

#[test]
fn stale_wal_replay_does_not_overwrite_checkpointed_new_incarnation() {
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

        let key = vector_key("docs", "a");
        let old_payload = payload(&[1.0, 0.0]);
        let new_payload = payload(&[0.5, 0.5]);
        // Old incarnation id=1, generations 1 and 2.
        engine
            .vector_table_put("default", "vectors", &key, &old_payload)
            .await
            .unwrap();
        engine
            .vector_table_put("default", "vectors", &key, &old_payload)
            .await
            .unwrap();
        engine.wal_barrier().await.unwrap();
        let wal_path = root.join("shard_0.wal.000001");
        let old_wal = std::fs::read(&wal_path).unwrap();
        assert!(!old_wal.is_empty());

        // New incarnation id=2, generation 1, checkpointed to disk.
        engine
            .vector_table_delete("default", "vectors", &key)
            .await
            .unwrap();
        engine
            .vector_table_put("default", "vectors", &key, &new_payload)
            .await
            .unwrap();
        engine.wal_barrier().await.unwrap();
        engine.flush().await.unwrap();
        // Drop the newer WAL tail on purpose: disk meta is newer than the only
        // surviving WAL records, which must not overwrite it on replay.
        std::fs::write(&wal_path, &old_wal).unwrap();
        std::mem::forget(engine);

        let mut engine = StorageEngine::open(options(root, WalMode::Strict))
            .await
            .unwrap();
        engine
            .ensure_vector_table_loaded("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        assert_eq!(
            engine
                .vector_table_get("default", "vectors", &key)
                .await
                .unwrap(),
            Some(new_payload)
        );
        engine.close().await.unwrap();
    });
}

#[test]
fn replay_put_respects_tombstones_and_newer_vector_ids() {
    let tmp = tempfile::tempdir().unwrap();
    let value = payload(&[1.0, 0.0]);

    let mut meta = VectorTableMeta::new(VectorIndexType::Flat);
    meta.tombstones.insert(7, 1);
    let mut table =
        VectorTable::new_loaded(1, 4096, tmp.path().to_path_buf(), meta, HashMap::new());
    table
        .apply_replay_put(
            b"vec:docs:a",
            &value,
            VectorRef {
                vector_id: 7,
                generation: 1,
            },
        )
        .unwrap();
    assert!(table.live.is_empty(), "tombstoned put must not resurrect");

    let mut meta = VectorTableMeta::new(VectorIndexType::Flat);
    meta.dim = 2;
    meta.metric = Some(VectorMetric::L2);
    let mut table =
        VectorTable::new_loaded(1, 4096, tmp.path().to_path_buf(), meta, HashMap::new());
    table
        .apply_replay_put(
            b"vec:docs:a",
            &value,
            VectorRef {
                vector_id: 2,
                generation: 1,
            },
        )
        .unwrap();
    table
        .apply_replay_put(
            b"vec:docs:a",
            &value,
            VectorRef {
                vector_id: 1,
                generation: 2,
            },
        )
        .unwrap();
    assert_eq!(
        table.live.get(b"vec:docs:a".as_slice()).unwrap().vector_ref,
        VectorRef {
            vector_id: 2,
            generation: 1
        }
    );
}

#[test]
fn compaction_free_extent_is_not_reused_before_checkpoint() {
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
        let free_extent = engine
            .vector_table_meta("default", "vectors")
            .unwrap()
            .free_extents[0];

        let key_c = vector_key("docs", "c");
        engine
            .vector_table_put("default", "vectors", &key_c, &payload(&[0.5, 0.5]))
            .await
            .unwrap();
        // Publishes metadata into the pager only; the old extent from
        // compaction must not be overwritten while the old disk meta still
        // references it.
        engine.flush_vector_tables().await.unwrap();
        {
            let meta = engine.vector_table_meta("default", "vectors").unwrap();
            let new_extent = meta.extents.last().unwrap().extent;
            assert_ne!(
                (new_extent.file_id, new_extent.start_chunk),
                (free_extent.file_id, free_extent.start_chunk),
                "free extent reused before metadata checkpoint"
            );
        }
        std::mem::forget(engine);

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
        assert_no_legacy_arena_files(root);
        engine.close().await.unwrap();
    });
}

#[test]
fn read_only_vector_access_does_not_upgrade_segment_table() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(options(tmp.path(), WalMode::Off))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine.create_table("default", "legacy").await.unwrap();

        engine
            .ensure_vector_table_loaded_read_only("default", "legacy", VectorIndexType::Flat)
            .await
            .unwrap();
        let entry = engine
            .table_entry("default", "legacy")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(entry.table_format(), Some(TableFormat::SegmentV2));
        assert!(
            engine
                .vector_table_get("default", "legacy", b"vec:docs:a")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            engine
                .vector_table_snapshot("default", "legacy", b"vec:docs:")
                .await
                .unwrap()
                .is_none()
        );

        // Explicit write access still supports the legacy lazy upgrade.
        engine
            .ensure_vector_table_loaded("default", "legacy", VectorIndexType::Flat)
            .await
            .unwrap();
        assert!(matches!(
            engine
                .table_entry("default", "legacy")
                .await
                .unwrap()
                .unwrap()
                .table_format(),
            Some(TableFormat::Vector { .. })
        ));
        engine.close().await.unwrap();
    });
}

#[test]
fn kv_access_to_vector_table_returns_explicit_format_error() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(options(tmp.path(), WalMode::Off))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine
            .create_vector_table("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        engine
            .vector_table_put(
                "default",
                "vectors",
                &vector_key("docs", "a"),
                &payload(&[1.0, 0.0]),
            )
            .await
            .unwrap();

        let get_err = engine
            .table_get("default", "vectors", b"some-key")
            .await
            .unwrap_err();
        assert!(
            get_err.to_string().contains("vector table"),
            "unexpected get error: {get_err}"
        );
        let put_err = engine
            .table_put("default", "vectors", b"some-key", b"value")
            .await
            .unwrap_err();
        assert!(
            put_err.to_string().contains("vector table"),
            "unexpected put error: {put_err}"
        );
        assert!(!get_err.to_string().contains("bad page type"));
        assert!(!put_err.to_string().contains("bad page type"));
        engine.close().await.unwrap();
    });
}
