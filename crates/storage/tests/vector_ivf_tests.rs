//! Static IVF storage tests: training, persistence, mutation maintenance.

use std::path::Path;

use storage::engine::OpenOptions;
use storage::vector::{VectorMeta, VectorMetric, encode};
use storage::vector_table::VectorIndexType;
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

fn key(scope: &str, id: &str) -> Vec<u8> {
    format!("vec:{scope}:{id}").into_bytes()
}

fn sample(index: usize) -> Vec<f32> {
    let cluster = index % 4;
    let jitter = (index / 4) as f32 * 0.01;
    match cluster {
        0 => vec![1.0 + jitter, 0.0],
        1 => vec![0.0, 1.0 + jitter],
        2 => vec![-1.0 - jitter, 0.0],
        _ => vec![0.0, -1.0 - jitter],
    }
}

#[test]
fn ivf_train_persists_and_reloads_across_reopen() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut engine = StorageEngine::open(options(root, WalMode::Off))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine
            .create_vector_table("default", "vectors", VectorIndexType::Ivf)
            .await
            .unwrap();
        for i in 0..16 {
            engine
                .vector_table_put(
                    "default",
                    "vectors",
                    &key("docs", &format!("k{i}")),
                    &payload(&sample(i)),
                )
                .await
                .unwrap();
        }
        let summary = engine
            .train_vector_ivf("default", "vectors", 4, 2)
            .await
            .unwrap();
        assert_eq!(summary.nlist, 4);
        assert_eq!(summary.nprobe, 2);
        assert_eq!(summary.indexed_vectors, 16);

        let snapshot = engine
            .vector_table_snapshot("default", "vectors", b"vec:docs:")
            .await
            .unwrap()
            .expect("snapshot");
        assert_eq!(snapshot.index_type, VectorIndexType::Ivf);
        let ivf = snapshot.ivf.as_ref().expect("trained ivf");
        assert_eq!(ivf.nlist, 4);
        assert_eq!(ivf.postings.len(), 4);
        assert_eq!(ivf.postings.iter().map(Vec::len).sum::<usize>(), 16);
        assert!(
            engine
                .vector_table_meta("default", "vectors")
                .unwrap()
                .ivf
                .is_some()
        );

        engine.flush().await.unwrap();
        engine.close().await.unwrap();

        let mut engine = StorageEngine::open(options(root, WalMode::Off))
            .await
            .unwrap();
        let snapshot = engine
            .vector_table_snapshot("default", "vectors", b"vec:docs:")
            .await
            .unwrap()
            .expect("snapshot after reopen");
        let ivf = snapshot.ivf.as_ref().expect("persisted ivf");
        assert_eq!(ivf.nlist, 4);
        assert_eq!(ivf.nprobe, 2);
        assert_eq!(ivf.postings.len(), 4);
        assert_eq!(ivf.postings.iter().map(Vec::len).sum::<usize>(), 16);
        engine.close().await.unwrap();
    });
}

#[test]
fn ivf_auto_trains_on_flush_and_tracks_puts_deletes() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut engine = StorageEngine::open(options(root, WalMode::Off))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine
            .create_vector_table("default", "vectors", VectorIndexType::Ivf)
            .await
            .unwrap();
        for i in 0..8 {
            engine
                .vector_table_put(
                    "default",
                    "vectors",
                    &key("docs", &format!("k{i}")),
                    &payload(&sample(i)),
                )
                .await
                .unwrap();
        }
        engine.flush().await.unwrap();
        assert!(
            engine
                .vector_table_meta("default", "vectors")
                .unwrap()
                .ivf
                .is_some()
        );

        let new_ref = engine
            .vector_table_put(
                "default",
                "vectors",
                &key("docs", "new"),
                &payload(&[1.01, 0.0]),
            )
            .await
            .unwrap();
        let deleted = engine
            .vector_table_delete("default", "vectors", &key("docs", "k0"))
            .await
            .unwrap();
        assert!(deleted.is_some());

        let snapshot = engine
            .vector_table_snapshot("default", "vectors", b"vec:docs:")
            .await
            .unwrap()
            .expect("snapshot");
        let ivf = snapshot.ivf.as_ref().expect("ivf");
        let contains_new = ivf
            .postings
            .iter()
            .any(|bucket| bucket.contains(&new_ref.vector_id));
        assert!(contains_new, "posting lists must track new vectors");

        engine.flush().await.unwrap();
        engine.close().await.unwrap();

        let mut engine = StorageEngine::open(options(root, WalMode::Off))
            .await
            .unwrap();
        let snapshot = engine
            .vector_table_snapshot("default", "vectors", b"vec:docs:")
            .await
            .unwrap()
            .expect("snapshot after reopen");
        assert_eq!(snapshot.entries.len(), 8);
        let ivf = snapshot.ivf.as_ref().expect("persisted ivf");
        assert_eq!(ivf.postings.iter().map(Vec::len).sum::<usize>(), 8);
        assert!(
            ivf.postings
                .iter()
                .any(|bucket| bucket.contains(&new_ref.vector_id))
        );
        engine.close().await.unwrap();
    });
}

#[test]
fn ivf_training_rejects_flat_table() {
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
                &key("docs", "a"),
                &payload(&[1.0, 0.0]),
            )
            .await
            .unwrap();
        assert!(
            engine
                .train_vector_ivf("default", "vectors", 2, 1)
                .await
                .is_err()
        );
        engine.close().await.unwrap();
    });
}
