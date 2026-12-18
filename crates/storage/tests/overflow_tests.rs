//! Segment-v2 large-value roundtrip and reopen coverage.

use storage::engine::OpenOptions;
use storage::{IoBackend, IoBackendConfig, StorageEngine};

mod common;
use common::run_async;

fn opts_for(tmp: &tempfile::TempDir) -> OpenOptions {
    OpenOptions {
        block_root: tmp.path().to_path_buf(),
        block_dir: None,
        db_name: Some("default".to_string()),
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: Default::default(),
    }
}

async fn setup_table(engine: &mut StorageEngine) {
    engine.create_db("db1").await.unwrap();
    engine.create_table("db1", "t1").await.unwrap();
}

fn make_value(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

#[test]
fn threshold_boundary_roundtrip() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        setup_table(&mut engine).await;

        let small = make_value(storage::INLINE_LIMIT - 3, 0x11);
        let large = make_value(storage::INLINE_LIMIT - 2, 0x22);
        engine.table_put("db1", "t1", b"sml", &small).await.unwrap();
        engine.table_put("db1", "t1", b"lrg", &large).await.unwrap();

        assert_eq!(
            engine
                .table_get("db1", "t1", b"sml")
                .await
                .unwrap()
                .as_deref(),
            Some(&small[..])
        );
        assert_eq!(
            engine
                .table_get("db1", "t1", b"lrg")
                .await
                .unwrap()
                .as_deref(),
            Some(&large[..])
        );
    });
}

#[test]
fn one_megabyte_roundtrip() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        setup_table(&mut engine).await;

        let v = make_value(storage::MAX_OVERFLOW_VALUE, 0x5A);
        engine.table_put("db1", "t1", b"big", &v).await.unwrap();
        let got = engine
            .table_get("db1", "t1", b"big")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, v, "1MB roundtrip 逐字节一致");
    });
}

#[test]
fn large_value_survives_reopen() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let opts = opts_for(&tmp);
        let v = make_value(500 * 1024, 0x77);
        {
            let mut engine = StorageEngine::open(opts.clone()).await.unwrap();
            setup_table(&mut engine).await;
            engine.table_put("db1", "t1", b"persist", &v).await.unwrap();
            engine.close().await.unwrap();
        }
        let mut engine = StorageEngine::open(opts).await.unwrap();
        let got = engine
            .table_get("db1", "t1", b"persist")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, v, "大 value reopen 后逐字节一致");
    });
}
