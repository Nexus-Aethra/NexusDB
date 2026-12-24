//! Manual WAL micro-benchmarks:
//! `cargo test -p storage --test wal_bench_tests -- --ignored --nocapture`

use std::path::Path;
use std::time::Instant;

use storage::engine::OpenOptions;
use storage::vector::{VectorMeta, VectorMetric, encode};
use storage::vector_table::VectorIndexType;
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

#[test]
#[ignore]
fn bench_wal_append_and_sync() {
    let value = vec![b'x'; 256];
    let key = vec![b'k'; 32];
    for (mode, ops) in [(WalMode::Periodic, 5000u64), (WalMode::Strict, 500u64)] {
        let tmp = tempfile::tempdir().unwrap();
        let mut writer = WalWriter::open(tmp.path(), 0, mode, false).unwrap();
        let start = Instant::now();
        for i in 0..ops {
            writer
                .append_put_v2("bench", "kv", &key, &value, i + 1, 0, i)
                .unwrap();
            if mode == WalMode::Strict {
                pollster::block_on(writer.flush_and_sync()).unwrap();
            }
        }
        if mode == WalMode::Periodic {
            pollster::block_on(writer.flush_and_sync()).unwrap();
        }
        let elapsed = start.elapsed();
        let stats = writer.stats();
        println!(
            "wal-write mode={mode:?} ops={ops} elapsed_ms={} ops/s={:.0} bytes_written={} syncs={}",
            elapsed.as_millis(),
            ops as f64 / elapsed.as_secs_f64(),
            stats.bytes_written,
            stats.sync_count
        );
    }
}

#[test]
#[ignore]
fn bench_wal_replay() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(async {
        let mut engine = StorageEngine::open(options(&root, WalMode::Strict))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine.create_table("default", "t").await.unwrap();
        engine.flush().await.unwrap();
        engine.close().await.unwrap();
    });
    let ops = 2000u64;
    let value = vec![b'v'; 256];
    let mut writer =
        WalWriter::open_with_segment_limit(&root, 0, WalMode::Strict, false, 256 * 1024).unwrap();
    for i in 0..ops {
        let key = storage::keyspace::encode_string(format!("k{i}").as_bytes());
        writer
            .append_put_v2("default", "t", &key, &value, i + 1, 0, i)
            .unwrap();
    }
    pollster::block_on(writer.flush_and_sync()).unwrap();
    writer.seal().unwrap();
    let written = writer.stats().bytes_written;
    drop(writer);
    let start = Instant::now();
    let mut engine =
        pollster::block_on(StorageEngine::open(options(&root, WalMode::Strict))).unwrap();
    let elapsed = start.elapsed();
    pollster::block_on(engine.table_get("default", "t", b"k0")).unwrap();
    println!(
        "wal-replay records={ops} bytes={written} elapsed_ms={} records/s={:.0} MB/s={:.1}",
        elapsed.as_millis(),
        ops as f64 / elapsed.as_secs_f64(),
        written as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64()
    );
    pollster::block_on(engine.close()).unwrap();
}

#[test]
#[ignore]
fn bench_vector_wal_amplification() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    pollster::block_on(async {
        let mut engine = StorageEngine::open(options(&root, WalMode::Strict))
            .await
            .unwrap();
        engine.create_db("default").await.unwrap();
        engine
            .create_vector_table("default", "vectors", VectorIndexType::Flat)
            .await
            .unwrap();
        engine.flush().await.unwrap();
        let dim = 128usize;
        let values = vec![0.5f32; dim];
        let mut meta = VectorMeta::new(dim as u32);
        meta.metric = Some(VectorMetric::L2);
        let payload = encode(&meta, &values);
        let before = engine.wal_stats().bytes_written;
        for i in 0..200u32 {
            let key = format!("vec:docs:{i:04}");
            engine
                .vector_table_put("default", "vectors", key.as_bytes(), &payload)
                .await
                .unwrap();
        }
        engine.wal_barrier().await.unwrap();
        let wal_bytes = engine.wal_stats().bytes_written - before;
        let payload_bytes = (payload.len() * 200) as u64;
        println!(
            "vector-wal payload_bytes={payload_bytes} wal_bytes={wal_bytes} ratio={:.2}",
            wal_bytes as f64 / payload_bytes as f64
        );
        engine.flush().await.unwrap();
        engine.close().await.unwrap();
    });
}
