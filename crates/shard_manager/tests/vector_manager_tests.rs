//! Vector index/BatchOp integration and reference tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use shard_manager::value_num::TAG_VEC;
use shard_manager::{
    BatchOp, BatchResult, Candidate, ComputeBackend, CpuComputeBackend, IndexError,
    IndexSearchRequest, RoutingConfig, ShardManager, ShardManagerOptions, VectorIndexManager,
    set_active_routing,
};
use storage::{OpenOptions, StorageEngine, VectorMeta, VectorMetric, vector, wal::WalMode};
fn db() -> Arc<str> {
    Arc::from("default")
}

fn table() -> Arc<str> {
    Arc::from("vectors")
}

fn payload(values: &[f32]) -> Vec<u8> {
    payload_with_metric(values, VectorMetric::L2)
}

fn payload_with_metric(values: &[f32], metric: VectorMetric) -> Vec<u8> {
    let mut meta = VectorMeta::new(values.len() as u32);
    meta.metric = Some(metric);
    vector::encode(&meta, values)
}

fn put_vec(key: &[u8], scope: &str, value: Vec<u8>) -> BatchOp {
    BatchOp::PutVec {
        db: db(),
        table: table(),
        scope: scope.into(),
        key: key.into(),
        val: value,
    }
}

fn get_vec(key: &[u8], scope: &str) -> BatchOp {
    BatchOp::GetVec {
        db: db(),
        table: table(),
        scope: scope.into(),
        key: key.into(),
    }
}

fn delete_vec(key: &[u8], scope: &str) -> BatchOp {
    BatchOp::DeleteVec {
        db: db(),
        table: table(),
        scope: scope.into(),
        key: key.into(),
    }
}

fn search(scope: &str, query: &[f32], k: usize) -> BatchOp {
    BatchOp::VecSearch {
        db: db(),
        table: table(),
        scope: scope.into(),
        prefix: format!("vec:{scope}:").into_bytes(),
        query: query.to_vec(),
        metric: VectorMetric::L2,
        k,
    }
}

fn setup() -> (tempfile::TempDir, ShardManager) {
    set_active_routing(RoutingConfig::affinity(2)).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let mgr = ShardManager::open(ShardManagerOptions::new(1, tmp.path().to_path_buf())).unwrap();
    mgr.create_db("default").unwrap();
    mgr.create_table("default", "vectors").unwrap();
    (tmp, mgr)
}

async fn open_engine() -> (tempfile::TempDir, StorageEngine) {
    let tmp = tempfile::tempdir().unwrap();
    let engine = open_engine_at(tmp.path()).await;
    (tmp, engine)
}

async fn open_engine_at(root: &std::path::Path) -> StorageEngine {
    let mut engine = StorageEngine::open(OpenOptions {
        block_root: root.to_path_buf(),
        block_dir: Some(root.to_path_buf()),
        create_if_missing: true,
        ..Default::default()
    })
    .await
    .unwrap();
    engine.create_db("default").await.unwrap();
    engine.create_table("default", "vectors").await.unwrap();
    engine
}

fn keys(candidates: &[Candidate]) -> Vec<Vec<u8>> {
    candidates
        .iter()
        .map(|candidate| candidate.key.clone())
        .collect()
}

#[path = "vector_manager_tests/batch_ops.rs"]
mod batch_ops;
#[path = "vector_manager_tests/compute_backend.rs"]
mod compute_backend;
#[path = "vector_manager_tests/ivf.rs"]
mod ivf;
#[path = "vector_manager_tests/persistence.rs"]
mod persistence;
#[path = "vector_manager_tests/search.rs"]
mod search;
