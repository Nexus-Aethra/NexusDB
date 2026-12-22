//! Vector index/BatchOp integration and reference tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use shard_manager::value_num::TAG_VEC;
use shard_manager::{
    BatchOp, BatchResult, Candidate, ComputeBackend, CpuComputeBackend, FlatIndex, IndexError,
    IndexSearchRequest, RoutingConfig, ShardManager, ShardManagerOptions, VectorIndex,
    VectorIndexManager, VectorRef, set_active_routing,
};
use storage::btree::btree_lookup;
use storage::keyspace;
use storage::{OpenOptions, StorageEngine, VectorMeta, VectorMetric, vector, wal::WalMode};

fn db() -> Arc<str> {
    Arc::from("default")
}

fn table() -> Arc<str> {
    Arc::from("vectors")
}

fn vector_ref(vector_id: u64, generation: u64) -> VectorRef {
    VectorRef {
        vector_id,
        generation,
    }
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

#[test]
fn put_get_search_delete_batch_flow() {
    let (_tmp, mgr) = setup();
    let a1 = payload(&[0.0, 0.0]);
    let b1 = payload(&[2.0, 0.0]);
    let a2 = payload(&[0.0, 0.25]);

    let results = mgr.batch_ops(&[
        put_vec(b"a", "scope", a1.clone()),
        put_vec(b"b", "scope", b1),
        get_vec(b"a", "scope"),
        search("scope", &[0.0, 0.0], 1),
        put_vec(b"a", "scope", a2.clone()),
        search("scope", &[0.0, 0.0], 1),
        delete_vec(b"a", "scope"),
        get_vec(b"a", "scope"),
        search("scope", &[0.0, 0.0], 10),
    ]);

    let BatchResult::PutVecOk(first) = &results[0] else {
        panic!("unexpected put result: {:?}", results[0]);
    };
    assert_eq!(first.generation, 1);
    assert_eq!(results[2], BatchResult::GetVecValue(Some(a1)));
    let BatchResult::VecSearchResults(first_hits) = &results[3] else {
        panic!("unexpected search result: {:?}", results[3]);
    };
    assert_eq!(first_hits.len(), 1);
    assert_eq!(first_hits[0].key, b"a".to_vec());
    assert_eq!(first_hits[0].generation, 1);
    assert_eq!(first_hits[0].distance, 0.0);

    let BatchResult::PutVecOk(updated) = &results[4] else {
        panic!("unexpected update result: {:?}", results[4]);
    };
    assert_eq!(updated.vector_id, first.vector_id);
    assert_eq!(updated.generation, 2);
    let BatchResult::VecSearchResults(updated_hits) = &results[5] else {
        panic!("unexpected updated search result: {:?}", results[5]);
    };
    assert_eq!(updated_hits[0].generation, 2);
    assert_eq!(updated_hits[0].distance, 0.25);

    assert_eq!(results[6], BatchResult::DeleteExisted(true));
    assert_eq!(results[7], BatchResult::GetVecValue(None));
    let BatchResult::VecSearchResults(remaining) = &results[8] else {
        panic!("unexpected final search result: {:?}", results[8]);
    };
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].key, b"b".to_vec());
    assert_eq!(remaining[0].distance, 2.0);

    mgr.close().unwrap();
}

#[test]
fn vector_refs_are_fixed_16b_btree_leaf_values() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(OpenOptions {
            block_root: tmp.path().to_path_buf(),
            create_if_missing: true,
            ..Default::default()
        })
        .await
        .unwrap();
        engine.create_db("default").await.unwrap();
        engine.create_table("default", "vectors").await.unwrap();
        engine
            .table_put("default", "vectors", b"plain", b"value")
            .await
            .unwrap();

        let mut indices = VectorIndexManager::new(tmp.path().join("vectors"), WalMode::Off);
        let reference = indices
            .put(
                &mut engine,
                "default",
                "vectors",
                "scope",
                b"a",
                &payload(&[1.0, 2.0]),
            )
            .unwrap();
        let root = engine
            .open_table("default", "vectors")
            .await
            .unwrap()
            .unwrap();
        let raw = btree_lookup(
            engine.pager_mut(),
            root,
            &keyspace::encode_string(b"vec:scope:a"),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(raw.len(), 16);
        assert_eq!(&raw[..8], &reference.vector_id.to_le_bytes());
        assert_eq!(&raw[8..], &reference.generation.to_le_bytes());

        let ordinary = btree_lookup(engine.pager_mut(), root, &keyspace::encode_string(b"plain"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ordinary.len(), 8);
    });
}

#[test]
fn vector_directory_rebuilds_after_reopen_and_preserves_ids() {
    set_active_routing(RoutingConfig::affinity(2)).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let mgr = ShardManager::open(ShardManagerOptions::new(1, tmp.path().to_path_buf())).unwrap();
    mgr.create_db("default").unwrap();
    mgr.create_table("default", "vectors").unwrap();
    let first = mgr.batch_ops(&[put_vec(b"a", "scope", payload(&[1.0, 0.0]))]);
    let BatchResult::PutVecOk(first_ref) = &first[0] else {
        panic!("unexpected first put: {:?}", first[0]);
    };
    let first_id = first_ref.vector_id;
    mgr.close().unwrap();

    let mgr = ShardManager::open(ShardManagerOptions::new(1, tmp.path().to_path_buf())).unwrap();
    let restored = mgr.batch_ops(&[get_vec(b"a", "scope"), search("scope", &[1.0, 0.0], 1)]);
    assert_eq!(
        restored[0],
        BatchResult::GetVecValue(Some(payload(&[1.0, 0.0])))
    );
    let BatchResult::VecSearchResults(hits) = &restored[1] else {
        panic!("unexpected restored search: {:?}", restored[1]);
    };
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key, b"a".to_vec());
    assert_eq!(hits[0].vector_id, first_id);

    let second = mgr.batch_ops(&[put_vec(b"b", "scope", payload(&[0.0, 1.0]))]);
    let BatchResult::PutVecOk(second_ref) = &second[0] else {
        panic!("unexpected second put: {:?}", second[0]);
    };
    let second_id = second_ref.vector_id;
    assert!(second_id > first_id);
    assert_eq!(
        mgr.batch_ops(&[get_vec(b"a", "scope")])[0],
        BatchResult::GetVecValue(Some(payload(&[1.0, 0.0])))
    );
    assert_eq!(
        mgr.batch_ops(&[delete_vec(b"b", "scope")])[0],
        BatchResult::DeleteExisted(true)
    );
    mgr.close().unwrap();

    let mgr = ShardManager::open(ShardManagerOptions::new(1, tmp.path().to_path_buf())).unwrap();
    let third = mgr.batch_ops(&[put_vec(b"c", "scope", payload(&[0.0, 0.0]))]);
    let BatchResult::PutVecOk(third_ref) = &third[0] else {
        panic!("unexpected third put: {:?}", third[0]);
    };
    assert!(third_ref.vector_id > second_id);
    assert_eq!(
        mgr.batch_ops(&[get_vec(b"a", "scope")])[0],
        BatchResult::GetVecValue(Some(payload(&[1.0, 0.0])))
    );
    mgr.close().unwrap();
}

#[test]
fn metric_schema_rejects_mixed_metrics_and_mismatched_search() {
    let (_tmp, mgr) = setup();
    assert!(matches!(
        mgr.batch_ops(&[put_vec(b"a", "scope", payload(&[1.0, 0.0]))])[0],
        BatchResult::PutVecOk(_)
    ));
    assert_eq!(
        mgr.batch_ops(&[put_vec(
            b"b",
            "scope",
            payload_with_metric(&[1.0, 0.0], VectorMetric::Cosine),
        )])[0],
        BatchResult::Error("ERR_VECTOR_MISMATCH".into())
    );
    assert_eq!(
        mgr.batch_ops(&[BatchOp::VecSearch {
            db: db(),
            table: table(),
            scope: "scope".into(),
            prefix: b"vec:scope:".to_vec(),
            query: vec![1.0, 0.0],
            metric: VectorMetric::InnerProduct,
            k: 1,
        }])[0],
        BatchResult::Error("ERR_VECTOR_MISMATCH".into())
    );
    mgr.close().unwrap();
}

#[test]
fn flat_search_uses_the_bounded_host_cache() {
    let tmp = tempfile::tempdir().unwrap();
    let mut index = FlatIndex::open(
        "scope",
        2,
        tmp.path(),
        WalMode::Off,
        Arc::new(CpuComputeBackend),
    )
    .unwrap();
    index
        .put(b"a", vector_ref(1, 1), &payload(&[1.0, 0.0]))
        .unwrap();
    index
        .put(b"b", vector_ref(2, 1), &payload(&[0.0, 1.0]))
        .unwrap();
    let request = IndexSearchRequest::new("scope".into(), vec![1.0, 0.0], VectorMetric::L2, 2);
    index.search(&request).unwrap();
    index.search(&request).unwrap();
    let stats = index.cache_stats();
    assert!(stats.host_vector_bytes > 0);
    assert!(
        stats.host_vector_bytes
            <= storage::vector_cache::VectorBudget::default().host_vector_cache_bytes
    );
    assert!(stats.hits > 0);
}

#[test]
fn rebuild_repairs_a_body_first_generation_after_simulated_crash() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(OpenOptions {
            block_root: tmp.path().to_path_buf(),
            create_if_missing: true,
            ..Default::default()
        })
        .await
        .unwrap();
        engine.create_db("default").await.unwrap();
        engine.create_table("default", "vectors").await.unwrap();
        let mut indices = VectorIndexManager::new(tmp.path().to_path_buf(), WalMode::Off);
        let first = indices
            .put(
                &mut engine,
                "default",
                "vectors",
                "scope",
                b"a",
                &payload(&[1.0, 0.0]),
            )
            .unwrap();

        // Simulate a crash after the arena body/manifest commit but before the
        // B+Tree directory publication of generation 2.
        let arena_scope = format!(
            "{}:{}:{}:{}:{}",
            "default".len(),
            "default",
            "vectors".len(),
            "vectors",
            "scope"
        );
        let mut direct = FlatIndex::open_with_arena_scope(
            "scope",
            &arena_scope,
            2,
            tmp.path(),
            WalMode::Off,
            Arc::new(CpuComputeBackend),
            Arc::new(AtomicU64::new(0)),
        )
        .unwrap();
        direct
            .put(
                b"a",
                VectorRef {
                    vector_id: first.vector_id,
                    generation: 2,
                },
                &payload(&[0.0, 1.0]),
            )
            .unwrap();
        drop(direct);
        engine.close().await.unwrap();

        let mut engine = StorageEngine::open(OpenOptions {
            block_root: tmp.path().to_path_buf(),
            create_if_missing: true,
            ..Default::default()
        })
        .await
        .unwrap();
        let mut indices = VectorIndexManager::new(tmp.path().to_path_buf(), WalMode::Off);
        indices.rebuild(&mut engine).unwrap();
        assert_eq!(
            indices
                .get(&mut engine, "default", "vectors", "scope", b"a")
                .unwrap(),
            Some(payload(&[0.0, 1.0]))
        );
        let root = engine
            .open_table("default", "vectors")
            .await
            .unwrap()
            .unwrap();
        let raw = btree_lookup(
            engine.pager_mut(),
            root,
            &keyspace::encode_string(b"vec:scope:a"),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&raw[8..], &2u64.to_le_bytes());
    });
}

#[test]
fn empty_collection_and_zero_k_return_empty() {
    let (_tmp, mgr) = setup();
    let missing = search("missing", &[1.0, 2.0], 10);
    assert_eq!(missing.locator().2.as_ref(), b"vec:missing:");
    let empty = mgr.batch_ops(&[missing]);
    assert_eq!(empty[0], BatchResult::VecSearchResults(Vec::new()));

    mgr.batch_ops(&[put_vec(b"a", "scope", payload(&[1.0, 2.0]))]);
    let zero = mgr.batch_ops(&[search("scope", &[1.0, 2.0], 0)]);
    assert_eq!(zero[0], BatchResult::VecSearchResults(Vec::new()));
    mgr.close().unwrap();
}

#[test]
fn legacy_tag_vec_get_is_unchanged_by_put_vec() {
    let (_tmp, mgr) = setup();
    let mut legacy = vec![TAG_VEC];
    legacy.extend_from_slice(&payload(&[9.0, 9.0]));
    let canonical = payload(&[1.0, 2.0]);

    let results = mgr.batch_ops(&[
        BatchOp::Put {
            db: db(),
            table: table(),
            key: b"same".to_vec(),
            val: legacy.clone(),
        },
        BatchOp::Get {
            db: db(),
            table: table(),
            key: b"same".to_vec(),
        },
        put_vec(b"same", "scope", canonical.clone()),
        BatchOp::Get {
            db: db(),
            table: table(),
            key: b"same".to_vec(),
        },
        get_vec(b"same", "scope"),
    ]);

    assert_eq!(results[0], BatchResult::PutOk);
    assert_eq!(results[1], BatchResult::GetValue(Some(legacy.clone())));
    assert!(matches!(results[2], BatchResult::PutVecOk(_)));
    assert_eq!(results[3], BatchResult::GetValue(Some(legacy)));
    assert_eq!(results[4], BatchResult::GetVecValue(Some(canonical)));
    mgr.close().unwrap();
}

#[test]
fn generation_rejects_old_refs_and_delete_is_generation_safe() {
    let tmp = tempfile::tempdir().unwrap();
    let epoch = Arc::new(AtomicU64::new(0));
    let mut index = FlatIndex::open_with_epoch(
        "scope",
        2,
        tmp.path(),
        WalMode::Off,
        Arc::new(CpuComputeBackend),
        Arc::clone(&epoch),
    )
    .unwrap();
    let old_ref = vector_ref(7, 1);
    let new_ref = vector_ref(7, 2);
    let first = payload(&[1.0, 0.0]);
    let second = payload(&[0.0, 1.0]);

    index.put(b"key", old_ref, &first).unwrap();
    index.put(b"key", new_ref, &second).unwrap();
    assert_eq!(index.get(old_ref).unwrap(), None);
    assert_eq!(index.get(new_ref).unwrap(), Some(second.clone()));
    assert!(!index.delete(old_ref).unwrap());
    assert!(index.delete(new_ref).unwrap());
    assert_eq!(index.get(new_ref).unwrap(), None);

    let metadata = index.metadata();
    assert_eq!(metadata.scope, "scope");
    assert_eq!(metadata.algorithm, "flat");
    assert_eq!(metadata.version, 1);
}

struct EpochBumpingBackend {
    epoch: Arc<AtomicU64>,
    calls: AtomicUsize,
}

impl ComputeBackend for EpochBumpingBackend {
    fn distance(
        &self,
        left: &[f32],
        right: &[f32],
        metric: VectorMetric,
    ) -> Result<f32, IndexError> {
        CpuComputeBackend.distance(left, right, metric)
    }

    fn top_k(
        &self,
        query: &[f32],
        candidates: &[f32],
        dim: usize,
        k: usize,
        metric: VectorMetric,
    ) -> Result<Vec<shard_manager::TopKMatch>, IndexError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.epoch.fetch_add(1, Ordering::SeqCst);
        CpuComputeBackend.top_k(query, candidates, dim, k, metric)
    }
}

#[test]
fn search_retries_once_then_returns_typed_stale() {
    let epoch = Arc::new(AtomicU64::new(0));
    let backend = Arc::new(EpochBumpingBackend {
        epoch: Arc::clone(&epoch),
        calls: AtomicUsize::new(0),
    });
    let tmp = tempfile::tempdir().unwrap();
    let mut index = FlatIndex::open_with_epoch(
        "scope",
        2,
        tmp.path(),
        WalMode::Off,
        backend.clone(),
        Arc::clone(&epoch),
    )
    .unwrap();
    index
        .put(b"a", vector_ref(1, 1), &payload(&[1.0, 0.0]))
        .unwrap();

    let request = IndexSearchRequest::new("scope".into(), vec![1.0, 0.0], VectorMetric::L2, 1);
    let result = index.search_stable(&request);
    assert!(matches!(
        result,
        Err(IndexError::Stale {
            start_epoch: 2,
            end_epoch: 3
        })
    ));
    assert_eq!(backend.calls.load(Ordering::SeqCst), 2);
}

#[test]
fn top_k_breaks_distance_ties_by_key_byte_order() {
    let tmp = tempfile::tempdir().unwrap();
    let mut index = FlatIndex::open(
        "scope",
        2,
        tmp.path(),
        WalMode::Off,
        Arc::new(CpuComputeBackend),
    )
    .unwrap();
    // Insert in reverse key order and give the keys reverse id order.
    index
        .put(b"z", vector_ref(1, 1), &payload(&[1.0, 0.0]))
        .unwrap();
    index
        .put(b"a", vector_ref(2, 1), &payload(&[1.0, 0.0]))
        .unwrap();

    let hits = index
        .search(&IndexSearchRequest::new(
            "scope".into(),
            vec![1.0, 0.0],
            VectorMetric::L2,
            2,
        ))
        .unwrap();
    assert_eq!(keys(&hits), vec![b"a".to_vec(), b"z".to_vec()]);
    assert_eq!(hits[0].distance, 0.0);
    assert_eq!(hits[1].distance, 0.0);
}

#[test]
fn cpu_flat_search_matches_reference_distances_and_top_k() {
    let tmp = tempfile::tempdir().unwrap();
    let mut index = FlatIndex::open(
        "scope",
        2,
        tmp.path(),
        WalMode::Off,
        Arc::new(CpuComputeBackend),
    )
    .unwrap();
    index
        .put(b"a", vector_ref(1, 1), &payload(&[1.0, 0.0]))
        .unwrap();
    index
        .put(b"b", vector_ref(2, 1), &payload(&[0.0, 1.0]))
        .unwrap();
    index
        .put(b"c", vector_ref(3, 1), &payload(&[2.0, 0.0]))
        .unwrap();

    let l2 = index
        .search(&IndexSearchRequest::new(
            "scope".into(),
            vec![1.0, 0.0],
            VectorMetric::L2,
            3,
        ))
        .unwrap();
    assert_eq!(keys(&l2), vec![b"a".to_vec(), b"c".to_vec(), b"b".to_vec()]);

    let inner_tmp = tempfile::tempdir().unwrap();
    let mut inner_index = FlatIndex::open(
        "scope",
        2,
        inner_tmp.path(),
        WalMode::Off,
        Arc::new(CpuComputeBackend),
    )
    .unwrap();
    for (key, id, values) in [
        (b"a".as_slice(), 1, [1.0, 0.0]),
        (b"b".as_slice(), 2, [0.0, 1.0]),
        (b"c".as_slice(), 3, [2.0, 0.0]),
    ] {
        inner_index
            .put(
                key,
                vector_ref(id, 1),
                &payload_with_metric(&values, VectorMetric::InnerProduct),
            )
            .unwrap();
    }
    let inner = inner_index
        .search(&IndexSearchRequest::new(
            "scope".into(),
            vec![1.0, 0.0],
            VectorMetric::InnerProduct,
            3,
        ))
        .unwrap();
    assert_eq!(
        keys(&inner),
        vec![b"c".to_vec(), b"a".to_vec(), b"b".to_vec()]
    );

    let cosine_tmp = tempfile::tempdir().unwrap();
    let mut cosine_index = FlatIndex::open(
        "scope",
        2,
        cosine_tmp.path(),
        WalMode::Off,
        Arc::new(CpuComputeBackend),
    )
    .unwrap();
    for (key, id, values) in [
        (b"a".as_slice(), 1, [1.0, 0.0]),
        (b"b".as_slice(), 2, [0.0, 1.0]),
        (b"c".as_slice(), 3, [2.0, 0.0]),
    ] {
        cosine_index
            .put(
                key,
                vector_ref(id, 1),
                &payload_with_metric(&values, VectorMetric::Cosine),
            )
            .unwrap();
    }
    let cosine = cosine_index
        .search(&IndexSearchRequest::new(
            "scope".into(),
            vec![1.0, 0.0],
            VectorMetric::Cosine,
            3,
        ))
        .unwrap();
    assert_eq!(
        keys(&cosine),
        vec![b"a".to_vec(), b"c".to_vec(), b"b".to_vec()]
    );

    let backend = CpuComputeBackend;
    let manual = (3.0_f32 - 1.0).powi(2) + (4.0_f32 - 0.0).powi(2);
    assert!(
        (backend
            .distance(&[1.0, 0.0], &[3.0, 4.0], VectorMetric::L2)
            .unwrap()
            - manual.sqrt())
        .abs()
            < 1e-6
    );
}

fn keys(candidates: &[Candidate]) -> Vec<Vec<u8>> {
    candidates
        .iter()
        .map(|candidate| candidate.key.clone())
        .collect()
}
