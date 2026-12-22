use super::*;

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
    pollster::block_on(async {
        let epoch = Arc::new(AtomicU64::new(0));
        let backend = Arc::new(EpochBumpingBackend {
            epoch: Arc::clone(&epoch),
            calls: AtomicUsize::new(0),
        });
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = open_engine_at(tmp.path()).await;
        let mut indices = VectorIndexManager::with_backend_and_epoch(
            tmp.path().to_path_buf(),
            WalMode::Off,
            backend.clone(),
            Arc::clone(&epoch),
        );
        indices
            .put(
                &mut engine,
                "default",
                "vectors",
                "scope",
                b"a",
                &payload(&[1.0, 0.0]),
            )
            .unwrap();
        engine.flush().await.unwrap();
        epoch.store(10, Ordering::SeqCst);
        let request = IndexSearchRequest::new("scope".into(), vec![1.0, 0.0], VectorMetric::L2, 1);
        let result = indices.search(&mut engine, "default", "vectors", &request);
        assert!(matches!(
            result,
            Err(IndexError::Stale {
                start_epoch: 11,
                end_epoch: 12
            })
        ));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 2);
        engine.close().await.unwrap();
    });
}

#[test]
fn cpu_flat_search_matches_reference_distances_and_top_k() {
    use storage::vector_table::VectorIndexType;

    pollster::block_on(async {
        for (metric, expected) in [
            (
                VectorMetric::L2,
                vec![b"a".to_vec(), b"c".to_vec(), b"b".to_vec()],
            ),
            (
                VectorMetric::InnerProduct,
                vec![b"c".to_vec(), b"a".to_vec(), b"b".to_vec()],
            ),
            (
                VectorMetric::Cosine,
                vec![b"a".to_vec(), b"c".to_vec(), b"b".to_vec()],
            ),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let mut engine = StorageEngine::open(OpenOptions {
                block_root: tmp.path().to_path_buf(),
                block_dir: Some(tmp.path().to_path_buf()),
                create_if_missing: true,
                ..Default::default()
            })
            .await
            .unwrap();
            engine.create_db("default").await.unwrap();
            engine
                .create_vector_table("default", "vecs", VectorIndexType::Flat)
                .await
                .unwrap();
            let mut indices = VectorIndexManager::new(tmp.path().to_path_buf(), WalMode::Off);
            for (key, values) in [
                (b"a".as_slice(), [1.0, 0.0]),
                (b"b".as_slice(), [0.0, 1.0]),
                (b"c".as_slice(), [2.0, 0.0]),
            ] {
                indices
                    .put(
                        &mut engine,
                        "default",
                        "vecs",
                        "scope",
                        key,
                        &payload_with_metric(&values, metric),
                    )
                    .unwrap();
            }
            engine.flush().await.unwrap();
            let hits = indices
                .search(
                    &mut engine,
                    "default",
                    "vecs",
                    &IndexSearchRequest::new("scope".into(), vec![1.0, 0.0], metric, 3),
                )
                .unwrap();
            assert_eq!(keys(&hits), expected, "metric {metric:?}");
            engine.close().await.unwrap();
        }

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
    });
}

#[test]
fn cpu_backend_preserves_empty_and_mismatch_error_semantics() {
    let backend = CpuComputeBackend;
    assert_eq!(backend.distance(&[], &[], VectorMetric::L2).unwrap(), 0.0);
    assert_eq!(
        backend
            .distance(&[], &[], VectorMetric::InnerProduct)
            .unwrap()
            .to_bits(),
        (-0.0_f32).to_bits()
    );
    assert!(matches!(
        backend.distance(&[], &[], VectorMetric::Cosine),
        Err(IndexError::ZeroNormCosine)
    ));
    let mismatch = backend
        .distance(&[1.0, 0.0], &[1.0], VectorMetric::L2)
        .unwrap_err();
    assert!(
        mismatch
            .to_string()
            .contains("vector lengths differ: 2 != 1")
    );
}
