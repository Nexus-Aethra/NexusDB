use super::*;

#[test]
fn flat_search_uses_the_bounded_host_cache() {
    pollster::block_on(async {
        let (tmp, mut engine) = open_engine().await;
        let mut indices = VectorIndexManager::new(tmp.path().to_path_buf(), WalMode::Off);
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
        indices
            .put(
                &mut engine,
                "default",
                "vectors",
                "scope",
                b"b",
                &payload(&[0.0, 1.0]),
            )
            .unwrap();
        engine.flush().await.unwrap();
        let request = IndexSearchRequest::new("scope".into(), vec![1.0, 0.0], VectorMetric::L2, 2);
        for _ in 0..3 {
            indices
                .search(&mut engine, "default", "vectors", &request)
                .unwrap();
        }
        let stats = indices.cache_stats();
        assert!(stats.host_vector_bytes > 0);
        assert!(
            stats.host_vector_bytes
                <= storage::vector_cache::VectorBudget::default().host_vector_cache_bytes
        );
        assert!(stats.hits > 0);
        engine.close().await.unwrap();
    });
}

#[test]
fn overwrite_advances_generation_and_delete_removes_key() {
    pollster::block_on(async {
        let (tmp, mut engine) = open_engine().await;
        let mut indices = VectorIndexManager::new(tmp.path().to_path_buf(), WalMode::Off);
        let first = indices
            .put(
                &mut engine,
                "default",
                "vectors",
                "scope",
                b"key",
                &payload(&[1.0, 0.0]),
            )
            .unwrap();
        let second = indices
            .put(
                &mut engine,
                "default",
                "vectors",
                "scope",
                b"key",
                &payload(&[0.0, 1.0]),
            )
            .unwrap();
        assert_eq!(second.vector_id, first.vector_id);
        assert_eq!(second.generation, first.generation + 1);
        assert_eq!(
            indices
                .get(&mut engine, "default", "vectors", "scope", b"key")
                .unwrap(),
            Some(payload(&[0.0, 1.0]))
        );
        let metadata = indices
            .metadata("default", "vectors", "scope")
            .expect("scope metadata");
        assert_eq!(metadata.scope, "scope");
        assert_eq!(metadata.algorithm, "flat");
        assert_eq!(metadata.version, 1);

        assert!(
            indices
                .delete(&mut engine, "default", "vectors", "scope", b"key")
                .unwrap()
        );
        assert!(
            !indices
                .delete(&mut engine, "default", "vectors", "scope", b"key")
                .unwrap()
        );
        assert_eq!(
            indices
                .get(&mut engine, "default", "vectors", "scope", b"key")
                .unwrap(),
            None
        );
        engine.close().await.unwrap();
    });
}

#[test]
fn top_k_breaks_distance_ties_by_key_byte_order() {
    pollster::block_on(async {
        let (tmp, mut engine) = open_engine().await;
        let mut indices = VectorIndexManager::new(tmp.path().to_path_buf(), WalMode::Off);
        // Insert in reverse key order.
        indices
            .put(
                &mut engine,
                "default",
                "vectors",
                "scope",
                b"z",
                &payload(&[1.0, 0.0]),
            )
            .unwrap();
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

        let hits = indices
            .search(
                &mut engine,
                "default",
                "vectors",
                &IndexSearchRequest::new("scope".into(), vec![1.0, 0.0], VectorMetric::L2, 2),
            )
            .unwrap();
        assert_eq!(keys(&hits), vec![b"a".to_vec(), b"z".to_vec()]);
        assert_eq!(hits[0].distance, 0.0);
        assert_eq!(hits[1].distance, 0.0);
        engine.close().await.unwrap();
    });
}

#[test]
fn search_future_detects_writes_between_snapshot_and_poll() {
    pollster::block_on(async {
        let (tmp, mut engine) = open_engine().await;
        let mut indices = VectorIndexManager::new(tmp.path().to_path_buf(), WalMode::Off);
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
        indices
            .put(
                &mut engine,
                "default",
                "vectors",
                "scope",
                b"b",
                &payload(&[0.0, 1.0]),
            )
            .unwrap();
        let request = IndexSearchRequest::new("scope".into(), vec![1.0, 0.0], VectorMetric::L2, 2);
        let future = indices.search_future(&mut engine, "default", "vectors", &request);
        indices
            .put(
                &mut engine,
                "default",
                "vectors",
                "scope",
                b"c",
                &payload(&[0.2, 0.3]),
            )
            .unwrap();
        let result = future.await;
        assert!(
            matches!(result, Err(IndexError::Stale { .. })),
            "snapshot created before concurrent write must report stale: {result:?}"
        );
        engine.close().await.unwrap();
    });
}
