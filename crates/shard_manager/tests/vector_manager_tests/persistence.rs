use super::*;

#[test]
fn vector_put_uses_single_layer_vector_table() {
    pollster::block_on(async {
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
        engine.create_table("default", "vectors").await.unwrap();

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

        let entry = engine
            .table_entry("default", "vectors")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            entry.table_format(),
            Some(storage::table_directory::TableFormat::Vector {
                index_type: storage::vector_table::VectorIndexType::Flat
            })
        );
        assert_eq!(
            engine.vector_table_live_count("default", "vectors"),
            Some(1)
        );
        assert!(!tmp.path().join("vector_arena").exists());

        engine.flush().await.unwrap();
        let meta = engine.vector_table_meta("default", "vectors").unwrap();
        assert_eq!(meta.extents.len(), 1);
        assert_eq!(meta.extents[0].record_count, 1);
        assert!(meta.extents[0].extent.file_id >= storage::extent::EXTENT_FILE_ID_BASE);
        let extent_path =
            storage::extent::extent_file_path(tmp.path(), meta.extents[0].extent.file_id);
        assert!(
            extent_path.exists(),
            "vector body must live in an existing .block file"
        );

        let got = indices
            .get(&mut engine, "default", "vectors", "scope", b"a")
            .unwrap()
            .unwrap();
        assert_eq!(got, payload(&[1.0, 2.0]));
        let _ = reference;
        engine.close().await.unwrap();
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
fn rebuild_reloads_single_layer_vector_table_from_disk() {
    pollster::block_on(async {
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
        let second = indices
            .put(
                &mut engine,
                "default",
                "vectors",
                "scope",
                b"b",
                &payload(&[0.0, 1.0]),
            )
            .unwrap();
        assert_eq!(first.generation, 1);
        assert_eq!(second.generation, 1);
        engine.flush().await.unwrap();
        engine.close().await.unwrap();

        let mut engine = StorageEngine::open(OpenOptions {
            block_root: tmp.path().to_path_buf(),
            block_dir: Some(tmp.path().to_path_buf()),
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
            Some(payload(&[1.0, 0.0]))
        );
        assert_eq!(
            indices
                .get(&mut engine, "default", "vectors", "scope", b"b")
                .unwrap(),
            Some(payload(&[0.0, 1.0]))
        );
        let hits = indices
            .search(
                &mut engine,
                "default",
                "vectors",
                &IndexSearchRequest::new("scope".into(), vec![1.0, 0.0], VectorMetric::L2, 2),
            )
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].key, b"a".to_vec());
        engine.close().await.unwrap();
    });
}
