use super::*;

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
fn legacy_tag_vec_get_is_unchanged_and_non_vector_tables_are_not_converted() {
    let (_tmp, mgr) = setup();
    mgr.create_table("default", "fresh").unwrap();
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
        BatchOp::PutVec {
            db: db(),
            table: Arc::from("fresh"),
            scope: "scope".into(),
            key: b"same".to_vec(),
            val: canonical.clone(),
        },
        BatchOp::GetVec {
            db: db(),
            table: Arc::from("fresh"),
            scope: "scope".into(),
            key: b"same".to_vec(),
        },
    ]);

    assert_eq!(results[0], BatchResult::PutOk);
    assert_eq!(results[1], BatchResult::GetValue(Some(legacy.clone())));
    assert!(matches!(results[2], BatchResult::Error(_)));
    assert_eq!(results[3], BatchResult::GetValue(Some(legacy)));
    assert!(matches!(results[4], BatchResult::PutVecOk(_)));
    assert_eq!(results[5], BatchResult::GetVecValue(Some(canonical)));
    mgr.close().unwrap();
}

#[test]
fn read_only_vector_ops_do_not_upgrade_segment_table() {
    let (_tmp, mgr) = setup();
    mgr.create_table("default", "cold").unwrap();
    let cold: Arc<str> = Arc::from("cold");
    let results = mgr.batch_ops(&[
        BatchOp::GetVec {
            db: db(),
            table: cold.clone(),
            scope: "scope".into(),
            key: b"missing".to_vec(),
        },
        BatchOp::VecSearch {
            db: db(),
            table: cold.clone(),
            scope: "scope".into(),
            prefix: b"vec:scope:".to_vec(),
            query: vec![1.0, 0.0],
            metric: VectorMetric::L2,
            k: 2,
        },
        BatchOp::DeleteVec {
            db: db(),
            table: cold.clone(),
            scope: "scope".into(),
            key: b"missing".to_vec(),
        },
        BatchOp::Put {
            db: db(),
            table: cold,
            key: b"kv".to_vec(),
            val: vec![TAG_VEC],
        },
    ]);
    assert_eq!(results[0], BatchResult::GetVecValue(None));
    assert_eq!(results[1], BatchResult::VecSearchResults(Vec::new()));
    assert_eq!(results[2], BatchResult::DeleteExisted(false));
    assert_eq!(results[3], BatchResult::PutOk);
    mgr.close().unwrap();
}

#[test]
fn vector_table_rejects_scan_keys_and_table_scan() {
    let (_tmp, mgr) = setup();
    assert!(matches!(
        mgr.batch_ops(&[put_vec(b"a", "scope", payload(&[1.0, 0.0]))])[0],
        BatchResult::PutVecOk(_)
    ));
    let results = mgr.batch_ops(&[
        BatchOp::TableScan {
            db: db(),
            table: table(),
            limit: 0,
        },
        BatchOp::ScanKeys {
            db: db(),
            table: table(),
            start: Vec::new(),
            end: Vec::new(),
            prefix: Vec::new(),
            limit: 0,
            with_values: false,
        },
        get_vec(b"missing", "scope"),
        search("missing", &[1.0, 0.0], 10),
        delete_vec(b"missing", "scope"),
    ]);
    for result in &results[..2] {
        let BatchResult::Error(msg) = result else {
            panic!("expected vector-table format error, got {result:?}");
        };
        assert!(
            msg.contains("vector table") && !msg.contains("bad page type"),
            "unexpected scan error: {msg}"
        );
    }
    assert_eq!(results[2], BatchResult::GetVecValue(None));
    assert_eq!(results[3], BatchResult::VecSearchResults(Vec::new()));
    assert_eq!(results[4], BatchResult::DeleteExisted(false));
    let catalog = mgr.batch_ops(&[BatchOp::CatalogDump { db: db() }]);
    assert!(
        matches!(catalog[0], BatchResult::Catalog(_)),
        "CatalogDump must skip vector tables instead of failing: {:?}",
        catalog[0]
    );
    mgr.close().unwrap();
}
