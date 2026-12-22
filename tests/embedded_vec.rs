use nexusdb::vector::{VectorMetric, parse_point_key, parse_search_prefix};
use nexusdb::{EmbeddedOptions, NexusDb};
use shard_manager::{RoutingConfig, set_active_routing};

#[test]
fn embedded_vector_roundtrip_search_and_delete() {
    set_active_routing(RoutingConfig::affinity(2)).expect("affinity routing");
    let temp = tempfile::tempdir().unwrap();
    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 3;
    let db = NexusDb::open(options).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app.create_table("vectors").unwrap();

    table
        .put_vec(
            b"vec:docs:a",
            3,
            VectorMetric::L2,
            "model-a",
            "v1",
            &[1.0, 0.0, 0.0],
        )
        .unwrap();
    table
        .put_vec(
            b"vec:docs:b",
            3,
            VectorMetric::L2,
            "model-a",
            "v1",
            &[0.0, 1.0, 0.0],
        )
        .unwrap();
    table
        .put_vec(
            b"vec:other:c",
            3,
            VectorMetric::L2,
            "model-a",
            "v1",
            &[1.0, 0.0, 0.0],
        )
        .unwrap();

    let stored = table.get_vec(b"vec:docs:a").unwrap().unwrap();
    assert_eq!(stored.meta.dim, 3);
    assert_eq!(stored.meta.metric, Some(VectorMetric::L2));
    assert_eq!(stored.meta.model_id, "model-a");
    assert_eq!(stored.meta.model_version, "v1");
    assert_eq!(stored.values, vec![1.0, 0.0, 0.0]);
    assert!(table.get_vec(b"vec:docs:missing").unwrap().is_none());

    let hits = table
        .vec_search(b"vec:docs:", 3, VectorMetric::L2, 2, &[1.0, 0.0, 0.0])
        .unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].id, b"a");
    assert_eq!(hits[0].score, 0.0);
    assert_eq!(hits[1].id, b"b");
    assert!((hits[1].score - 2.0_f32.sqrt()).abs() < 1e-6);

    assert!(
        table
            .vec_search(b"vec:empty:", 3, VectorMetric::L2, 2, &[1.0, 0.0, 0.0])
            .unwrap()
            .is_empty()
    );

    assert!(table.delete_vec(b"vec:docs:a").unwrap());
    assert!(table.get_vec(b"vec:docs:a").unwrap().is_none());
    assert!(!table.delete_vec(b"vec:docs:a").unwrap());

    drop(table);
    drop(app);
    db.close().unwrap();
}

#[test]
fn vector_key_and_prefix_contract() {
    assert_eq!(
        parse_point_key(b"vec:docs:article:1").unwrap(),
        (b"docs".as_slice(), b"article:1".as_slice())
    );
    assert!(parse_point_key(b"vec::article-1").is_err());
    assert!(parse_point_key(b"vec:docs:").is_err());
    assert!(parse_point_key(b"docs:article-1").is_err());

    assert_eq!(parse_search_prefix(b"vec:docs:").unwrap(), b"docs");
    assert!(parse_search_prefix(b"vec::").is_err());
    assert!(parse_search_prefix(b"vec:docs").is_err());
    assert!(parse_search_prefix(b"vec:docs:article:").is_err());
}

#[test]
fn embedded_create_vector_table_fixes_index_type_and_persists() {
    use nexusdb::vector::VectorIndexType;

    set_active_routing(RoutingConfig::affinity(2)).expect("affinity routing");
    let temp = tempfile::tempdir().unwrap();
    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 3;
    let db = NexusDb::open(options.clone()).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app
        .create_vector_table("vectors", VectorIndexType::Flat)
        .unwrap();
    table
        .put_vec(
            b"vec:docs:a",
            2,
            VectorMetric::L2,
            "model-a",
            "v1",
            &[1.0, 0.0],
        )
        .unwrap();
    let hits = table
        .vec_search(b"vec:docs:", 2, VectorMetric::L2, 1, &[1.0, 0.0])
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, b"a");

    // The index family is immutable once the table exists.
    let err = app
        .create_vector_table("vectors", VectorIndexType::Ivf)
        .err()
        .expect("changing fixed index type must fail");
    assert!(
        err.to_string().contains("already exists") || err.to_string().contains("index"),
        "unexpected error: {err}"
    );

    drop(table);
    drop(app);
    db.close().unwrap();

    let db = NexusDb::open(options).unwrap();
    let app = db.database("app").unwrap();
    let restored = app.table("vectors");
    let got = restored.get_vec(b"vec:docs:a").unwrap().unwrap();
    assert_eq!(got.values, vec![1.0, 0.0]);
    drop(restored);
    drop(app);
    db.close().unwrap();
}
