//! BatchOp vector routing and affinity regression tests.

use shard_manager::{
    BatchOp, BatchResult, RoutingConfig, ShardManager, ShardManagerOptions, set_active_routing,
};
use storage::{VectorMeta, VectorMetric, vector};

fn payload(values: &[f32]) -> Vec<u8> {
    let mut meta = VectorMeta::new(values.len() as u32);
    meta.metric = Some(VectorMetric::L2);
    vector::encode(&meta, values)
}

fn search() -> BatchOp {
    BatchOp::VecSearch {
        db: "default".into(),
        table: "vectors".into(),
        scope: "docs".into(),
        prefix: b"vec:docs:".to_vec(),
        query: vec![1.0, 0.0],
        metric: VectorMetric::L2,
        k: 2,
    }
}

#[test]
fn batch_vector_ops_use_full_key_routing_and_reject_hash_search() {
    set_active_routing(RoutingConfig::affinity(2)).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let mgr = ShardManager::open(ShardManagerOptions::new(3, tmp.path().to_path_buf())).unwrap();
    mgr.create_db("default").unwrap();
    mgr.create_table("default", "vectors").unwrap();

    let put = |key: &[u8], values: &[f32]| BatchOp::PutVec {
        db: "default".into(),
        table: "vectors".into(),
        scope: "docs".into(),
        key: key.to_vec(),
        val: payload(values),
    };
    let results = mgr.batch_ops(&[
        put(b"a", &[1.0, 0.0]),
        put(b"b", &[0.0, 1.0]),
        BatchOp::GetVec {
            db: "default".into(),
            table: "vectors".into(),
            scope: "docs".into(),
            key: b"a".to_vec(),
        },
        search(),
    ]);
    assert!(matches!(results[0], BatchResult::PutVecOk(_)));
    assert!(matches!(results[1], BatchResult::PutVecOk(_)));
    assert_eq!(
        results[2],
        BatchResult::GetVecValue(Some(payload(&[1.0, 0.0])))
    );
    let BatchResult::VecSearchResults(hits) = &results[3] else {
        panic!("unexpected search result: {:?}", results[3]);
    };
    assert_eq!(hits.len(), 2);

    assert_eq!(
        mgr.batch_ops(&[BatchOp::PutVec {
            db: "default".into(),
            table: "vectors".into(),
            scope: "bad:scope".into(),
            key: b"x".to_vec(),
            val: payload(&[1.0]),
        }])[0],
        BatchResult::Error("ERR_INVALID_SCOPE".into())
    );
    assert_eq!(
        mgr.batch_ops(&[BatchOp::VecSearch {
            db: "default".into(),
            table: "vectors".into(),
            scope: "docs".into(),
            prefix: b"vec:other:".to_vec(),
            query: vec![1.0, 0.0],
            metric: VectorMetric::L2,
            k: 1,
        }])[0],
        BatchResult::Error("ERR_VECSEARCH_SINGLE_SCOPE".into())
    );

    mgr.close().unwrap();
}
