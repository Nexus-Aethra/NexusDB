//! Cache incarnation regression for drop/recreate.

use shard_manager::{
    BatchOp, BatchResult, RoutingConfig, ShardManager, ShardManagerOptions, set_active_routing,
};
use storage::{VectorMeta, VectorMetric, vector};

fn payload(values: &[f32]) -> Vec<u8> {
    let mut meta = VectorMeta::new(values.len() as u32);
    meta.metric = Some(VectorMetric::L2);
    vector::encode(&meta, values)
}

#[test]
fn recreated_table_does_not_read_deleted_cached_extent() {
    set_active_routing(RoutingConfig::affinity(2)).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let mgr = ShardManager::open(ShardManagerOptions::new(1, tmp.path().to_path_buf())).unwrap();
    mgr.create_db("default").unwrap();
    mgr.create_table("default", "vectors").unwrap();
    let put = |values: &[f32]| BatchOp::PutVec {
        db: "default".into(),
        table: "vectors".into(),
        scope: "docs".into(),
        key: b"a".to_vec(),
        val: payload(values),
    };
    assert!(matches!(
        mgr.batch_ops(&[put(&[1.0, 0.0])])[0],
        BatchResult::PutVecOk(_)
    ));
    let search = BatchOp::VecSearch {
        db: "default".into(),
        table: "vectors".into(),
        scope: "docs".into(),
        prefix: b"vec:docs:".to_vec(),
        query: vec![1.0, 0.0],
        metric: VectorMetric::L2,
        k: 1,
    };
    mgr.batch_ops(std::slice::from_ref(&search));
    mgr.batch_ops(&[search]);
    assert!(matches!(
        mgr.batch_ops(&[BatchOp::DropTableOp {
            db: "default".into(),
            table: "vectors".into(),
        }])[0],
        BatchResult::PutOk
    ));
    mgr.create_table("default", "vectors").unwrap();
    assert!(matches!(
        mgr.batch_ops(&[put(&[9.0, 9.0])])[0],
        BatchResult::PutVecOk(_)
    ));
    assert_eq!(
        mgr.batch_ops(&[BatchOp::GetVec {
            db: "default".into(),
            table: "vectors".into(),
            scope: "docs".into(),
            key: b"a".to_vec(),
        }])[0],
        BatchResult::GetVecValue(Some(payload(&[9.0, 9.0])))
    );
    mgr.close().unwrap();
}
