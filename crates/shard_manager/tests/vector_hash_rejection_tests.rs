//! Hash-routing rejection for vector search BatchOps.

use shard_manager::{
    BatchOp, BatchResult, RoutingConfig, ShardManager, ShardManagerOptions, set_active_routing,
};
use storage::VectorMetric;

#[test]
fn hash_routing_rejects_vector_search_batch_op() {
    set_active_routing(RoutingConfig::hash()).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let mgr = ShardManager::open(ShardManagerOptions::new(2, tmp.path().to_path_buf())).unwrap();
    mgr.create_db("default").unwrap();
    mgr.create_table("default", "vectors").unwrap();
    let result = mgr.batch_ops(&[BatchOp::VecSearch {
        db: "default".into(),
        table: "vectors".into(),
        scope: "docs".into(),
        prefix: b"vec:docs:".to_vec(),
        query: vec![1.0, 0.0],
        metric: VectorMetric::L2,
        k: 1,
    }]);
    assert_eq!(
        result[0],
        BatchResult::Error("ERR_VECSEARCH_REQUIRES_AFFINITY".into())
    );
    mgr.close().unwrap();
}
