//! 验证 ShardManager API 与 worker 路由在 affinity 下落到同一 shard.

use shard_manager::{RoutingConfig, ShardManager, ShardManagerOptions, set_active_routing};

#[test]
fn manager_api_uses_active_affinity_routing() {
    set_active_routing(RoutingConfig::affinity(2)).expect("set affinity");
    let tmp = tempfile::tempdir().unwrap();
    let mgr =
        ShardManager::open(ShardManagerOptions::new(4, tmp.path().to_path_buf())).expect("open");
    mgr.create_db("default").expect("create db");
    mgr.create_table("default", "default")
        .expect("create table");

    let key = b"person:1000:name";
    let worker_shard = shard_manager::route_active("default", "default", key, 4);
    assert_eq!(mgr.route("default", "default", key), worker_shard);

    let before = mgr.cluster_snapshot();
    mgr.put("default", "default", key, b"Ada", 0).expect("put");
    let after = mgr.cluster_snapshot();
    let changed = before.changed_shards(&after).expect("changed shards");
    assert_eq!(
        changed,
        vec![worker_shard],
        "manager API 必须与 worker 路由一致"
    );

    assert_eq!(
        mgr.get("default", "default", key, 0).expect("get"),
        Some(b"Ada".to_vec())
    );
    mgr.close().expect("close");
}
