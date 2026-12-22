//! ShardManager::open 必须锁定进程级路由配置, 防止之后改配置造成分叉.

use shard_manager::{RoutingConfig, ShardManager, ShardManagerOptions, set_active_routing};

#[test]
fn open_locks_default_routing() {
    let tmp = tempfile::tempdir().unwrap();
    let mgr =
        ShardManager::open(ShardManagerOptions::new(2, tmp.path().to_path_buf())).expect("open");
    let err =
        set_active_routing(RoutingConfig::affinity(2)).expect_err("open 后不允许切换到不同路由");
    assert!(err.contains("already initialized"), "{err}");
    mgr.close().expect("close");
}
