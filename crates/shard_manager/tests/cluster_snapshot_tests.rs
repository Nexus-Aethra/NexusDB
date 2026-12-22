//! ⭐ 推理地基 P1: 集群级提交代际快照.
//!
//! 验证跨 shard 的真实行为:
//! - 快照能采集到每个 shard 的代际
//! - 写入使对应 shard 代际推进, 快照随之失效
//! - 无写入时两次快照相同 (推导可复现)
//! - 能定位是哪一片 shard 变了

use shard_manager::{ClusterSnapshot, ShardManager, ShardManagerOptions};

fn open_mgr(dir: &std::path::Path, shards: usize) -> ShardManager {
    let opts = ShardManagerOptions::new(shards, dir.to_path_buf());
    let mgr = ShardManager::open(opts).expect("open");
    mgr.create_db("default").expect("create db");
    mgr.create_table("default", "default")
        .expect("create table");
    mgr
}

#[test]
fn cluster_snapshot_covers_every_shard() {
    let tmp = tempfile::tempdir().unwrap();
    let mgr = open_mgr(tmp.path(), 3);

    let snap = mgr.cluster_snapshot();
    assert!(snap.is_valid(), "快照应采集成功");
    let epochs = snap.epochs.as_ref().expect("epochs");
    assert_eq!(epochs.len(), 3, "必须覆盖全部 3 个 shard");

    mgr.close().expect("close");
}

#[test]
fn snapshot_is_stable_without_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let mgr = open_mgr(tmp.path(), 2);

    let a = mgr.cluster_snapshot();
    let b = mgr.cluster_snapshot();

    assert!(
        a.is_stable_until(&b),
        "无写入时两次快照必须一致: {a:?} vs {b:?}"
    );
    assert_eq!(a.changed_shards(&b), Some(vec![]));

    mgr.close().expect("close");
}

#[test]
fn write_makes_snapshot_stale_and_locates_shard() {
    let tmp = tempfile::tempdir().unwrap();
    let mgr = open_mgr(tmp.path(), 2);

    let before = mgr.cluster_snapshot();
    mgr.put("default", "default", b"alice", b"v1", 0)
        .expect("put");
    let after = mgr.cluster_snapshot();

    assert!(!before.is_stable_until(&after), "写入后快照必须失效");
    let changed = before.changed_shards(&after).expect("locate");
    assert_eq!(
        changed.len(),
        1,
        "单 key 写入只应推进一个 shard: {changed:?}"
    );

    // 该 shard 应恰好是这条 key 的路由目标
    let routed = mgr.route("default", "default", b"alice");
    assert_eq!(changed[0], routed, "变动的 shard 应与路由目标一致");

    mgr.close().expect("close");
}

#[test]
fn read_does_not_invalidate_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let mgr = open_mgr(tmp.path(), 2);

    mgr.put("default", "default", b"k", b"v", 0).expect("put");
    let before = mgr.cluster_snapshot();
    let got = mgr.get("default", "default", b"k", 0).expect("get");
    assert_eq!(got, Some(b"v".to_vec()));
    let after = mgr.cluster_snapshot();

    assert!(
        before.is_stable_until(&after),
        "只读不应让集群快照失效, 否则推导永远无法收敛"
    );

    mgr.close().expect("close");
}

#[test]
fn invalid_snapshot_is_never_stable() {
    // 采集失败 (None) 必须被当作不可信, 不能当作稳定.
    let bad = ClusterSnapshot { epochs: None };
    let good = ClusterSnapshot {
        epochs: Some(vec![0, 0]),
    };
    assert!(!bad.is_valid());
    assert!(!bad.is_stable_until(&good), "无效快照不得判定为稳定");
    assert!(!good.is_stable_until(&bad), "无效快照不得判定为稳定");
    assert_eq!(bad.changed_shards(&good), None);
}

#[test]
fn length_mismatch_is_not_stable() {
    let a = ClusterSnapshot {
        epochs: Some(vec![0, 0]),
    };
    let b = ClusterSnapshot {
        epochs: Some(vec![0, 0, 0]),
    };
    assert!(!a.is_stable_until(&b), "shard 数不一致不得判定为稳定");
    assert_eq!(a.changed_shards(&b), None);
}
