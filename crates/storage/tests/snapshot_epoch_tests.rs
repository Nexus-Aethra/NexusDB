//! ⭐ 推理地基 P1: 提交代际 / 快照令牌的集成验证.
//!
//! 这些测试直接驱动 StorageEngine 的真实写入路径, 验证:
//! - 空库代际为 0
//! - 每次物理写入推进代际
//! - 快照令牌能捕获代际, 并正确判定 Stable / Stale
//! - 只读操作不推进代际 (否则推导永远无法判定稳定)

use storage::OpenOptions;
use storage::StorageEngine;

fn open_engine(dir: &std::path::Path) -> StorageEngine {
    let opts = OpenOptions {
        block_root: dir.to_path_buf(),
        block_dir: None,
        db_name: Some("default".to_string()),
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: storage::IoBackend::StdFs,
        io_config: storage::IoBackendConfig::default(),
        wal_mode: storage::wal::WalMode::default(),
    };
    let mut engine = pollster::block_on(StorageEngine::open(opts)).expect("open engine");
    // 建库建表本身也是写入; 先建好, 让各测试从稳定基线开始.
    pollster::block_on(engine.create_db("default")).expect("create db");
    pollster::block_on(engine.create_table("default", "default")).expect("create table");
    engine
}

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    pollster::block_on(f)
}

#[test]
fn fresh_engine_starts_at_epoch_zero() {
    // 未建库建表的空引擎: 代际必须为 0.
    let tmp = tempfile::tempdir().unwrap();
    let opts = OpenOptions {
        block_root: tmp.path().to_path_buf(),
        block_dir: None,
        db_name: Some("default".to_string()),
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: storage::IoBackend::StdFs,
        io_config: storage::IoBackendConfig::default(),
        wal_mode: storage::wal::WalMode::default(),
    };
    let engine = pollster::block_on(StorageEngine::open(opts)).expect("open engine");
    assert_eq!(engine.commit_epoch(), storage::snapshot::CommitEpoch::ZERO);
}

#[test]
fn put_advances_epoch_by_one() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    let before = engine.commit_epoch();

    block_on(engine.table_put("default", "default", b"k1", b"v1")).expect("put");

    let after = engine.commit_epoch();
    assert!(
        after > before,
        "写入必须推进代际: before={before:?} after={after:?}"
    );
    assert_eq!(after.get(), before.get() + 1, "单次写入应恰好 +1");
}

#[test]
fn multiple_puts_advance_monotonically() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    let mut prev = engine.commit_epoch().get();

    for i in 0..10u32 {
        let key = format!("k{i}");
        block_on(engine.table_put("default", "default", key.as_bytes(), b"v")).expect("put");
        let cur = engine.commit_epoch().get();
        assert_eq!(cur, prev + 1, "第 {i} 次写入后应恰好 +1");
        prev = cur;
    }
}

#[test]
fn snapshot_is_stable_without_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    block_on(engine.table_put("default", "default", b"k", b"v")).expect("put");

    let token = engine.snapshot_token();
    // 只读: 不应推进代际
    let _ = block_on(engine.table_get("default", "default", b"k")).expect("get");

    assert!(
        engine.snapshot_status(token).is_stable(),
        "只读操作不应让快照失效"
    );
}

#[test]
fn snapshot_becomes_stale_after_write() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    block_on(engine.table_put("default", "default", b"k", b"v1")).expect("put");

    let token = engine.snapshot_token();
    block_on(engine.table_put("default", "default", b"k", b"v2")).expect("put 2");

    let status = engine.snapshot_status(token);
    assert!(!status.is_stable(), "写入后快照必须失效");
    match status {
        storage::snapshot::SnapshotStatus::Stale {
            token_epoch,
            current_epoch,
        } => {
            assert!(current_epoch > token_epoch, "当前代际应大于令牌代际");
        }
        other => panic!("期望 Stale, 实际 {other:?}"),
    }
}

#[test]
fn delete_advances_epoch() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    block_on(engine.table_put("default", "default", b"k", b"v")).expect("put");

    let token = engine.snapshot_token();
    block_on(engine.table_delete("default", "default", b"k")).expect("delete");

    assert!(
        !engine.snapshot_status(token).is_stable(),
        "删除也是写入, 必须让快照失效"
    );
}

#[test]
fn empty_delete_does_not_advance_epoch() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    let before = engine.commit_epoch();
    let deleted =
        block_on(engine.table_delete("default", "default", b"missing")).expect("delete missing");
    assert!(!deleted);
    assert_eq!(engine.commit_epoch(), before);
}

#[test]
fn failed_ddl_is_conservatively_counted_as_change() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    let before = engine.commit_epoch();
    let err = block_on(engine.create_db("default")).expect_err("duplicate db");
    assert!(!err.to_string().is_empty());
    assert!(
        engine.commit_epoch().get() > before.get(),
        "DDL 失败也不能产生假稳定"
    );
}

#[test]
fn table_put_many_advances_epoch_per_item() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    let before = engine.commit_epoch();
    let pairs = vec![
        (b"a".to_vec(), b"1".to_vec()),
        (b"b".to_vec(), b"2".to_vec()),
        (b"c".to_vec(), b"3".to_vec()),
    ];
    block_on(engine.table_put_many("default", "default", &pairs)).expect("mset");
    assert_eq!(engine.commit_epoch().get(), before.get() + 3);
}

#[test]
fn empty_batch_does_not_advance_epoch() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    let before = engine.commit_epoch();
    block_on(engine.table_put_many("default", "default", &[])).expect("empty mset");
    assert_eq!(engine.commit_epoch(), before);
}

#[test]
fn ddl_changes_advance_epoch() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    let before = engine.commit_epoch();
    block_on(engine.create_db("db2")).expect("create db");
    assert_eq!(engine.commit_epoch().get(), before.get() + 1);
    let before = engine.commit_epoch();
    block_on(engine.create_table("db2", "t")).expect("create table");
    assert_eq!(engine.commit_epoch().get(), before.get() + 1);
    let before = engine.commit_epoch();
    block_on(engine.drop_table("db2", "t")).expect("drop table");
    assert_eq!(engine.commit_epoch().get(), before.get() + 1);
    let before = engine.commit_epoch();
    block_on(engine.drop_db("db2")).expect("drop db");
    assert_eq!(engine.commit_epoch().get(), before.get() + 1);
}

#[test]
fn segment_transaction_advances_epoch_per_operation() {
    use storage::segment_txn::TxnWriteOp;
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    let before = engine.commit_epoch();
    let ops = vec![
        TxnWriteOp::Put {
            db: "default".into(),
            table: "default".into(),
            key: b"tx-a".to_vec(),
            value: b"1".to_vec(),
        },
        TxnWriteOp::Put {
            db: "default".into(),
            table: "default".into(),
            key: b"tx-b".to_vec(),
            value: b"2".to_vec(),
        },
    ];
    let n = block_on(engine.apply_segment_txn(&ops))
        .expect("txn")
        .unwrap();
    assert_eq!(n, 2);
    assert_eq!(engine.commit_epoch().get(), before.get() + 2);
}

#[test]
fn segment_transaction_delete_advances_epoch() {
    use storage::segment_txn::TxnWriteOp;
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    block_on(engine.table_put("default", "default", b"tx-del", b"v")).expect("put");
    let before = engine.commit_epoch();
    let ops = vec![TxnWriteOp::Delete {
        db: "default".into(),
        table: "default".into(),
        key: b"tx-del".to_vec(),
    }];
    block_on(engine.apply_segment_txn(&ops)).expect("txn delete");
    assert_eq!(engine.commit_epoch().get(), before.get() + 1);
}

#[test]
fn token_reports_its_epoch() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open_engine(tmp.path());
    block_on(engine.table_put("default", "default", b"a", b"1")).expect("put");
    block_on(engine.table_put("default", "default", b"b", b"2")).expect("put");

    let token = engine.snapshot_token();
    assert_eq!(token.epoch(), engine.commit_epoch());
    assert!(token.to_string().starts_with("snapshot@epoch="));
}
