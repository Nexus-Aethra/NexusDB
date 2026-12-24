use super::replay::is_stale_replay_err;

#[test]
fn stale_replay_err_classification() {
    // 陈旧记录 (drop 后残留) → 静默计次
    assert!(is_stale_replay_err(&RegistryError::DbNotFound(
        "gone".into()
    )));
    assert!(is_stale_replay_err(&RegistryError::TableNotFound(
        "db".into(),
        "t".into()
    )));
    // 真实故障 → 必须显式记录
    for e in [
        RegistryError::Io(std::io::Error::other("disk")),
        RegistryError::TableOp("corrupt".into()),
        RegistryError::WrongType,
        RegistryError::BadValueSize(3),
        RegistryError::NonUtf8Name,
        RegistryError::TxnCommittedButPublishFailed {
            txn_id: 9,
            detail: "publish failed".into(),
        },
    ] {
        assert!(!is_stale_replay_err(&e), "{e:?} 不得被当作陈旧记录静默吞掉");
    }
}

/// A transaction whose TxnCommit record is durable but whose publish phase
/// failed can only be completed by replay. Closing the engine must keep the WAL
/// segments that hold that commit; purging them would persist the published
/// prefix and lose the rest forever.
#[test]
fn close_keeps_wal_when_a_committed_txn_still_needs_replay() {
    use crate::wal::{WalMode, WalWriter};

    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let opts = OpenOptions {
            block_root: root.clone(),
            block_dir: Some(root.clone()),
            db_name: None,
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: WalMode::Strict,
        };
        let mut engine = StorageEngine::open(opts.clone()).await.expect("open");
        engine.create_db("app").await.expect("create db");
        engine
            .create_table("app", "kv")
            .await
            .expect("create table");
        engine
            .table_put("app", "kv", b"k1", b"v1")
            .await
            .expect("put");
        engine.wal_barrier().await.expect("barrier");
        engine.wal_seal().expect("seal");
        assert!(
            !WalWriter::existing_segments(&root, 0)
                .expect("list segments")
                .is_empty(),
            "a sealed WAL segment must exist before the simulated failure"
        );

        // Simulate "TxnCommit is durable, publish failed": the only durable copy
        // of the whole transaction is the WAL.
        engine.registry.replay_required = true;
        engine.close().await.expect("close");

        assert!(
            !WalWriter::existing_segments(&root, 0)
                .expect("list segments")
                .is_empty(),
            "close must not purge a WAL that still holds a committed txn"
        );

        let mut engine2 = StorageEngine::open(opts).await.expect("reopen");
        assert_eq!(
            engine2
                .table_get("app", "kv", b"k1")
                .await
                .expect("get")
                .as_deref(),
            Some(b"v1".as_ref())
        );
        engine2.close().await.expect("close 2");
    });
}
use super::*;
use crate::registry::RegistryError;
use crate::types::{DEFAULT_DB_ID, DEFAULT_DB_NAME, IoBackend, IoBackendConfig, PAGE_SIZE};
use std::path::PathBuf;

/// **T17 测试 helper**: 跑 async 测试在一个新的 scheduler 上.
///
/// 模式 (跟 pager_io.rs 单元测试一致):
/// 1. 新建 SchedHandle
/// 2. set_current 让 storage engine 的 with_current 能找到 scheduler
/// 3. spawn_on 提交 future
/// 4. drive_until_idle 驱动 scheduler 直到没有 ready 任务
/// 5. pollster::block_on 等 JoinHandle 完成
fn run_async<F>(f: F) -> F::Output
where
    F: std::future::Future<Output = ()> + 'static,
{
    let rt = scheduler::SchedHandle::new(scheduler::Scheduler::new());
    rt.set_current();
    let h = scheduler::spawn_on(&rt, f);
    let _ = rt.clone().drive_blocking(100_000);
    pollster::block_on(h).unwrap()
}

#[test]
fn open_options_default_values() {
    let opts = OpenOptions::default();
    assert_eq!(opts.block_root, PathBuf::from("./data"));
    assert!(opts.block_dir.is_none());
    assert_eq!(opts.shard_id, 0);
    assert!(opts.create_if_missing);
    assert_eq!(opts.chunk_cache_size, 8);
}

#[test]
fn open_options_zero_cache_size_errors() {
    let opts = OpenOptions {
        block_root: PathBuf::from("/tmp/anywhere"),
        block_dir: None,
        db_name: None,
        shard_id: 0,
        create_if_missing: false,
        chunk_cache_size: 0,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: crate::wal::WalMode::Off,
    };
    let result = StorageEngine::open(opts);
    // 用 pollster 等结果
    let r = pollster::block_on(result);
    assert!(
        r.is_err(),
        "chunk_cache_size = 0 应返回 Err(InvalidOptions)"
    );
    match r {
        Err(StorageError::InvalidOptions(_)) => {}
        _ => panic!("expected InvalidOptions"),
    }
}

#[test]
fn open_options_clone_preserves_fields() {
    let opts = OpenOptions {
        block_root: PathBuf::from("/tmp/parent"),
        block_dir: Some(PathBuf::from("/tmp/foo")),
        db_name: None,
        shard_id: 2,
        create_if_missing: false,
        chunk_cache_size: 16,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: crate::wal::WalMode::Off,
    };
    let cloned = opts.clone();
    assert_eq!(cloned.block_root, opts.block_root);
    assert_eq!(cloned.block_dir, opts.block_dir);
    assert_eq!(cloned.shard_id, opts.shard_id);
    assert_eq!(cloned.create_if_missing, opts.create_if_missing);
    assert_eq!(cloned.chunk_cache_size, opts.chunk_cache_size);
}

// =================================================================
// T12.12 集成测试: block_root + shard_id 路径实际生效
// =================================================================

#[test]
fn open_with_block_root_creates_shard_dir_layout() {
    run_async(async {
        // 全新 root, 默认 db "default", shard 0
        let tmp = tempfile::tempdir().unwrap();
        let block_root = tmp.path().to_path_buf();

        let opts = OpenOptions {
            block_root: block_root.clone(),
            block_dir: None,
            db_name: None, // 走 block_root 路径
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::Off,
        };
        let mut engine = StorageEngine::open(opts)
            .await
            .expect("open with block_root ok");

        // 验证目录 layout: {block_root}/default/shard_0/ 下应有 page.mate + 000001.block
        let shard_dir = block_root.join("default").join("shard_0");
        assert!(shard_dir.exists(), "应创建 shard_dir = {shard_dir:?}");
        assert!(
            shard_dir.join("page.mate").exists(),
            "page.mate 应在 shard_dir"
        );
        assert!(
            shard_dir.join("000001.block").exists(),
            "000001.block 应在 shard_dir"
        );

        // 验证 engine 可用. caller 写带 valid header 的 page: Pager 会
        // 覆盖 [0x18..0x20] 写 vpid, 但 [0x28..PAGE_SIZE] caller 字节保留.
        let mut data = [0u8; PAGE_SIZE];
        // 写一个 valid leaf page header (跟 engine_e2e.rs make_data 一致)
        data[0..4].copy_from_slice(&[0x4C, 0x43, 0x42, 0x50]); // "LCBP"
        data[4] = 3; // Leaf
        data[0x06..0x08].copy_from_slice(&0u16.to_le_bytes()); // key_count = 0
        data[0x08..0x0A].copy_from_slice(&(PAGE_SIZE as u16).to_le_bytes()); // free_off
        data[0x14..0x18].copy_from_slice(&1u32.to_le_bytes()); // version = 1
        data[0x28] = 0xAB; // 业务 marker

        let vpid = engine.put(data).await.expect("put ok");
        let read = engine.get(vpid).await.expect("get ok");
        // 业务 marker 应原样保留
        assert_eq!(read[0x28], 0xAB, "caller 字节 [0x28] 应保留");
        // magic 应保留
        assert_eq!(&read[0..4], &[0x4C, 0x43, 0x42, 0x50], "magic 应保留");
        // vpid 字段应被 Pager 写入 (vpid = 1, MetaPage 占 vpid 0)
        let read_vpid = u64::from_le_bytes(read[0x18..0x20].try_into().unwrap());
        assert_eq!(read_vpid, 1, "Pager 应在 [0x18..0x20] 写 vpid");
    });
}

#[test]
fn open_with_block_dir_still_works() {
    run_async(async {
        // 直达目录模式: 显式设 block_dir, 路径就是 block_dir 直接
        let tmp = tempfile::tempdir().unwrap();

        let opts = OpenOptions {
            block_root: tmp.path().to_path_buf(), // 直达目录模式下不重要
            block_dir: Some(tmp.path().to_path_buf()),
            db_name: None,
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::Off,
        };
        let mut engine = StorageEngine::open(opts).await.expect("open direct dir ok");

        // 直达目录模式: page.mate 直接在 block_dir
        assert!(tmp.path().join("page.mate").exists());
        assert!(tmp.path().join("000001.block").exists());

        // 不应在直达目录模式下创建子目录
        let shard_subdir = tmp.path().join("default").join("shard_0");
        assert!(
            !shard_subdir.exists(),
            "直达目录模式不应创建 default/shard_0 子目录"
        );

        let _ = engine
            .put([0u8; PAGE_SIZE])
            .await
            .expect("put ok in direct dir");
    });
}

#[test]
fn open_different_shard_ids_use_separate_dirs() {
    run_async(async {
        // shard 0 和 shard 1 各自独立目录
        let tmp = tempfile::tempdir().unwrap();
        let block_root = tmp.path().to_path_buf();

        let opts0 = OpenOptions {
            block_root: block_root.clone(),
            block_dir: None,
            db_name: None,
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::Off,
        };
        let _e0 = StorageEngine::open(opts0).await.expect("shard 0 ok");

        let opts1 = OpenOptions {
            block_root: block_root.clone(),
            block_dir: None,
            db_name: None,
            shard_id: 1,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::Off,
        };
        let _e1 = StorageEngine::open(opts1).await.expect("shard 1 ok");

        // 两个 shard 目录都应存在
        let s0 = block_root.join("default").join("shard_0");
        let s1 = block_root.join("default").join("shard_1");
        assert!(s0.exists(), "shard_0 dir 应存在");
        assert!(s1.exists(), "shard_1 dir 应存在");
        assert!(s0.join("page.mate").exists());
        assert!(s1.join("page.mate").exists());
    });
}

// =================================================================
// ⭐ T12.16 测试: current_db / use_db / set_current_db / current_db_name
// =================================================================

/// 验证刚 open 的 engine current_db = DEFAULT_DB_ID (= 0), name = "default".
#[test]
fn current_db_defaults_to_default() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let opts = OpenOptions {
            block_root: tmp.path().to_path_buf(),
            block_dir: None,
            db_name: None,
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::Off,
        };
        let engine = StorageEngine::open(opts).await.expect("open ok");
        assert_eq!(engine.current_db(), DEFAULT_DB_ID);
        assert_eq!(
            engine.current_db_name().expect("current_db_name ok"),
            DEFAULT_DB_NAME
        );
    });
}

/// use_db 切到已存在的 db, current_db 和 current_db_name 同步更新.
#[test]
fn use_db_switches_current_db() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let opts = OpenOptions {
            block_root: tmp.path().to_path_buf(),
            block_dir: None,
            db_name: None,
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::Off,
        };
        let mut engine = StorageEngine::open(opts).await.expect("open ok");

        // create_db 切到 "app"
        engine.create_db("app").await.expect("create app");
        let app_id = engine.use_db("app").expect("use_db app");
        assert_eq!(engine.current_db(), app_id);
        assert_eq!(engine.current_db_name().expect("name ok"), "app");
        assert_ne!(app_id, DEFAULT_DB_ID, "app_id != default 0");

        // 再切回 "default"
        let def_id = engine.use_db("default").expect("use_db default");
        assert_eq!(def_id, DEFAULT_DB_ID);
        assert_eq!(engine.current_db_name().expect("name ok"), "default");
    });
}

/// use_db 切到不存在的 db 返回 DbNotFound, current_db 不变.
#[test]
fn use_db_nonexistent_errors_and_preserves_current() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let opts = OpenOptions {
            block_root: tmp.path().to_path_buf(),
            block_dir: None,
            db_name: None,
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::Off,
        };
        let mut engine = StorageEngine::open(opts).await.expect("open ok");
        let before = engine.current_db();
        let result = engine.use_db("does_not_exist");
        assert!(matches!(result, Err(RegistryError::DbNotFound(_))));
        assert_eq!(engine.current_db(), before, "失败后 current_db 不变");
    });
}

/// set_current_db 显式设 id, 不走 name 解析.
#[test]
fn set_current_db_explicit_id() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let opts = OpenOptions {
            block_root: tmp.path().to_path_buf(),
            block_dir: None,
            db_name: None,
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::Off,
        };
        let mut engine = StorageEngine::open(opts).await.expect("open ok");
        engine.create_db("logs").await.expect("create logs");
        let logs_id = engine.registry().db_id("logs").expect("logs id");

        // 切到 logs_id
        engine.set_current_db(logs_id);
        assert_eq!(engine.current_db(), logs_id);
        assert_eq!(engine.current_db_name().expect("name ok"), "logs");

        // set_current_db 非法 id 不报错, 但 current_db_name 报 DbNotFound
        engine.set_current_db(9999);
        assert_eq!(engine.current_db(), 9999);
        assert!(matches!(
            engine.current_db_name(),
            Err(RegistryError::DbNotFound(_))
        ));
    });
}

/// current_db 跨 reopen 持久化: open → use_db("X") → close → reopen → 验证
/// current_db 重置回 DEFAULT_DB_ID (因为 current_db 是 in-memory, 不持久化).
#[test]
fn current_db_resets_to_default_after_reopen() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let block_root = tmp.path().to_path_buf();

        // 第一次 open + use_db
        let opts1 = OpenOptions {
            block_root: block_root.clone(),
            block_dir: None,
            db_name: None,
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::Off,
        };
        let mut engine1 = StorageEngine::open(opts1).await.expect("open1 ok");
        engine1
            .create_db("analytics")
            .await
            .expect("create analytics");
        let analytics_id = engine1.use_db("analytics").expect("use_db analytics");
        assert_eq!(engine1.current_db(), analytics_id);

        // close (drop)
        let _ = engine1.close().await;

        // 第二次 open
        let opts2 = OpenOptions {
            block_root,
            block_dir: None,
            db_name: None,
            shard_id: 0,
            create_if_missing: false,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::Off,
        };
        let engine2 = StorageEngine::open(opts2).await.expect("open2 ok");
        // current_db 重置为 DEFAULT_DB_ID
        assert_eq!(
            engine2.current_db(),
            DEFAULT_DB_ID,
            "reopen 后 current_db 重置"
        );
        // 但 "analytics" db 仍然存在
        assert!(engine2.registry().db_id("analytics").is_some());
    });
}
