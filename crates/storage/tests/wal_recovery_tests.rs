//! ⭐ WAL (F60) 崩溃恢复 e2e: 模拟 crash (不 flush 不 close 直接 forget) 后
//! 重开 engine, 验证 WAL 重放填补刷盘窗口.
//!
//! - periodic 档: 写入 + wal_barrier (模拟 1s tick 已发生) → crash → 数据全在
//! - strict 语义等价 (barrier 即回复前 fsync)
//! - seal 边界: flush (chunk+meta 落盘 + 段生命周期) 后新写仍可恢复
//! - delete 重放 / drop_table 后陈旧记录跳过 / off 档零文件

use std::path::Path;

use storage::engine::OpenOptions;
use storage::wal::{WalMode, WalWriter};
use storage::{IoBackend, IoBackendConfig, StorageEngine};

mod common;
use common::run_async;

fn opts(root: &Path, mode: WalMode) -> OpenOptions {
    OpenOptions {
        block_root: root.to_path_buf(),
        block_dir: None,
        db_name: Some("default".to_string()),
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: mode,
    }
}

/// 模拟 kill -9: 不 flush 不 close, 直接泄漏 engine (盘上只有 WAL 段可依赖).
fn simulate_crash(e: StorageEngine) {
    std::mem::forget(e);
}

#[test]
fn wal_replay_after_crash() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    run_async(async move {
        let mut e = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .unwrap();
        e.create_db("default").await.unwrap();
        e.create_table("default", "t").await.unwrap();
        // 生产路径 DDL 后强制 flush (manager 层行为) — 这里对齐语义
        e.flush().await.unwrap();
        for i in 0..50u32 {
            let k = format!("key-{i}");
            let v = format!("val-{i}");
            e.table_put("default", "t", k.as_bytes(), v.as_bytes())
                .await
                .unwrap();
        }
        // 建表元数据先持久化 (WAL 只覆盖 KV; 生产路径 DDL 后强制 flush 同语义)
        // 注: flush 放在写之后 — 同时验证"已刷数据 + WAL 增量"并存恢复
        e.wal_barrier().await.unwrap(); // 模拟 periodic tick 已 fsync
        simulate_crash(e);

        // 重开: recover 只有空表 (chunk 未刷), WAL 重放补回 50 条
        let mut e2 = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .unwrap();
        for i in 0..50u32 {
            let k = format!("key-{i}");
            let got = e2.table_get("default", "t", k.as_bytes()).await.unwrap();
            assert_eq!(
                got.as_deref(),
                Some(format!("val-{i}").as_bytes()),
                "key-{i} 应由 WAL 重放恢复"
            );
        }
        // 重放后段已清空: 再次重开无重复重放 (幂等性由此隐式验证)
        e2.close().await.unwrap();
        let e3 = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .unwrap();
        drop(e3);
    });
}

#[test]
fn wal_replay_mixed_flushed_and_tail() {
    // seal 边界: flush 已落盘的老数据 + WAL 尾部增量, 重开两者都在
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    run_async(async move {
        let mut e = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .unwrap();
        e.create_db("default").await.unwrap();
        e.create_table("default", "t").await.unwrap();
        e.table_put("default", "t", b"old", b"flushed")
            .await
            .unwrap();
        e.flush().await.unwrap(); // chunk+meta 持久化
        e.table_put("default", "t", b"new", b"wal-only")
            .await
            .unwrap();
        e.table_delete("default", "t", b"old").await.unwrap(); // delete 也进 WAL
        e.wal_barrier().await.unwrap();
        simulate_crash(e);

        let mut e2 = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .unwrap();
        assert_eq!(
            e2.table_get("default", "t", b"new")
                .await
                .unwrap()
                .as_deref(),
            Some(b"wal-only".as_ref()),
            "WAL 尾部增量恢复"
        );
        assert_eq!(
            e2.table_get("default", "t", b"old").await.unwrap(),
            None,
            "delete 重放生效"
        );
    });
}

#[test]
fn wal_stale_records_after_drop_table() {
    // drop_table 后 WAL 里残留旧表记录 → 重放时 ensure_table 会重建表并
    // 恢复记录 (表级 drop 未持久化 + crash = drop 本身也丢, 语义自洽);
    // 这里验证的红线是: 重放不 panic 不报错
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    run_async(async move {
        let mut e = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .unwrap();
        e.create_db("default").await.unwrap();
        e.create_table("default", "t").await.unwrap();
        e.table_put("default", "t", b"k", b"v").await.unwrap();
        e.wal_barrier().await.unwrap();
        e.drop_table("default", "t").await.unwrap();
        simulate_crash(e);
        let mut e2 = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .unwrap();
        // 重放正常完成即通过 (表可能被重建 — drop 未持久化时属正确恢复)
        let _ = e2.table_get("default", "t", b"k").await;
    });
}

#[test]
fn wal_replay_error_retains_segments_for_retry() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    run_async(async move {
        let mut e = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .unwrap();
        e.create_db("default").await.unwrap();
        e.create_table("default", "t").await.unwrap();
        e.flush().await.unwrap();
        e.close().await.unwrap();

        // Empty physical keys are invalid, so this record deterministically
        // fails during replay and exercises the retention guard.
        let mut wal = WalWriter::open(&root, 0, WalMode::Strict, false).unwrap();
        wal.append_put_v2("default", "t", b"", b"v", 1, 0, 1)
            .unwrap();
        wal.flush_and_sync().await.unwrap();
        drop(wal);
        let segment = WalWriter::existing_segments(&root, 0)
            .unwrap()
            .pop()
            .expect("wal segment");

        let err = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .err()
            .expect("failed replay must refuse startup");
        assert!(err.to_string().contains("WAL replay failed"));
        assert!(
            segment.exists(),
            "failed replay must retain the WAL segment"
        );
    });
}

#[test]
fn wal_off_no_files() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    run_async(async move {
        let mut e = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .unwrap();
        e.create_db("default").await.unwrap();
        e.create_table("default", "t").await.unwrap();
        e.table_put("default", "t", b"k", b"v").await.unwrap();
        assert_eq!(e.wal_mode(), WalMode::Off);
        e.close().await.unwrap();
    });
    assert!(
        storage::wal::WalWriter::existing_segments(tmp.path(), 0)
            .unwrap()
            .is_empty(),
        "off 档不产生 WAL 文件"
    );
}

#[test]
fn wal_clean_close_leaves_no_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    run_async(async move {
        let mut e = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .unwrap();
        e.create_db("default").await.unwrap();
        e.create_table("default", "t").await.unwrap();
        e.table_put("default", "t", b"k", b"v").await.unwrap();
        e.wal_barrier().await.unwrap();
        e.close().await.unwrap();
    });
    assert!(
        storage::wal::WalWriter::existing_segments(tmp.path(), 0)
            .unwrap()
            .is_empty(),
        "正常关闭后段应全部清除"
    );
}

/// ⭐ 审计 P3 (2026-10-17): WAL 记录编码对超长 db/table 名必须显式报错 —
/// 旧实现 `db.len() as u16` 静默截断 (重放时写错表).
#[test]
fn wal_append_rejects_overlong_names() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w =
        storage::wal::WalWriter::open(tmp.path(), 0, WalMode::Periodic, false).expect("open wal");
    let long = "x".repeat(u16::MAX as usize + 1);

    // 超长 db 名 → 显式 Err (旧实现静默截断)
    assert!(
        w.append_put_v2(&long, "t", b"k", b"v", 1, 0, 1).is_err(),
        "超长 db 名必须报错"
    );
    // 超长 table 名 → 显式 Err
    assert!(
        w.append_put_v2("db", &long, b"k", b"v", 2, 0, 2).is_err(),
        "超长 table 名必须报错"
    );
    assert!(
        w.append_del_v2(&long, "t", b"k", 3, 0, 3).is_err(),
        "delete 同律"
    );
    // 正常名字不受影响
    assert!(w.append_put_v2("db", "t", b"k", b"v", 4, 0, 4).is_ok());
    assert!(w.append_del_v2("db", "t", b"k", 5, 0, 5).is_ok());
}

/// 已刷盘旧值 + strict WAL 覆盖写 + crash: 重放必须恢复全部新值.
#[test]
fn wal_replay_overwrite_after_flush_survives_crash() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    run_async(async move {
        let mut open_opts = opts(&root, WalMode::Strict);
        open_opts.io_backend = IoBackend::IoUring;
        let mut e = StorageEngine::open(open_opts.clone()).await.unwrap();
        e.create_db("default").await.unwrap();
        e.create_table("default", "default").await.unwrap();
        e.flush().await.unwrap();

        let old_value = vec![b'a'; 128];
        let new_value = vec![b'b'; 128];
        for i in 0..20_000u32 {
            let key = format!("kv_{i:08}");
            e.table_put("default", "default", key.as_bytes(), &old_value)
                .await
                .unwrap();
        }
        e.flush().await.unwrap();
        e.close().await.unwrap();

        let mut e = StorageEngine::open(open_opts.clone()).await.unwrap();
        for i in 0..20_000u32 {
            let key = format!("kv_{i:08}");
            e.table_put("default", "default", key.as_bytes(), &new_value)
                .await
                .unwrap();
        }
        e.wal_barrier().await.unwrap();
        simulate_crash(e);

        let mut e2 = StorageEngine::open(open_opts).await.unwrap();
        for i in 0..20_000u32 {
            let key = format!("kv_{i:08}");
            let got = e2
                .table_get("default", "default", key.as_bytes())
                .await
                .unwrap();
            assert_eq!(got.as_deref(), Some(new_value.as_slice()), "key {key} lost");
        }
        e2.close().await.unwrap();
    });
}

/// P3 回归: B 树分裂 + 大 value 溢出页 + strict WAL → crash → 重放零丢失.
///
/// 覆盖 recover 的 internal 页/溢出页边界: 2000 key 触发多次 split,
/// 5×64KB 触发 overflow chain; strict barrier 后不 flush 直接 crash,
/// 重开仅靠 WAL 重放必须恢复全部 key 与完整大 value.
#[test]
fn wal_replay_after_crash_with_splits_and_overflow() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    run_async(async move {
        let mut e = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .unwrap();
        e.create_db("default").await.unwrap();
        e.create_table("default", "t").await.unwrap();
        // DDL 不进 WAL: 生产路径建表后强制 flush (与 manager 同语义).
        e.flush().await.unwrap();

        let big = vec![0x5A; 64 * 1024];
        for i in 0..2000u32 {
            let k = format!("k{i:05}");
            let v = format!("v{i:05}");
            e.table_put("default", "t", k.as_bytes(), v.as_bytes())
                .await
                .unwrap();
        }
        for i in 0..5u32 {
            let k = format!("big{i:02}");
            e.table_put("default", "t", k.as_bytes(), &big)
                .await
                .unwrap();
        }
        e.wal_barrier().await.unwrap();
        simulate_crash(e);

        let mut e2 = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .unwrap();
        for i in 0..2000u32 {
            let k = format!("k{i:05}");
            let got = e2.table_get("default", "t", k.as_bytes()).await.unwrap();
            assert_eq!(
                got.as_deref(),
                Some(format!("v{i:05}").as_bytes()),
                "key {k} lost after crash"
            );
        }
        for i in 0..5u32 {
            let k = format!("big{i:02}");
            let got = e2
                .table_get("default", "t", k.as_bytes())
                .await
                .unwrap()
                .expect("big value missing");
            assert_eq!(got.len(), big.len(), "overflow value truncated");
            assert!(got.iter().all(|b| *b == 0x5A), "overflow value corrupted");
        }
        e2.close().await.unwrap();
    });
}
