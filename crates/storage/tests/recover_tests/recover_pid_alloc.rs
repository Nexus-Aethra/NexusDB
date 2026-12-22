use super::helpers::{make_block, make_empty_mate, write_test_page};
use super::*;

#[test]
fn recover_pid_alloc_state_matches_last_written_page() {
    let tmp = tempfile::tempdir().unwrap();
    let block_path = tmp.path().join("000001.block");
    make_block(&block_path);

    for i in 0..70u64 {
        write_test_page(&block_path, 0, i, i, PageType::Leaf);
    }

    make_empty_mate(tmp.path());
    let state = recover(tmp.path()).expect("recover ok");

    let (fid, chunk, next_page) = state.pid_alloc.current();
    assert_eq!(fid, 0);
    assert_eq!(chunk, 1, "最后一个 chunk 是 1 (page 64..69)");
    assert_eq!(next_page, 6, "chunk 1 已写 6 page (64..69)");
}

#[test]
fn recover_vpid_alloc_continues_from_max() {
    let tmp = tempfile::tempdir().unwrap();
    let block_path = tmp.path().join("000001.block");
    make_block(&block_path);

    for i in 0..10u64 {
        write_test_page(&block_path, 0, i, i, PageType::Leaf);
    }

    make_empty_mate(tmp.path());
    let state = recover(tmp.path()).expect("recover ok");

    // 用 next_vpid 重建 VpidAllocator, 验证从 max+1 开始
    let mut alloc = VpidAllocator::new(state.next_vpid);
    let mut meta = state.meta;

    let new_vpid = alloc.alloc(&mut meta);
    assert_eq!(new_vpid, 10, "recover 后 vpid 从 max+1 开始");
    let new_vpid2 = alloc.alloc(&mut meta);
    assert_eq!(new_vpid2, 11);
}

#[test]
fn recover_full_chunk_marks_pid_alloc_as_full() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let block_path = tmp.path().join("000001.block");
        make_block(&block_path);

        for i in 0..64u64 {
            write_test_page(&block_path, 0, i, i, PageType::Leaf);
        }
        make_empty_mate(tmp.path());
        let state = recover(tmp.path()).expect("recover ok");

        let (fid, chunk, next_page) = state.pid_alloc.current();
        assert_eq!(
            (fid, chunk, next_page),
            (0, 0, 64),
            "chunk 0 写满 64 page, next_page_in_chunk = 64"
        );

        // PidAllocator::alloc 在 chunk 满时应返回 None
        let mut pid_alloc = state.pid_alloc;
        let mut meta = state.meta;
        let result = pid_alloc.alloc();
        assert!(result.is_none(), "chunk 满时 alloc 返回 None");
        // 仍能继续读 meta
        let _ = meta.read(0);
    });
}

/// pid.state roundtrip: flush 写入水位 → recover 时优先采用 (取与扫描的较大值).
#[test]
fn pid_state_fast_path_roundtrip() {
    run_async(async move {
        use storage::{OpenOptions, StorageEngine};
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
            wal_mode: Default::default(),
        };
        {
            let mut e = StorageEngine::open(opts.clone()).await.unwrap();
            e.create_db("app").await.unwrap();
            e.create_table("app", "kv").await.unwrap();
            for i in 0..50u32 {
                let k = format!("k{i:04}");
                e.table_put("app", "kv", k.as_bytes(), b"v").await.unwrap();
            }
            e.flush().await.unwrap();
        }
        // pid.state 应已写入 (default db 的 shard 目录; app db 各自独立)
        let ps = tmp.path().join("default").join("shard_0").join("pid.state");
        assert!(ps.exists(), "pid.state must be persisted on flush: {ps:?}");
        assert_eq!(std::fs::metadata(&ps).unwrap().len(), 8, "8B PidLocation");

        // reopen: 数据完整 (pid.state 与扫描一致, 取 max 不回退)
        let mut opts2 = opts;
        opts2.create_if_missing = false;
        let mut e2 = StorageEngine::open(opts2).await.unwrap();
        for i in 0..50u32 {
            let k = format!("k{i:04}");
            let got = e2.table_get("app", "kv", k.as_bytes()).await.unwrap();
            assert_eq!(
                got.as_deref(),
                Some(b"v".as_slice()),
                "key {k} after reopen"
            );
        }
        // 新写入不得覆盖旧数据 (pid 水位正确前进)
        e2.table_put("app", "kv", b"new_key", b"new_v")
            .await
            .unwrap();
        assert_eq!(
            e2.table_get("app", "kv", b"k0000")
                .await
                .unwrap()
                .as_deref(),
            Some(b"v".as_slice())
        );
    });
}
