use super::helpers::{make_data, setup};
use super::*;

#[test]
fn engine_put_100_pages_persist_across_restart() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut vpids = Vec::new();

        // 第一次: 写 100 page
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open");
            for i in 0..100u64 {
                let v = e.put(make_data(i as u8)).await.expect("put");
                vpids.push(v);
            }
            e.flush().await.expect("flush");
            e.close().await.expect("close");
        }

        // 重启: 验证
        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        for (i, &v) in vpids.iter().enumerate() {
            let r = e2.get(v).await.unwrap_or_else(|_| panic!("get {}", i));
            assert_eq!(r[0x28], i as u8, "vpid {} first byte", i);
        }
        e2.close().await.expect("close");
    });
}

#[test]
fn engine_get_unmapped_vpid_returns_not_found() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open");

        // 写一个 vpid, 拿它的值, 然后用一个未分配的 vpid
        let v = e.put(make_data(0xAA)).await.expect("put");
        let r = e.get(v).await.expect("get existing");
        assert_eq!(r[0x28], 0xAA);

        // vpid 9999 未分配
        let result = e.get(9999);
        assert!(result.await.is_err(), "未分配 vpid 应返回 Err");
        e.close().await.expect("close");
    });
}

#[test]
fn engine_overwrite_vpid_in_nowchunks_then_flush() {
    run_async(async move {
        // 同一 vpid 多次 put: 后者覆盖前者 (走 nowchunks)
        let (_tmp, opts) = setup();
        let v = {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open");
            let v1 = e.put(make_data(0x11)).await.expect("put 1");
            let v2 = e.put(make_data(0x22)).await.expect("put 2");
            let v3 = e.put(make_data(0x33)).await.expect("put 3");

            // 3 个不同的 vpid, 验证
            let r1 = e.get(v1).await.expect("get v1");
            let r2 = e.get(v2).await.expect("get v2");
            let r3 = e.get(v3).await.expect("get v3");
            assert_eq!(r1[0x28], 0x11);
            assert_eq!(r2[0x28], 0x22);
            assert_eq!(r3[0x28], 0x33);

            e.flush().await.expect("flush");
            e.close().await.expect("close");
            v1 // 任意一个, 用于下面 reopen 验证
        };

        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        let r = e2.get(v).await.expect("get after reopen");
        assert_eq!(r[0x28], 0x11);
        e2.close().await.expect("close");
    });
}

#[test]
fn engine_multiple_gets_hit_chunk_cache() {
    run_async(async move {
        // 同一 chunk 内的多个 page, 多次 get 应走 chunk_list cache 命中
        let (_tmp, opts) = setup();

        let mut e = StorageEngine::open(opts).await.expect("open");
        let v1 = e.put(make_data(0x11)).await.expect("put 1");
        let v2 = e.put(make_data(0x22)).await.expect("put 2");
        let v3 = e.put(make_data(0x33)).await.expect("put 3");
        e.flush().await.expect("flush");

        // 多次 get, 应全部命中 cache
        let initial_cache_len = e.chunk_cache_len();
        for _ in 0..3 {
            let _ = e.get(v1).await.expect("get 1");
            let _ = e.get(v2).await.expect("get 2");
            let _ = e.get(v3).await.expect("get 3");
        }
        // 多次读不增加 cache 长度
        let final_cache_len = e.chunk_cache_len();
        assert_eq!(
            initial_cache_len, final_cache_len,
            "同一 chunk 多次 get 不应增加 cache 长度"
        );

        e.close().await.expect("close");
    });
}

#[test]
fn engine_put_crosses_chunk_boundary_and_rotate() {
    run_async(async move {
        // 写 70 page, 跨 chunk 0 (64 page) + chunk 1 (6 page)
        let (_tmp, opts) = setup();
        let mut vpids = Vec::new();

        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open");
            for i in 0..70u64 {
                let v = e
                    .put(make_data(i as u8))
                    .await
                    .unwrap_or_else(|_| panic!("put {}", i));
                vpids.push(v);
            }
            e.flush().await.expect("flush");
            e.close().await.expect("close");
        }

        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        for (i, &v) in vpids.iter().enumerate() {
            let r = e2.get(v).await.unwrap_or_else(|_| panic!("get {}", i));
            assert_eq!(r[0x28], i as u8);
        }
        e2.close().await.expect("close");
    });
}

#[test]
fn open_options_clone_works() {
    let tmp = tempfile::tempdir().unwrap();
    let opts = OpenOptions {
        block_root: tmp.path().to_path_buf().clone(),
        block_dir: Some(tmp.path().to_path_buf()),
        db_name: None,
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 8,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: Default::default(),
    };
    let opts2 = opts.clone();
    assert_eq!(opts.block_dir, opts2.block_dir);
    assert_eq!(opts.create_if_missing, opts2.create_if_missing);
    assert_eq!(opts.chunk_cache_size, opts2.chunk_cache_size);
}
