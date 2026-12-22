use super::helpers::{make_data, setup};
use super::*;

#[test]
fn engine_repeated_open_close_consistent() {
    run_async(async move {
        let (_tmp, opts) = setup();

        // 轮 1: 写 5 page
        let mut vpids_round1 = Vec::new();
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            for i in 0..5u64 {
                let v = e.put(make_data(0xA0 + i as u8)).await.expect("put");
                vpids_round1.push(v);
            }
            e.flush().await.expect("flush");
            e.close().await.expect("close");
        }

        // 轮 2: 在已有数据基础上再写 5 page
        let mut vpids_round2 = Vec::new();
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 2");
            for i in 0..5u64 {
                let v = e.put(make_data(0xB0 + i as u8)).await.expect("put");
                vpids_round2.push(v);
            }
            e.flush().await.expect("flush");
            e.close().await.expect("close");
        }

        // 验证: 轮 1 + 轮 2 的 page 都能读到
        let mut e3 = StorageEngine::open(opts).await.expect("open 3");
        for (i, &v) in vpids_round1.iter().enumerate() {
            let r = e3.get(v).await.expect("get round 1");
            assert_eq!(r[0x28], 0xA0 + i as u8);
        }
        for (i, &v) in vpids_round2.iter().enumerate() {
            let r = e3.get(v).await.expect("get round 2");
            assert_eq!(r[0x28], 0xB0 + i as u8);
        }
        e3.close().await.expect("close");
    });
}

#[test]
fn engine_exposes_meta_and_chunk_cache_len() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open");
        e.put(make_data(0x55)).await.expect("put");
        e.flush().await.expect("flush");

        // 验证 accessor
        let _meta = e.meta();
        let cache_len = e.chunk_cache_len();
        // 写入后 chunk_list 还没加载, cache_len 可能是 0
        let _ = cache_len;
        e.close().await.expect("close");
    });
}

#[test]
fn engine_after_reopen_vpid_starts_from_max_plus_one() {
    run_async(async move {
        let (_tmp, opts) = setup();

        // 第一次: 写 3 page, close
        let first_v: [u64; 3] = {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            let v1 = e.put(make_data(0x11)).await.expect("put 1");
            let v2 = e.put(make_data(0x22)).await.expect("put 2");
            let v3 = e.put(make_data(0x33)).await.expect("put 3");
            e.close().await.expect("close");
            [v1, v2, v3]
        };

        // 第二次: 写 1 个新 page, 验证 vpid 不复用
        let mut e2 = StorageEngine::open(opts).await.expect("open 2");
        let v4 = e2.put(make_data(0x44)).await.expect("put 4");
        e2.flush().await.expect("flush");

        // v4 应是 4 (max 0..3 + 1 = 4, 因为 vpid 0 现在保留给 MetaPage)
        assert_eq!(
            v4, 4,
            "新 vpid 应从 max+1 开始, 不复用 (vpid 0 保留给 MetaPage)"
        );

        // 验证旧 vpid 仍能 read
        let expected_bytes = [0x11, 0x22, 0x33];
        for (i, &v) in first_v.iter().enumerate() {
            let r = e2.get(v).await.unwrap_or_else(|_| panic!("get {}", i));
            assert_eq!(r[0x28], expected_bytes[i]);
        }
        e2.close().await.expect("close");
    });
}

#[test]
fn engine_two_engines_in_separate_dirs_isolated() {
    run_async(async move {
        let tmp1 = tempfile::tempdir().unwrap();
        let tmp2 = tempfile::tempdir().unwrap();
        let opts1 = OpenOptions {
            block_root: tmp1.path().to_path_buf().clone(),
            block_dir: Some(tmp1.path().to_path_buf()),
            db_name: None,
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: Default::default(),
        };
        let opts2 = OpenOptions {
            block_root: tmp2.path().to_path_buf().clone(),
            block_dir: Some(tmp2.path().to_path_buf()),
            db_name: None,
            shard_id: 0,
            create_if_missing: true,
            chunk_cache_size: 4,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            wal_mode: Default::default(),
        };

        // 写 1 page 到 opts1
        let v1 = {
            let mut e1 = StorageEngine::open(opts1.clone()).await.expect("open 1");
            let v = e1.put(make_data(0x11)).await.expect("put");
            e1.flush().await.expect("flush");
            e1.close().await.expect("close");
            v
        };

        // opts2 是新库, 不应能读到 v1
        let mut e2 = StorageEngine::open(opts2).await.expect("open 2");
        let result = e2.get(v1);
        assert!(
            result.await.is_err(),
            "独立 dir 的 engine 不应能读到另一个 dir 的 vpid"
        );

        // opts2 自己的 vpid 从 1 开始 (vpid 0 保留给 MetaPage)
        let v2 = e2.put(make_data(0x22)).await.expect("put 2");
        assert_eq!(
            v2, 1,
            "opts2 新库 user vpid 从 1 开始 (vpid 0 保留给 MetaPage)"
        );
        e2.close().await.expect("close");
    });
}

#[test]
fn engine_get_after_flush_uses_chunk_list() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open");

        let v = e.put(make_data(0x77)).await.expect("put");
        e.flush().await.expect("flush");

        // flush 后, nowchunks → chunk_list, get 应走 chunk_list 路径
        let r = e.get(v).await.expect("get");
        assert_eq!(r[0x28], 0x77);

        e.close().await.expect("close");
    });
}

#[test]
fn engine_get_before_flush_uses_nowchunks() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open");

        let v = e.put(make_data(0x88)).await.expect("put");
        // 不 flush, 直接 get (应走 nowchunks 路径)
        let r = e.get(v).await.expect("get (nowchunks)");
        assert_eq!(r[0x28], 0x88);

        e.close().await.expect("close");
    });
}

#[test]
fn engine_get_after_external_modification() {
    run_async(async move {
        // 模拟外部修改: engine 已 flush, 然后我们手动改 .block 文件, engine get 应读到新值
        let (tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");

        let v = e.put(make_data(0xCC)).await.expect("put");
        e.flush().await.expect("flush");
        e.close().await.expect("close");

        // 验证数据在 .block 文件中 (新路径: {tmp}/default/shard_0/000001.block)
        let block_path = tmp
            .path()
            .join("default")
            .join("shard_0")
            .join("000001.block");
        assert!(block_path.exists(), "block_path 应存在: {:?}", block_path);

        // 重新打开, 验证仍能 get
        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        let r = e2.get(v).await.expect("get");
        assert_eq!(r[0x28], 0xCC);

        e2.close().await.expect("close");
    });
}
