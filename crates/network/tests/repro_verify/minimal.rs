use super::*;

#[test]
fn minimal_two_clients_two_shards() {
    // 最小化: 2 shard, 2 client, 并发 put+get, 然后 phase 3
    use std::sync::{Arc, Barrier};
    let tmp = tempfile::tempdir().unwrap();
    let opts = shard_manager::ShardManagerOptions {
        num_shards: 2,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 16,
        reply_bus_count: None,
        wal_mode: Default::default(),
        page_size: 16384,
    };
    let mgr = Arc::new(ShardManager::open(opts).expect("open"));
    mgr.create_db("bench").unwrap();
    mgr.create_table("bench", "kv").unwrap();

    // phase 1
    {
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = vec![];
        for tid in 0..2u64 {
            let mgr = mgr.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for i in 0..200 {
                    let key = format!("warmup_t{tid}_{i:06}");
                    let v = vec![(i & 0xFF) as u8; VALUE_LEN];
                    let _ = mgr.put("bench", "kv", key.as_bytes(), &v, 0);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }

    let barrier = Arc::new(Barrier::new(2));
    let mut handles = vec![];
    for tid in 0..2u64 {
        let mgr = mgr.clone();
        let barrier = barrier.clone();
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            let mut rng: u64 = 0x12345678_9ABCDEF0u64.wrapping_add(tid * 0x9E3779B97F4A7C15u64);
            let mut next = || {
                rng = rng
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                rng
            };
            for i in 0..5_000u64 {
                let r = (next() >> 32) % 100;
                let key = format!("t{tid}_{i:06}");
                let kb = key.as_bytes();
                if r < 50 {
                    let v = vec![((next() >> 32) & 0xFF) as u8; VALUE_LEN];
                    let _ = mgr.put("bench", "kv", kb, &v, 0);
                } else {
                    let _ = mgr.get("bench", "kv", kb, 0);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    // Phase 3 verify
    let mut local = Vec::new();
    for tid in 0..2u64 {
        for i in 0..50u64 {
            let key = format!("v{tid}_{i:06}");
            let v = vec![((tid * 100 + i) & 0xFF) as u8; VALUE_LEN];
            let r = mgr.put("bench", "kv", key.as_bytes(), &v, 0);
            if r.is_ok() {
                local.push(key.into_bytes());
            }
        }
    }
    let mut missing = 0u64;
    for key in &local {
        if matches!(mgr.get("bench", "kv", key, 0), Ok(None)) {
            missing += 1;
            if missing <= 3 {
                let k = String::from_utf8_lossy(key);
                eprintln!("missing: {k}");
            }
        }
    }
    assert_eq!(missing, 0, "2 shard 2 client minimal");
}

#[test]
fn single_threaded_phase2_then_phase3() {
    // 1 个 client 做 60K mixed, 然后 phase 3
    let (_tmp, mgr) = make_mgr();
    // Phase 1
    for tid in 0..NUM_CLIENTS as u64 {
        for i in 0..200u64 {
            let key = format!("warmup_t{tid}_{i:06}");
            let v = vec![(i & 0xFF) as u8; VALUE_LEN];
            let _ = mgr.put("bench", "kv", key.as_bytes(), &v, 0);
        }
    }
    // Phase 2: 60K mixed single thread
    let mut rng: u64 = 0x12345678_9ABCDEF0u64;
    let mut next = || {
        rng = rng
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        rng
    };
    for i in 0..60_000u64 {
        let r = (next() >> 32) % 100;
        let tid = (next() as usize) % NUM_CLIENTS;
        let key = format!("t{tid}_{i:08}");
        let kb = key.as_bytes();
        if r < 50 {
            let v = vec![((next() >> 32) & 0xFF) as u8; VALUE_LEN];
            let _ = mgr.put("bench", "kv", kb, &v, 0);
        } else if r < 80 {
            let _ = mgr.get("bench", "kv", kb, 0);
        } else {
            let _ = mgr.delete("bench", "kv", kb, 0);
        }
    }
    // Phase 3 verify
    let mut local = Vec::new();
    for tid in 0..NUM_CLIENTS as u64 {
        for i in 0..100u64 {
            let key = format!("v{tid}_{i:06}");
            let v = vec![((tid * 100 + i) & 0xFF) as u8; VALUE_LEN];
            let r = mgr.put("bench", "kv", key.as_bytes(), &v, 0);
            if r.is_ok() {
                local.push(key.into_bytes());
            }
        }
    }
    let mut missing = 0u64;
    for key in &local {
        if matches!(mgr.get("bench", "kv", key, 0), Ok(None)) {
            missing += 1;
            if missing <= 3 {
                let k = String::from_utf8_lossy(key);
                eprintln!("missing: {k}");
            }
        }
    }
    assert_eq!(missing, 0, "single-threaded phase2+phase3");
}
