use super::*;

#[test]
fn just_phase1_then_phase3() {
    // 没有 phase 2, 只有 phase 1 warmup + phase 3
    let (_tmp, mgr) = make_mgr();
    // Phase 1
    {
        use std::sync::{Arc, Barrier};
        let barrier = Arc::new(Barrier::new(NUM_CLIENTS));
        let mut handles = vec![];
        for tid in 0..NUM_CLIENTS {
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
    // Phase 3 verify keys
    let verify_keys = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Vec<u8>>::with_capacity(
        NUM_CLIENTS * 100,
    )));
    {
        use std::sync::{Arc, Barrier};
        let barrier = Arc::new(Barrier::new(NUM_CLIENTS));
        let mut handles = vec![];
        for tid in 0..NUM_CLIENTS {
            let mgr = mgr.clone();
            let barrier = barrier.clone();
            let verify_keys = verify_keys.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                let mut local = Vec::with_capacity(100);
                for i in 0..100 {
                    let key = format!("v{tid}_{i:06}");
                    let v = vec![((tid * 100 + i) & 0xFF) as u8; VALUE_LEN];
                    let r = mgr.put("bench", "kv", key.as_bytes(), &v, 0);
                    if r.is_ok() {
                        local.push(key.into_bytes());
                    }
                }
                verify_keys.lock().unwrap().extend(local);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }
    let keys = verify_keys.lock().unwrap().clone();
    let mut missing = 0u64;
    for key in &keys {
        if matches!(mgr.get("bench", "kv", key, 0), Ok(None)) {
            missing += 1;
            if missing <= 3 {
                let k = String::from_utf8_lossy(key);
                eprintln!("missing: {k}");
            }
        }
    }
    assert_eq!(missing, 0, "phase1+phase3 only, missing {missing}");
}

#[test]
fn just_phase1_then_phase3_sequential() {
    // 单线程做 phase 1, 排除多 client 干扰
    let (_tmp, mgr) = make_mgr();
    for tid in 0..NUM_CLIENTS as u64 {
        for i in 0..200u64 {
            let key = format!("warmup_t{tid}_{i:06}");
            let v = vec![(i & 0xFF) as u8; VALUE_LEN];
            let _ = mgr.put("bench", "kv", key.as_bytes(), &v, 0);
        }
    }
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
    assert_eq!(missing, 0, "sequential should never miss");
}

#[test]
fn phase1_then_many_writes_then_phase3() {
    // phase 1 warmup + 大量随机 writes 到不同 key + phase 3
    let (_tmp, mgr) = make_mgr();
    // Phase 1 warmup
    for tid in 0..NUM_CLIENTS as u64 {
        for i in 0..200u64 {
            let key = format!("warmup_t{tid}_{i:06}");
            let v = vec![(i & 0xFF) as u8; VALUE_LEN];
            let _ = mgr.put("bench", "kv", key.as_bytes(), &v, 0);
        }
    }
    // 大量写: 模仿 phase 2 写多个 key, 顺序
    for i in 0..10_000 {
        let key = format!("warm_i{i:08}");
        let v = vec![(i & 0xFF) as u8; VALUE_LEN];
        let _ = mgr.put("bench", "kv", key.as_bytes(), &v, 0);
    }
    // Phase 3 verify keys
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
    assert_eq!(missing, 0, "phase1 + 10k writes + phase3");
}
