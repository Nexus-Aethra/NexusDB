use super::*;

#[test]
fn phase1_then_phase2_then_phase3() {
    let (_tmp, mgr) = make_mgr();
    // Phase 1 warmup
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
    // Phase 2 mixed
    {
        use std::sync::{Arc, Barrier};
        let barrier = Arc::new(Barrier::new(NUM_CLIENTS));
        let mut handles = vec![];
        for tid in 0..NUM_CLIENTS {
            let mgr = mgr.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                let mut rng: u64 = 0x12345678_9ABCDEF0u64
                    .wrapping_add((tid as u64).wrapping_mul(0x9E3779B97F4A7C15u64));
                let mut next = || {
                    rng = rng
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    rng
                };
                for i in 0..PHASE2_OPS_PER_CLIENT {
                    let r = (next() >> 32) % 100;
                    let key = format!("t{tid}_{i:08}");
                    let kb = key.as_bytes();
                    let _ = if r < 50 {
                        let v = vec![((next() >> 32) & 0xFF) as u8; VALUE_LEN];
                        mgr.put("bench", "kv", kb, &v, 0)
                    } else if r < 80 {
                        let _ = mgr.get("bench", "kv", kb, 0);
                        Ok(())
                    } else {
                        let _ = mgr.delete("bench", "kv", kb, 0);
                        Ok(())
                    };
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }
    // Phase 3 verify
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
    assert_eq!(missing, 0, "phase1+phase2+phase3, got {missing}");
}

#[test]
fn phase1_sequential_then_phase2_then_phase3() {
    let (_tmp, mgr) = make_mgr();
    // Phase 1 顺序
    for tid in 0..NUM_CLIENTS as u64 {
        for i in 0..200u64 {
            let key = format!("warmup_t{tid}_{i:06}");
            let v = vec![(i & 0xFF) as u8; VALUE_LEN];
            let _ = mgr.put("bench", "kv", key.as_bytes(), &v, 0);
        }
    }
    // Phase 2 顺序
    for tid in 0..NUM_CLIENTS as u64 {
        let mut rng: u64 =
            0x12345678_9ABCDEF0u64.wrapping_add(tid.wrapping_mul(0x9E3779B97F4A7C15u64));
        let mut next = || {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            rng
        };
        for i in 0..PHASE2_OPS_PER_CLIENT {
            let r = (next() >> 32) % 100;
            let key = format!("t{tid}_{i:08}");
            let kb = key.as_bytes();
            let _ = if r < 50 {
                let v = vec![((next() >> 32) & 0xFF) as u8; VALUE_LEN];
                mgr.put("bench", "kv", kb, &v, 0)
            } else if r < 80 {
                let _ = mgr.get("bench", "kv", kb, 0);
                Ok(())
            } else {
                let _ = mgr.delete("bench", "kv", kb, 0);
                Ok(())
            };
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
    assert_eq!(missing, 0, "sequential phase1+2+3");
}
