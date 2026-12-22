use super::*;

#[test]
fn phase1_then_concurrent_puts_only_then_phase3() {
    // 并发但只 put, 不 get/delete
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
    // Phase 2': only puts, concurrent
    {
        use std::sync::{Arc, Barrier};
        let barrier = Arc::new(Barrier::new(NUM_CLIENTS));
        let mut handles = vec![];
        for tid in 0..NUM_CLIENTS {
            let mgr = mgr.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for i in 0..PHASE2_OPS_PER_CLIENT {
                    let key = format!("t{tid}_{i:08}");
                    let v = vec![((tid + i) & 0xFF) as u8; VALUE_LEN];
                    let _ = mgr.put("bench", "kv", key.as_bytes(), &v, 0);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }
    // Phase 3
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
    assert_eq!(missing, 0, "concurrent puts only");
}

#[test]
fn phase1_then_concurrent_puts_then_gets_then_phase3() {
    // put + get (no delete)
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
    // Phase 2': puts + gets, 50/50
    {
        use std::sync::{Arc, Barrier};
        let barrier = Arc::new(Barrier::new(NUM_CLIENTS));
        let mut handles = vec![];
        for tid in 0..NUM_CLIENTS {
            let mgr = mgr.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for i in 0..PHASE2_OPS_PER_CLIENT {
                    let key = format!("t{tid}_{i:08}");
                    let kb = key.as_bytes();
                    if i % 2 == 0 {
                        let v = vec![((tid + i) & 0xFF) as u8; VALUE_LEN];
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
    }
    // Phase 3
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
    assert_eq!(missing, 0, "concurrent puts+gets");
}
