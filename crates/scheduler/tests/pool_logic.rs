#[test]
fn fresh_pool_starts_empty() {
    let pool = scheduler::Pool::new();
    assert_eq!(pool.in_use(), 0);
    assert_eq!(pool.available(), scheduler::POOL_SIZE);
    assert_eq!(pool.active_len(), 0);
}

#[test]
fn free_path_returns_same_slot_after_release() {
    let mut pool = scheduler::Pool::new();
    let a = pool.acquire().unwrap();
    pool.release(a);
    let b = pool.acquire().unwrap();
    assert_eq!(a, b, "released slot should be re-acquired next");
}

#[test]
fn capacity_exhaustion_never_reuses_live_slot() {
    // 满载必须显式失败；复用活跃 slot 会覆盖 future 并让 IO completion 串任务。
    let mut pool = scheduler::Pool::new();
    let mut got = Vec::with_capacity(scheduler::POOL_SIZE);
    for _ in 0..scheduler::POOL_SIZE {
        got.push(pool.acquire().expect("capacity not exhausted yet"));
    }
    let mut seen = std::collections::HashSet::new();
    for &s in &got {
        assert!(seen.insert(s), "active slot reused: {s}");
    }
    assert_eq!(seen.len(), scheduler::POOL_SIZE);
    assert_eq!(
        pool.acquire(),
        None,
        "capacity exhaustion must not reuse an active slot"
    );
    assert_eq!(pool.in_use(), scheduler::POOL_SIZE);
    assert_eq!(pool.available(), 0);
    assert_eq!(pool.active_len(), scheduler::POOL_SIZE);

    pool.release(got[0]);
    assert_eq!(pool.acquire(), Some(got[0]));
    assert_eq!(pool.in_use(), scheduler::POOL_SIZE);
    assert_eq!(pool.active_len(), scheduler::POOL_SIZE);
}

#[test]
fn active_slots_only_contains_in_use_slots() {
    let mut pool = scheduler::Pool::new();
    let a = pool.acquire().unwrap();
    let b = pool.acquire().unwrap();
    let c = pool.acquire().unwrap();
    assert_eq!(pool.active_len(), 3);
    assert_eq!(pool.active_slots().len(), 3);
    for &s in pool.active_slots() {
        assert!(s == a || s == b || s == c);
    }
    pool.release(b);
    assert_eq!(pool.active_len(), 2);
    assert!(!pool.active_slots().contains(&b));
    assert!(pool.active_slots().contains(&a));
    assert!(pool.active_slots().contains(&c));
}
