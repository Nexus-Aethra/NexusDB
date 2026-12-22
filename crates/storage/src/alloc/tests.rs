use super::*;
use crate::meta_cache::MetaCache;

#[test]
fn vpid_initial_0() {
    let a = VpidAllocator::new(0);
    assert_eq!(a.current(), 0);
    assert_eq!(a.free_count(), 0);
}

#[test]
fn vpid_with_initial_offset() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("page.mate");
    std::fs::File::create(&path).unwrap();
    let mut meta = MetaCache::open(&path).unwrap();
    let mut a = VpidAllocator::new(1000);
    assert_eq!(a.alloc(&mut meta), 1000);
    assert_eq!(a.alloc(&mut meta), 1001);
    assert_eq!(a.current(), 1002);
}

// =====================================================================
// ⭐ T12.7: VpidAllocator per-db 测试
// =====================================================================

#[test]
fn vpid_db_aware_independent_counters() {
    // db=0 和 db=1 的 vpid 空间完全独立
    let mut a = VpidAllocator::new(0);
    assert_eq!(a.alloc_db(0), 0);
    assert_eq!(a.alloc_db(0), 1);
    assert_eq!(a.alloc_db(1), 0, "db=1 从 0 开始, 不受 db=0 影响");
    assert_eq!(a.alloc_db(1), 1);
    assert_eq!(a.alloc_db(0), 2, "db=0 独立继续");
}

#[test]
fn vpid_db_aware_free_list_isolated() {
    let mut a = VpidAllocator::new(0);
    let v0 = a.alloc_db(0);
    let v1 = a.alloc_db(1);
    a.free_db(0, v0);
    // db=0 free list 命中, db=1 free list 空
    assert_eq!(a.alloc_db(0), v0, "db=0 free list 命中");
    assert_eq!(a.alloc_db(1), v1 + 1, "db=1 没 free list, next_vpid 自增");
}

#[test]
fn vpid_db_aware_set_initial_db_recover() {
    // 模拟 recover: 设初始 next_vpid 后 alloc
    let mut a = VpidAllocator::new(0);
    a.set_initial_db(0, 100);
    a.set_initial_db(1, 50);
    assert_eq!(a.alloc_db(0), 100);
    assert_eq!(a.alloc_db(1), 50);
    assert_eq!(a.alloc_db(0), 101);
}

#[test]
fn vpid_compat_api_still_works_db_zero() {
    let mut a = VpidAllocator::new(5);
    assert_eq!(a.alloc(&mut unused_meta()), 5);
    assert_eq!(a.current(), 6);
    a.free(5, &mut unused_meta());
    assert_eq!(a.free_count(), 1);
    assert_eq!(a.alloc(&mut unused_meta()), 5, "free list 命中");
}

// =====================================================================
// ⭐ T12.8: PidAllocator per-db 测试
// =====================================================================

#[test]
fn pid_db_aware_independent_state() {
    let mut p = PidAllocator::new(0, 0, 0);
    // db=0 分配 5 个
    for _ in 0..5 {
        assert!(p.alloc_db(0).is_some());
    }
    assert_eq!(p.current_db(0), (0, 0, 5));

    // db=1 应独立 (file_id=0, chunk_idx=0, page=0)
    let pid_db1_first = p.alloc_db(1).expect("db=1 first alloc");
    assert_eq!(pid_db1_first.file_id(), 0);
    assert_eq!(pid_db1_first.chunk_idx(), 0);
    assert_eq!(pid_db1_first.page_idx(), 0);
    assert_eq!(p.current_db(1), (0, 0, 1), "db=1 独立计数");
}

#[test]
fn pid_db_aware_rotate_independent() {
    let mut p = PidAllocator::new(0, 0, 0);
    p.rotate_to_db(0, 1, 5);
    // db=1 没动
    assert_eq!(p.current_db(0), (1, 5, 0));
    assert_eq!(p.current_db(1), (0, 0, 0));
}

#[test]
fn runtime_streams_survive_meta_reservation_and_zero_slot_is_active() {
    let mut p = PidAllocator::empty();
    p.set_initial_for_page_size(4096, 0, 1, 7);
    p.set_initial_for_page_size(16384, 0, 9, 0);
    p.ensure_meta_page_reserved();
    assert_eq!(p.current_for_page_size(4096), (0, 1, 7));
    assert_eq!(p.current_for_page_size(16384), (0, 9, 0));
    assert!(p.active_chunks().contains(&(0, 9)));

    p.set_initial_for_page_size(16384, 0, 0, 0);
    p.ensure_meta_page_reserved();
    assert_eq!(p.current_for_page_size(16384), (0, 0, 1));
    assert_eq!(p.current_for_page_size(4096), (0, 1, 7));
}

#[test]
fn pid_chunk_full_returns_none_per_db() {
    // 填满 db=0 chunk (64 pages), 第 65 个 alloc 应 None
    let mut p = PidAllocator::new(0, 0, 0);
    for _ in 0..64 {
        assert!(p.alloc_db(0).is_some());
    }
    assert!(p.alloc_db(0).is_none(), "第 65 个 alloc 应返回 None");

    // db=1 独立 chunk, 不受影响
    assert!(p.alloc_db(1).is_some(), "db=1 独立 chunk, 应能 alloc");
}

#[test]
fn free_page_queue_db_aware_isolated() {
    let mut q = FreePageQueue::new();
    q.push_db(0, 10);
    q.push_db(0, 11);
    q.push_db(1, 20);

    // db=0 应 pop 11, 10 (LIFO)
    assert_eq!(q.pop_db(0), Some(11));
    assert_eq!(q.pop_db(0), Some(10));
    assert_eq!(q.pop_db(0), None);

    // db=1 独立, 仍能 pop 20
    assert_eq!(q.pop_db(1), Some(20));
    assert_eq!(q.pop_db(1), None);
}

#[test]
fn free_page_queue_clear_specific_db() {
    let mut q = FreePageQueue::new();
    q.push_db(0, 1);
    q.push_db(1, 2);
    q.clear_db(0);
    assert_eq!(q.pop_db(0), None, "db=0 清空");
    assert_eq!(q.pop_db(1), Some(2), "db=1 保留");
}

// =====================================================================
// ⭐ 测试 helper: 创建未使用 MetaCache (compat API 调用需要 &mut meta)
// =====================================================================
fn unused_meta() -> crate::meta_cache::MetaCache {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("unused.mate");
    std::fs::File::create(&path).unwrap();
    MetaCache::open(&path).unwrap()
}
