use super::*;
use std::rc::Rc;

fn ranges_overlap(a: *const u8, alen: usize, b: *const u8, blen: usize) -> bool {
    let a0 = a as usize;
    let a1 = a0 + alen;
    let b0 = b as usize;
    let b1 = b0 + blen;
    a0 < b1 && b0 < a1
}

#[test]
fn buddy_splits_allocates_and_merges() {
    let cfg = MemoryConfig::new(64 * 1024, 64 * 1024, 64 * 1024, 0);
    let mgr = MemoryManager::new(cfg).unwrap();
    let a = mgr.alloc(PoolKind::Index, 16 * 1024).unwrap();
    let b = mgr.alloc(PoolKind::Index, 16 * 1024).unwrap();
    let c = mgr.alloc(PoolKind::Index, 8 * 1024).unwrap();
    let d = mgr.alloc(PoolKind::Index, 4 * 1024).unwrap();
    assert_eq!(a.len(), 16 * 1024);
    assert_eq!(b.len(), 16 * 1024);
    assert_eq!(c.len(), 8 * 1024);
    assert_eq!(d.len(), 4 * 1024);
    let blocks = [&a, &b, &c, &d];
    for blk in blocks {
        assert_eq!(blk.as_ptr() as usize % BASE_UNIT, 0);
    }
    for i in 0..blocks.len() {
        for j in i + 1..blocks.len() {
            assert!(
                !ranges_overlap(
                    blocks[i].as_ptr(),
                    blocks[i].len(),
                    blocks[j].as_ptr(),
                    blocks[j].len()
                ),
                "blocks overlap: {:?} {:?}",
                blocks[i],
                blocks[j]
            );
        }
    }
    let mut d_mut = d;
    d_mut.as_mut_slice().fill(0xAA);
    let mut a_mut = a;
    a_mut.as_mut_slice().fill(0x55);
    assert!(d_mut.iter().all(|&x| x == 0xAA));
    assert!(a_mut.iter().all(|&x| x == 0x55));
    let snap_before = mgr.snapshot();
    assert_eq!(snap_before.allocated_chunks, 1);
    drop((a_mut, b, c, d_mut));
    let big = mgr.alloc(PoolKind::Index, 32 * 1024).unwrap();
    assert_eq!(big.len(), 32 * 1024);
    assert_eq!(mgr.snapshot().allocated_chunks, 1);
    assert_eq!(mgr.stats(PoolKind::Index).peak_bytes, 44 * 1024);
    drop(big);
}

#[test]
fn reservations_are_isolated_between_index_and_data() {
    let cfg = MemoryConfig::new(64 * 1024, 192 * 1024, 64 * 1024, 64 * 1024);
    let mgr = MemoryManager::new(cfg).unwrap();
    let d1 = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
    let d2 = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
    assert_eq!(mgr.stats(PoolKind::Data).elastic_chunks, 1);
    let err = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap_err();
    assert!(
        matches!(
            err,
            MemoryError::OutOfMemory {
                pool: PoolKind::Data,
                ..
            }
        ),
        "{err}"
    );
    let i1 = mgr.alloc(PoolKind::Index, 32 * 1024).unwrap();
    assert_eq!(i1.len(), 32 * 1024);
    assert_eq!(mgr.stats(PoolKind::Index).owned_chunks, 1);
    assert_eq!(mgr.snapshot().allocated_chunks, 3);
    assert_eq!(mgr.pressure(), MemoryPressure::Critical);

    drop(d2);
    assert_eq!(mgr.stats(PoolKind::Data).chunks_returned, 1);
    assert_eq!(mgr.snapshot().free_chunks, 1);
    drop(d1);
    assert_eq!(mgr.stats(PoolKind::Data).owned_chunks, 1);
    let grown_before = mgr.snapshot().grow_count;
    let i2 = mgr.alloc(PoolKind::Index, 64 * 1024).unwrap();
    assert_eq!(i2.len(), 64 * 1024);
    assert_eq!(mgr.snapshot().grow_count, grown_before);
    drop((i1, i2));
}

#[test]
fn pool_quota_and_root_growth_trim() {
    let cfg = MemoryConfig::new(64 * 1024, 256 * 1024, 0, 0).with_data_max(128 * 1024);
    let mgr = MemoryManager::new(cfg).unwrap();
    let d1 = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
    let d2 = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
    let err = mgr.alloc(PoolKind::Data, 32 * 1024).unwrap_err();
    assert!(
        matches!(
            err,
            MemoryError::PoolQuotaExceeded {
                pool: PoolKind::Data,
                ..
            }
        ),
        "{err}"
    );
    assert_eq!(mgr.stats(PoolKind::Data).alloc_failed, 1);
    let i1 = mgr.alloc(PoolKind::Index, 32 * 1024).unwrap();
    let i2 = mgr.alloc(PoolKind::Index, 32 * 1024).unwrap();
    assert_eq!(mgr.snapshot().allocated_chunks, 3);
    assert_eq!(mgr.pressure(), MemoryPressure::Elevated);
    let i3 = mgr.alloc(PoolKind::Index, 64 * 1024).unwrap();
    assert_eq!(mgr.snapshot().allocated_chunks, 4);
    assert_eq!(mgr.pressure(), MemoryPressure::Critical);
    let err = mgr.alloc(PoolKind::Index, 64 * 1024).unwrap_err();
    assert!(matches!(err, MemoryError::OutOfMemory { .. }), "{err}");

    // Index pool max_bytes is also enforced independently.
    let cfg = MemoryConfig::new(64 * 1024, 128 * 1024, 0, 0).with_index_max(32 * 1024);
    let mgr_i = MemoryManager::new(cfg).unwrap();
    let ok = mgr_i.alloc(PoolKind::Index, 32 * 1024).unwrap();
    let err = mgr_i.alloc(PoolKind::Index, 32 * 1024).unwrap_err();
    assert!(
        matches!(
            err,
            MemoryError::PoolQuotaExceeded {
                pool: PoolKind::Index,
                ..
            }
        ),
        "{err}"
    );
    drop(ok);

    drop((d1, d2, i1, i2, i3));
    assert!(mgr.snapshot().free_chunks >= 1);
    let trimmed = mgr.trim();
    assert!(trimmed >= 1);
    assert_eq!(mgr.snapshot().free_chunks, 0);
    let grown = mgr.snapshot().grow_count;
    let again = mgr.alloc(PoolKind::Index, 64 * 1024).unwrap();
    assert!(mgr.snapshot().grow_count > grown);
    drop(again);
}

#[test]
fn config_validation_and_invalid_requests() {
    assert!(MemoryManager::new(MemoryConfig::new(1000, 1000, 0, 0)).is_err());
    assert!(MemoryManager::new(MemoryConfig::new(64 * 1024, 100_000, 0, 0)).is_err());
    assert!(MemoryManager::new(MemoryConfig::new(64 * 1024, 64 * 1024, 128 * 1024, 0)).is_err());
    let mgr = MemoryManager::new(MemoryConfig::new(64 * 1024, 64 * 1024, 0, 0)).unwrap();
    assert!(matches!(
        mgr.alloc(PoolKind::Index, 0),
        Err(MemoryError::InvalidRequest { .. })
    ));
    assert!(matches!(
        mgr.alloc(PoolKind::Index, 128 * 1024),
        Err(MemoryError::InvalidRequest { .. })
    ));
    let b = mgr.alloc(PoolKind::Index, 5000).unwrap();
    assert_eq!(b.len(), 8 * 1024);
    assert_eq!(b.order(), 1);
    let s = mgr.stats(PoolKind::Index);
    assert_eq!(s.used_bytes, 8 * 1024);
    assert_eq!(s.alloc_failed, 2);
    drop(b);
    assert_eq!(mgr.stats(PoolKind::Index).used_bytes, 0);
}

#[test]
fn block_keeps_manager_alive_and_returns_memory_on_drop() {
    let mgr = MemoryManager::new(MemoryConfig::new(64 * 1024, 64 * 1024, 0, 0)).unwrap();
    let weak = Rc::downgrade(&mgr.inner);
    let mut blocks = Vec::new();
    for i in 0..4u8 {
        let mut b = mgr.alloc(PoolKind::Data, 16 * 1024).unwrap();
        b.as_mut_slice().fill(i);
        blocks.push(b);
    }
    assert_eq!(mgr.stats(PoolKind::Data).used_bytes, 64 * 1024);
    // Drop the only manager handle: live PoolBlocks must keep the inner
    // allocator alive.
    drop(mgr);
    assert!(weak.upgrade().is_some(), "blocks must keep manager alive");
    for (i, b) in blocks.iter().enumerate() {
        assert!(b.iter().all(|&x| x == i as u8));
    }
    // Dropping the last block returns memory and drops the inner manager.
    drop(blocks);
    assert!(
        weak.upgrade().is_none(),
        "manager must drop after last block"
    );
}

#[test]
fn trim_never_releases_chunks_with_live_blocks() {
    let cfg = MemoryConfig::new(64 * 1024, 128 * 1024, 0, 0);
    let mgr = MemoryManager::new(cfg).unwrap();
    let live = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
    let temporary = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
    drop(temporary);
    assert_eq!(mgr.snapshot().free_chunks, 1);
    let trimmed = mgr.trim();
    assert_eq!(trimmed, 1);
    assert_eq!(mgr.snapshot().free_chunks, 0);
    assert_eq!(mgr.snapshot().allocated_chunks, 1);
    let mut live = live;
    live.as_mut_slice()[0] = 0x5A;
    assert_eq!(live[0], 0x5A);
    drop(live);
    assert_eq!(mgr.stats(PoolKind::Data).used_bytes, 0);
    assert_eq!(mgr.snapshot().free_chunks, 1);
    assert_eq!(mgr.trim(), 1);
    assert_eq!(mgr.snapshot().allocated_chunks, 0);
}

#[test]
fn order_zero_chunk_and_zero_elastic_cap() {
    let cfg = MemoryConfig::new(BASE_UNIT, BASE_UNIT, BASE_UNIT, 0);
    let mgr = MemoryManager::new(cfg).unwrap();
    let b = mgr.alloc(PoolKind::Index, 1).unwrap();
    assert_eq!(b.order(), 0);
    assert_eq!(b.len(), BASE_UNIT);
    assert!(mgr.alloc(PoolKind::Index, BASE_UNIT).is_err());
    drop(b);
    assert_eq!(mgr.stats(PoolKind::Index).used_bytes, 0);

    let cfg = MemoryConfig::new(64 * 1024, 128 * 1024, 64 * 1024, 64 * 1024);
    let mgr = MemoryManager::new(cfg).unwrap();
    let d1 = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
    let err = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap_err();
    assert!(matches!(err, MemoryError::OutOfMemory { .. }), "{err}");
    let i1 = mgr.alloc(PoolKind::Index, 64 * 1024).unwrap();
    assert_eq!(mgr.snapshot().allocated_chunks, 2);
    drop((d1, i1));
}
