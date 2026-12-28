use std::sync::Arc;

use nexusdb::vram_engine::{
    MemoryTier, MockTierBackend, PageKey, PageKind, PageState, StoreTierConfig, TierBackend,
    TierStoreQuota, VramEngine, VramEngineConfig, VramError,
};

const PAGE: usize = 4096;

fn pattern(seed: u8) -> Vec<u8> {
    (0..PAGE)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn key(logical: u32) -> PageKey {
    PageKey::new(1, 0, PageKind::Kv, logical)
}

fn make_engine(backend: &Arc<MockTierBackend>) -> VramEngine {
    VramEngine::new(
        VramEngineConfig::new(PAGE).with_quota(TierStoreQuota::unlimited()),
        backend.clone() as Arc<dyn TierBackend>,
    )
    .unwrap()
}

fn make_store_engine(
    backend: &Arc<MockTierBackend>,
    capacity_pages: u32,
    quota: TierStoreQuota,
) -> VramEngine {
    VramEngine::new(
        VramEngineConfig::new(PAGE)
            .with_quota(quota)
            .with_store(StoreTierConfig::ephemeral(capacity_pages)),
        backend.clone() as Arc<dyn TierBackend>,
    )
    .unwrap()
}

fn wait_ready(engine: &VramEngine, backend: &MockTierBackend, page_id: u64) {
    for _ in 0..8 {
        backend.complete_all();
        engine.poll();
        if engine.page_state(page_id).unwrap() == PageState::Ready {
            return;
        }
    }
    panic!("page {page_id} never became READY");
}

#[test]
fn fence_retire_window_protects_hbm_until_poll() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_engine(&backend);
    let data = pattern(31);
    let id = engine.ensure_page(key(1), PAGE).unwrap().page_id;
    engine.write_page(id, None, &data).unwrap();
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);
    let sp = engine.create_savepoint().unwrap();

    let gen_val = engine.page_generation(id).unwrap();
    let lease_gen = engine.acquire_lease(id).unwrap();
    engine.release_lease(id, lease_gen, Some(555)).unwrap();
    // Window: fence not observed yet -> page stays protected and retiring.
    let info = engine.page_info(id).unwrap();
    assert!(info.retiring);
    assert_eq!(info.tier, MemoryTier::Hbm);
    assert_eq!(engine.page_state(id).unwrap(), PageState::InUse);
    assert!(matches!(engine.hbm_pte(id).unwrap_err(), VramError::Busy));
    assert!(matches!(
        engine
            .write_page(id, Some(gen_val), &pattern(32))
            .unwrap_err(),
        VramError::LeaseConflict
    ));
    assert!(matches!(
        engine.drop_page(id).unwrap_err(),
        VramError::LeaseConflict
    ));
    assert!(matches!(
        engine.demote_page(id, MemoryTier::Hbm).unwrap_err(),
        VramError::LeaseConflict
    ));
    assert!(matches!(
        engine.promote_page(id, MemoryTier::HostRam).unwrap_err(),
        VramError::LeaseConflict
    ));
    assert!(matches!(
        engine.create_savepoint().unwrap_err(),
        VramError::LeaseConflict
    ));
    assert!(matches!(
        engine.rollback_to_savepoint(sp).unwrap_err(),
        VramError::LeaseConflict
    ));
    assert!(matches!(
        engine.acquire_lease(id).unwrap_err(),
        VramError::Busy
    ));
    // Slot is still live in the backend (HBM copy not released early).
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 1);
    assert_eq!(engine.poll(), 0);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 1);

    backend.complete_external_fence(555);
    assert!(engine.poll() >= 1);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    let info = engine.page_info(id).unwrap();
    assert!(!info.retiring);
    assert_eq!(info.tier, MemoryTier::HostRam);
    assert_eq!(engine.stats().hbm_pages, 0);

    // Failing retire fence keeps the HBM copy, exposes poll error, unprotects.
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data);
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);
    let gen2 = engine.acquire_lease(id).unwrap();
    engine.release_lease(id, gen2, Some(666)).unwrap();
    backend.fail_external_fence(666, "injected retire fence failure");
    let failed_before = engine.stats().failed_ops;
    let _ = engine.poll();
    assert_eq!(engine.stats().failed_ops, failed_before + 1);
    let msg = engine.take_poll_error().unwrap();
    assert!(msg.contains("666"), "{msg}");
    let info = engine.page_info(id).unwrap();
    assert!(!info.retiring);
    assert_eq!(info.tier, MemoryTier::Hbm);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 1);
    engine.drop_page(id).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
}

#[test]
fn deallocate_failure_orphan_retry_no_leak() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_engine(&backend);
    let id = engine.ensure_page(key(2), PAGE).unwrap().page_id;
    engine.write_page(id, None, &pattern(33)).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 1);

    // Old RAM slot fails to deallocate during write: new state commits, old
    // slot is tracked as an orphan and retried by poll().
    backend.fail_next_deallocate(MemoryTier::HostRam);
    engine.write_page(id, None, &pattern(34)).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 2);
    let failed = engine.stats().failed_ops;
    assert!(failed >= 1);
    let msg = engine.take_poll_error().unwrap();
    assert!(msg.contains("deallocate"), "{msg}");
    let n = engine.poll();
    assert_eq!(n, 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 1);
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, pattern(34));

    // Drop has the same orphan/retry behavior and no double free.
    backend.fail_next_deallocate(MemoryTier::HostRam);
    engine.drop_page(id).unwrap();
    assert_eq!(engine.stats().pages, 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 1);
    assert!(engine.take_poll_error().unwrap().contains("deallocate"));
    engine.poll();
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
    let (allocs, deallocs, _) = backend.counters();
    assert_eq!(allocs, deallocs);
}

#[test]
fn stale_store_promote_refreshes_and_dirty_demote_quota() {
    let backend = Arc::new(MockTierBackend::new());
    let quota = TierStoreQuota {
        store_bytes_limit: PAGE,
        ..TierStoreQuota::unlimited()
    };
    let engine = make_store_engine(&backend, 2, quota);
    let data = pattern(41);
    let id = engine.ensure_page(key(3), PAGE).unwrap().page_id;
    engine.write_page(id, None, &data).unwrap();
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);
    engine.promote_page(id, MemoryTier::Store).unwrap();
    assert_eq!(engine.poll(), 1);
    let ula = engine.ula_cache_entry(id).unwrap();
    assert!(ula.store.present && !ula.store.dirty);
    assert_eq!(engine.stats().store_pages, 1);

    // mark_dirty makes the existing Store copy stale.
    let gen_val = engine.page_generation(id).unwrap();
    engine
        .mark_dirty(id, MemoryTier::HostRam, Some(gen_val))
        .unwrap();
    let ula = engine.ula_cache_entry(id).unwrap();
    assert!(ula.store.dirty);
    assert!(!ula.hbm.present);

    // promote(Store) refreshes stale content in place instead of no-op Ok.
    let promotes = engine.stats().promote_calls;
    engine.promote_page(id, MemoryTier::Store).unwrap();
    assert_eq!(engine.stats().promote_calls, promotes + 1);
    let ula = engine.ula_cache_entry(id).unwrap();
    assert!(!ula.store.dirty);
    assert_eq!(
        engine.stats().store_pages,
        1,
        "refresh must reuse the existing Store page under a 1-page quota"
    );

    // Dirty RAM demote overwrites the existing Store page: net Store usage
    // is zero, so a Store quota already at its 1-page limit must allow it.
    let gen_val = engine.page_generation(id).unwrap();
    engine
        .mark_dirty(id, MemoryTier::HostRam, Some(gen_val))
        .unwrap();
    let ram_slots = backend.live_slots(MemoryTier::HostRam);
    engine.demote_page(id, MemoryTier::HostRam).unwrap();
    engine.poll();
    assert_eq!(engine.page_state(id).unwrap(), PageState::Ready);
    assert_eq!(engine.page_info(id).unwrap().tier, MemoryTier::Store);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), ram_slots - 1);
    assert_eq!(engine.stats().store_pages, 1);
    assert!(!engine.ula_cache_entry(id).unwrap().store.dirty);
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data);
    engine.drop_page(id).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
    assert_eq!(engine.stats().store_pages, 0);
}

#[test]
fn savepoint_rollback_with_full_store_capacity() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_store_engine(&backend, 2, TierStoreQuota::unlimited());
    let data0 = pattern(61);
    let data1 = pattern(62);
    let p0 = engine.ensure_page(key(50), PAGE).unwrap().page_id;
    let p1 = engine.ensure_page(key(51), PAGE).unwrap().page_id;
    engine.write_page(p0, None, &data0).unwrap();
    engine.write_page(p1, None, &data1).unwrap();
    engine.promote_page(p0, MemoryTier::Store).unwrap();
    engine.poll();
    engine.promote_page(p1, MemoryTier::Store).unwrap();
    engine.poll();
    assert_eq!(engine.stats().store_pages, 2);

    let sp = engine.create_savepoint().unwrap();
    let gen0 = engine.page_generation(p0).unwrap();
    engine.write_page(p0, Some(gen0), &pattern(63)).unwrap();
    let mut buf = vec![0u8; PAGE];
    engine.read_page(p0, None, &mut buf).unwrap();
    assert_eq!(buf, pattern(63));
    assert_eq!(engine.stats().store_pages, 1);

    // Capacity is 2 and p1 still occupies one page; rollback must reuse p1's
    // existing Store page and allocate only one new page for p0.
    engine.rollback_to_savepoint(sp).unwrap();
    engine.read_page(p0, None, &mut buf).unwrap();
    assert_eq!(buf, data0);
    engine.read_page(p1, None, &mut buf).unwrap();
    assert_eq!(buf, data1);
    assert_eq!(engine.stats().store_pages, 2);
    assert!(engine.ula_cache_entry(p0).unwrap().store.present);
    assert!(engine.ula_cache_entry(p1).unwrap().store.present);
    engine.release_savepoint(sp).unwrap();
    engine.drop_page(p0).unwrap();
    engine.drop_page(p1).unwrap();
    assert_eq!(engine.stats().store_pages, 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
}

#[test]
fn savepoint_release_only_target_guards_and_limit() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_engine(&backend);
    let data_a = pattern(71);
    let data_b = pattern(72);
    let id = engine.ensure_page(key(60), PAGE).unwrap().page_id;
    engine.write_page(id, None, &data_a).unwrap();
    let sp1 = engine.create_savepoint().unwrap();
    engine.write_page(id, None, &data_b).unwrap();
    let sp2 = engine.create_savepoint().unwrap();
    engine.write_page(id, None, &pattern(73)).unwrap();

    // release(sp1) removes only sp1; sp2 stays usable.
    engine.release_savepoint(sp1).unwrap();
    assert!(matches!(
        engine.rollback_to_savepoint(sp1).unwrap_err(),
        VramError::NotFound
    ));
    engine.rollback_to_savepoint(sp2).unwrap();
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data_b);
    engine.release_savepoint(sp2).unwrap();

    // Guard snapshot against active leases and in-use pages.
    let lease_gen = engine.acquire_lease(id).unwrap();
    assert!(matches!(
        engine.create_savepoint().unwrap_err(),
        VramError::LeaseConflict
    ));
    engine.release_lease(id, lease_gen, None).unwrap();
    engine.set_in_use(id, true).unwrap();
    assert!(matches!(
        engine.create_savepoint().unwrap_err(),
        VramError::Protected
    ));
    engine.set_in_use(id, false).unwrap();

    // Savepoint limit is fail-closed.
    let mut ids = Vec::new();
    for _ in 0..16 {
        ids.push(engine.create_savepoint().unwrap());
    }
    assert!(matches!(
        engine.create_savepoint().unwrap_err(),
        VramError::InvalidState(_)
    ));
    for sp in ids {
        engine.release_savepoint(sp).unwrap();
    }
    engine.drop_page(id).unwrap();
}

#[test]
fn drop_engine_frees_residual_slots_and_pte_guards() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_engine(&backend);
    let id = engine.ensure_page(key(70), PAGE).unwrap().page_id;
    engine.write_page(id, None, &pattern(81)).unwrap();
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 1);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 1);
    drop(engine);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);

    // Zero fence token is rejected; hbm_pte is Busy while an op is pending.
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_engine(&backend);
    let id = engine.ensure_page(key(71), PAGE).unwrap().page_id;
    engine.write_page(id, None, &pattern(82)).unwrap();
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    assert!(matches!(engine.hbm_pte(id).unwrap_err(), VramError::Busy));
    wait_ready(&engine, &backend, id);
    assert!(engine.hbm_pte(id).is_ok());
    let gen_val = engine.acquire_lease(id).unwrap();
    assert!(matches!(
        engine.release_lease(id, gen_val, Some(0)).unwrap_err(),
        VramError::InvalidArgument(_)
    ));
    engine.release_lease(id, gen_val, None).unwrap();
    engine.drop_page(id).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
}
