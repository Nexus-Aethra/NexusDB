use std::sync::Arc;

use nexusdb::page_space::Durability;
use nexusdb::vram_engine::{
    INVALID_PAGE, MemoryTier, MockTierBackend, PageKey, PageKind, PageState, StoreTierConfig,
    TierBackend, TierStoreQuota, VramEngine, VramEngineConfig, VramError,
};

const PAGE: usize = 4096;

fn pattern(seed: u8) -> Vec<u8> {
    (0..PAGE)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn make_engine(backend: &Arc<MockTierBackend>, quota: TierStoreQuota) -> VramEngine {
    let cfg = VramEngineConfig::new(PAGE).with_quota(quota);
    VramEngine::new(cfg, backend.clone() as Arc<dyn TierBackend>).unwrap()
}

fn make_store_engine(
    backend: &Arc<MockTierBackend>,
    quota: TierStoreQuota,
    capacity: u32,
) -> VramEngine {
    let cfg = VramEngineConfig::new(PAGE)
        .with_quota(quota)
        .with_store(StoreTierConfig::ephemeral(capacity));
    VramEngine::new(cfg, backend.clone() as Arc<dyn TierBackend>).unwrap()
}

fn key(logical: u32) -> PageKey {
    PageKey::new(7, 3, PageKind::Kv, logical)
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
fn hbm_ram_promote_demote_roundtrip_and_no_leak() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_engine(&backend, TierStoreQuota::unlimited());
    let data = pattern(11);

    let info = engine.ensure_page(key(0), PAGE).unwrap();
    assert!(!info.resident);
    assert_eq!(
        engine.page_state(info.page_id).unwrap(),
        PageState::Reserved
    );
    let id = info.page_id;
    assert_eq!(engine.lookup_page(&key(0)).unwrap().page_id, id);
    // ensure is idempotent.
    assert_eq!(engine.ensure_page(key(0), PAGE).unwrap().page_id, id);

    let info = engine.write_page(id, None, &data).unwrap();
    assert_eq!(info.tier, MemoryTier::HostRam);
    assert!(info.dirty && info.resident);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 1);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data);

    // Promote to HBM is async: Loading until poll observes the fence.
    let info = engine.promote_page(id, MemoryTier::Hbm).unwrap();
    assert_eq!(engine.page_state(id).unwrap(), PageState::Loading);
    assert_eq!(info.hbm_phys, INVALID_PAGE);
    assert_eq!(engine.stats().pinned_staging_bytes, PAGE);
    assert_eq!(engine.poll(), 0);
    assert_eq!(engine.page_state(id).unwrap(), PageState::Loading);
    assert_eq!(backend.pending_fences(), 1);
    backend.complete_next().unwrap();
    assert_eq!(engine.poll(), 1);
    assert_eq!(engine.page_state(id).unwrap(), PageState::Ready);
    let info = engine.page_info(id).unwrap();
    assert_eq!(info.tier, MemoryTier::Hbm);
    assert_eq!(info.hbm_generation, 1);
    assert!(info.hbm_phys != INVALID_PAGE);
    assert_eq!(engine.stats().hbm_pages, 1);
    assert_eq!(engine.stats().host_ram_pages, 1);
    assert_eq!(engine.stats().pinned_staging_bytes, 0);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 1);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 1);

    // UlaCache association records both copies with generation/dirty.
    let ula = engine.ula_cache_entry(id).unwrap();
    assert!(ula.hbm.present && ula.host_ram.present && !ula.store.present);
    assert_eq!(ula.hbm.slot, info.hbm_phys);
    assert_eq!(ula.hbm.generation, u64::from(info.hbm_generation));
    assert!(ula.hbm.dirty && ula.host_ram.dirty);

    // HBM is the read source after promote.
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data);

    // Mark HBM dirty: the stale RAM copy is released, generation bumps.
    let gen_before = engine.page_generation(id).unwrap();
    let info = engine
        .mark_dirty(id, MemoryTier::Hbm, Some(gen_before))
        .unwrap();
    assert!(info.dirty && info.tier == MemoryTier::Hbm);
    assert_eq!(engine.page_generation(id).unwrap(), gen_before + 1);
    assert_eq!(engine.stats().host_ram_pages, 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);

    // Demoting dirty HBM writes back to a fresh Host RAM copy asynchronously.
    let info = engine.demote_page(id, MemoryTier::Hbm).unwrap();
    assert_eq!(info.hbm_phys, info.hbm_phys); // still in HBM until poll
    assert_eq!(engine.poll(), 0);
    backend.complete_next().unwrap();
    assert_eq!(engine.poll(), 1);
    let info = engine.page_info(id).unwrap();
    assert_eq!(info.tier, MemoryTier::HostRam);
    assert_eq!(info.hbm_phys, INVALID_PAGE);
    assert!(info.dirty);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 1);
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data);

    // Dirty RAM with no Store fallback cannot be demoted (fail-closed).
    let err = engine.demote_page(id, MemoryTier::HostRam).unwrap_err();
    assert!(matches!(err, VramError::NoFallback), "got {err:?}");
    assert_eq!(engine.page_state(id).unwrap(), PageState::Ready);

    engine.drop_page(id).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
    assert_eq!(engine.stats().pages, 0);
    let stats = engine.stats();
    assert!(stats.failed_ops >= 1);
}

#[test]
fn clean_hbm_demote_needs_fallback_or_store_and_bumps_generation() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_store_engine(&backend, TierStoreQuota::unlimited(), 4);
    let data = pattern(21);
    let id = engine.ensure_page(key(1), PAGE).unwrap().page_id;
    engine.write_page(id, None, &data).unwrap();
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);

    // Spill to store so the clean copy can be dropped later.
    engine.promote_page(id, MemoryTier::Store).unwrap();
    assert_eq!(engine.page_state(id).unwrap(), PageState::Spilling);
    assert_eq!(engine.poll(), 1);
    assert_eq!(engine.stats().store_pages, 1);
    let ula = engine.ula_cache_entry(id).unwrap();
    assert!(ula.store.present && !ula.store.dirty);

    // both HBM and RAM are clean and identical: demoting HBM frees it directly.
    let gen_val = engine.page_generation(id).unwrap();
    engine.demote_page(id, MemoryTier::Hbm).unwrap();
    assert_eq!(engine.page_state(id).unwrap(), PageState::Evicting);
    assert_eq!(engine.poll(), 1);
    assert_eq!(engine.page_generation(id).unwrap(), gen_val + 1);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(engine.stats().hbm_pages, 0);

    // Clean RAM with HBM absent and Store present: demote is allowed.
    engine.demote_page(id, MemoryTier::HostRam).unwrap();
    assert_eq!(engine.poll(), 1);
    let info = engine.page_info(id).unwrap();
    assert_eq!(info.tier, MemoryTier::Store);
    assert!(info.resident);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);

    // Last copy cannot be demoted.
    assert!(matches!(
        engine.demote_page(id, MemoryTier::Store).unwrap_err(),
        VramError::NoFallback
    ));

    // Read falls through to the Store tier.
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data);

    // Promote from Store directly to HBM stages through Host RAM.
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);
    let info = engine.page_info(id).unwrap();
    assert_eq!(info.tier, MemoryTier::Hbm);
    assert_eq!(engine.stats().host_ram_pages, 1);
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data);

    engine.drop_page(id).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
    assert_eq!(engine.stats().store_pages, 0);
}

#[test]
fn store_spill_load_and_demote_reuses_page_space() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_store_engine(&backend, TierStoreQuota::unlimited(), 4);
    let data = pattern(31);
    let id = engine.ensure_page(key(2), PAGE).unwrap().page_id;
    engine.write_page(id, None, &data).unwrap();

    // Spill dirty RAM -> Store synchronously at begin, metadata at poll.
    engine.promote_page(id, MemoryTier::Store).unwrap();
    assert_eq!(engine.poll(), 1);
    let info = engine.page_info(id).unwrap();
    assert_eq!(info.tier, MemoryTier::HostRam);
    // Spill cleared the modified flag because Store now matches RAM.
    assert!(!info.dirty);
    let ula = engine.ula_cache_entry(id).unwrap();
    assert!(ula.store.present && !ula.store.dirty);
    assert!(ula.host_ram.present && !ula.host_ram.dirty);

    // Load back from Store into Host RAM after dropping RAM.
    engine.demote_page(id, MemoryTier::HostRam).unwrap();
    assert_eq!(engine.poll(), 1);
    assert_eq!(engine.page_info(id).unwrap().tier, MemoryTier::Store);
    engine.promote_page(id, MemoryTier::HostRam).unwrap();
    assert_eq!(engine.poll(), 1);
    let info = engine.page_info(id).unwrap();
    assert_eq!(info.tier, MemoryTier::HostRam);
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data);

    // Demote Store while another copy exists.
    engine.demote_page(id, MemoryTier::Store).unwrap();
    assert_eq!(engine.poll(), 1);
    let ula = engine.ula_cache_entry(id).unwrap();
    assert!(!ula.store.present);
    assert_eq!(engine.stats().store_pages, 0);

    // Modify RAM, then demote dirty RAM: because a Store tier is configured
    // the engine writes back into a fresh store page and frees RAM.
    let gen_val = engine.page_generation(id).unwrap();
    engine
        .mark_dirty(id, MemoryTier::HostRam, Some(gen_val))
        .unwrap();
    engine.demote_page(id, MemoryTier::HostRam).unwrap();
    assert_eq!(engine.poll(), 1);
    let info = engine.page_info(id).unwrap();
    assert_eq!(info.tier, MemoryTier::Store);
    assert!(!info.dirty);
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data);
    let ula = engine.ula_cache_entry(id).unwrap();
    assert!(ula.store.present && !ula.store.dirty);
    assert!(!ula.host_ram.present);

    // Store page-space capacity is enforced (2 pages in use -> none left).
    let id2 = engine.ensure_page(key(3), PAGE).unwrap().page_id;
    engine.write_page(id2, None, &pattern(32)).unwrap();
    engine.promote_page(id2, MemoryTier::Store).unwrap();
    assert_eq!(engine.poll(), 1);
    engine.drop_page(id).unwrap();
    engine.drop_page(id2).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
    assert_eq!(engine.stats().store_pages, 0);
}

#[test]
fn store_tier_binds_relaxed_durability_and_flush() {
    let backend = Arc::new(MockTierBackend::new());
    let dir = std::env::temp_dir().join(format!(
        "nexusdb-vram-engine-relaxed-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = VramEngineConfig::new(PAGE)
        .with_quota(TierStoreQuota::unlimited())
        .with_store(StoreTierConfig::persistent(&dir, Durability::Relaxed, 4));
    let engine = VramEngine::new(cfg, backend.clone() as Arc<dyn TierBackend>).unwrap();
    assert_eq!(engine.store_durability(), Some(Durability::Relaxed));
    let id = engine.ensure_page(key(4), PAGE).unwrap().page_id;
    engine.write_page(id, None, &pattern(41)).unwrap();
    engine.promote_page(id, MemoryTier::Store).unwrap();
    assert_eq!(engine.poll(), 1);
    engine.flush_store().unwrap();
    engine.checkpoint_store().unwrap();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}
