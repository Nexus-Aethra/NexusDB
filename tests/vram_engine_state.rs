use std::sync::Arc;
use std::thread;

use nexusdb::vram_engine::{
    DoubleBufferedPteTable, INVALID_PAGE, MappingKind, MemoryTier, MockTierBackend, ObjectClass,
    ObjectDesc, POLICY_PERSISTENT, POLICY_PINNED, POLICY_SEGMENT_PREFETCH, PTE_DIRTY, PTE_LOADING,
    PTE_VALID, PageKey, PageKind, PageState, Pte, StoreTierConfig, TierBackend, TierPlacement,
    TierStoreQuota, VramEngine, VramEngineConfig, VramError, device_lookup, make_pte,
    object_desc_coherent,
};

const PAGE: usize = 4096;

fn pattern(seed: u8) -> Vec<u8> {
    (0..PAGE)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn make_engine(backend: &Arc<MockTierBackend>) -> VramEngine {
    VramEngine::new(
        VramEngineConfig::new(PAGE).with_quota(TierStoreQuota::unlimited()),
        backend.clone() as Arc<dyn TierBackend>,
    )
    .unwrap()
}

fn make_store_engine(backend: &Arc<MockTierBackend>, quota: TierStoreQuota) -> VramEngine {
    VramEngine::new(
        VramEngineConfig::new(PAGE)
            .with_quota(quota)
            .with_store(StoreTierConfig::ephemeral(16)),
        backend.clone() as Arc<dyn TierBackend>,
    )
    .unwrap()
}

fn key(logical: u32) -> PageKey {
    PageKey::new(1, 0, PageKind::Kv, logical)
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
fn lease_generation_fence_and_protection() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_engine(&backend);
    let data = pattern(5);
    let id = engine.ensure_page(key(0), PAGE).unwrap().page_id;
    engine.write_page(id, None, &data).unwrap();
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);

    let gen_val = engine.page_generation(id).unwrap();
    assert_eq!(engine.acquire_lease(id).unwrap(), gen_val);
    assert_eq!(engine.page_state(id).unwrap(), PageState::InUse);
    assert!(engine.page_info(id).unwrap().leased);
    // Protected against every mutation while leased.
    assert!(matches!(
        engine.demote_page(id, MemoryTier::Hbm).unwrap_err(),
        VramError::LeaseConflict
    ));
    assert!(matches!(
        engine.write_page(id, None, &data).unwrap_err(),
        VramError::LeaseConflict
    ));
    assert!(matches!(
        engine.drop_page(id).unwrap_err(),
        VramError::LeaseConflict
    ));
    assert!(matches!(
        engine.mark_dirty(id, MemoryTier::Hbm, None).unwrap_err(),
        VramError::LeaseConflict
    ));
    // Stale release generation fails closed without dropping the lease.
    assert!(matches!(
        engine.release_lease(id, gen_val + 7, None).unwrap_err(),
        VramError::StaleGeneration { .. }
    ));
    assert_eq!(engine.page_state(id).unwrap(), PageState::InUse);

    // Release without fence keeps the HBM copy.
    assert_eq!(engine.release_lease(id, gen_val, None), Ok(()));
    assert_eq!(engine.page_state(id).unwrap(), PageState::Ready);
    assert_eq!(engine.stats().hbm_pages, 1);

    // Release with a compute fence defers HBM retirement until poll sees it.
    let gen2 = engine.acquire_lease(id).unwrap();
    engine.release_lease(id, gen2, Some(77)).unwrap();
    assert_eq!(engine.poll(), 0);
    assert_eq!(engine.stats().hbm_pages, 1);
    backend.complete_external_fence(77);
    let n = engine.poll();
    assert!(n >= 1, "expected retire completion, got {n}");
    assert_eq!(engine.stats().hbm_pages, 0);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(engine.page_info(id).unwrap().tier, MemoryTier::HostRam);
    let new_gen = engine.page_generation(id).unwrap();
    assert!(new_gen > gen2);
    // Old generation is now stale for writes.
    assert!(matches!(
        engine.write_page(id, Some(gen2), &data).unwrap_err(),
        VramError::StaleGeneration { .. }
    ));
    engine.write_page(id, Some(new_gen), &pattern(6)).unwrap();

    // Fence failure leaves the page untouched.
    let gen3 = engine.acquire_lease(id).unwrap();
    engine.release_lease(id, gen3, Some(88)).unwrap();
    backend.fail_external_fence(88, "injected retire fence failure");
    let _ = engine.poll();
    assert_eq!(engine.page_info(id).unwrap().tier, MemoryTier::HostRam);
    assert_eq!(engine.stats().hbm_pages, 0);

    // Pin / in-use protection.
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);
    engine.pin_page(id).unwrap();
    assert_eq!(engine.page_state(id).unwrap(), PageState::Pinned);
    assert!(matches!(
        engine.demote_page(id, MemoryTier::Hbm).unwrap_err(),
        VramError::Protected
    ));
    engine.unpin_page(id).unwrap();
    engine.set_in_use(id, true).unwrap();
    assert_eq!(engine.page_state(id).unwrap(), PageState::InUse);
    assert!(matches!(
        engine.demote_page(id, MemoryTier::Hbm).unwrap_err(),
        VramError::Protected
    ));
    engine.set_in_use(id, false).unwrap();
    engine.demote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);
    assert_eq!(engine.page_info(id).unwrap().tier, MemoryTier::HostRam);
    engine.drop_page(id).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
}

#[test]
fn quota_enforcement_and_failure_rollback() {
    let backend = Arc::new(MockTierBackend::new());
    let quota = TierStoreQuota {
        hbm_bytes_limit: PAGE,
        host_ram_bytes_limit: 8 * PAGE,
        store_bytes_limit: 0,
        pinned_staging_bytes: PAGE,
    };
    let engine = make_engine_with_quota(&backend, quota);
    let p0 = engine.ensure_page(key(10), PAGE).unwrap().page_id;
    let p1 = engine.ensure_page(key(11), PAGE).unwrap().page_id;
    let p2 = engine.ensure_page(key(12), PAGE).unwrap().page_id;
    engine.write_page(p0, None, &pattern(1)).unwrap();
    engine.write_page(p1, None, &pattern(2)).unwrap();
    // Host RAM quota: tighten to 2 pages, third write refused with no leak.
    let tight = TierStoreQuota {
        host_ram_bytes_limit: 2 * PAGE,
        ..quota
    };
    engine.set_quota(tight).unwrap();
    assert!(matches!(
        engine.write_page(p2, None, &pattern(3)).unwrap_err(),
        VramError::QuotaExceeded { .. }
    ));
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 2);
    assert!(!engine.page_info(p2).unwrap().resident);
    engine.set_quota(quota).unwrap();

    // Start p0 -> HBM: consumes the single staging slot.
    engine.promote_page(p0, MemoryTier::Hbm).unwrap();
    assert_eq!(engine.stats().pinned_staging_bytes, PAGE);
    // p1 -> HBM is refused by the staging budget while p0 is in flight.
    assert!(matches!(
        engine.promote_page(p1, MemoryTier::Hbm).unwrap_err(),
        VramError::QuotaExceeded { tier: None, .. }
    ));
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 1);
    assert_eq!(engine.page_state(p1).unwrap(), PageState::Ready);
    backend.complete_all();
    assert_eq!(engine.poll(), 1);

    // HBM quota (1 page): p1 cannot be promoted while p0 occupies HBM.
    assert!(matches!(
        engine.promote_page(p1, MemoryTier::Hbm).unwrap_err(),
        VramError::QuotaExceeded {
            tier: Some(MemoryTier::Hbm),
            ..
        }
    ));
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 1);
    assert_eq!(engine.poll(), 0);

    // Lowering quota below current usage fails closed and keeps old quota.
    let shrunk = nexusdb::vram_engine::TierStoreQuota {
        hbm_bytes_limit: 1024,
        ..quota
    };
    assert!(matches!(
        engine.set_quota(shrunk).unwrap_err(),
        VramError::QuotaExceeded { .. }
    ));
    assert_eq!(engine.quota().hbm_bytes_limit, PAGE);

    // Free p0 (the only HBM page) so the next promote fits the HBM quota.
    engine.drop_page(p0).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);

    // Failure injected on poll: promote rolls back and frees its HBM slot.
    let p3 = engine.ensure_page(key(13), PAGE).unwrap().page_id;
    engine.write_page(p3, None, &pattern(4)).unwrap();
    let hbm_before = backend.live_slots(MemoryTier::Hbm);
    backend.fail_next_copy_on_poll();
    engine.promote_page(p3, MemoryTier::Hbm).unwrap();
    assert_eq!(engine.page_state(p3).unwrap(), PageState::Loading);
    assert_eq!(engine.poll(), 1);
    assert_eq!(engine.page_state(p3).unwrap(), PageState::Ready);
    assert_eq!(engine.page_info(p3).unwrap().tier, MemoryTier::HostRam);
    assert_eq!(engine.page_info(p3).unwrap().hbm_phys, INVALID_PAGE);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), hbm_before);
    assert_eq!(engine.stats().pinned_staging_bytes, 0);
    assert!(engine.stats().failed_ops >= 1);
    // Failure injected at begin_copy returns Err with no leaked slot.
    let p4 = engine.ensure_page(key(14), PAGE).unwrap().page_id;
    engine.write_page(p4, None, &pattern(5)).unwrap();
    let hbm_before = backend.live_slots(MemoryTier::Hbm);
    backend.fail_next_begin_copy();
    assert!(matches!(
        engine.promote_page(p4, MemoryTier::Hbm).unwrap_err(),
        VramError::Backend(_)
    ));
    assert_eq!(engine.page_state(p4).unwrap(), PageState::Ready);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), hbm_before);
    assert_eq!(engine.stats().pinned_staging_bytes, 0);

    // Retry p3 succeeds and preserves bytes.
    engine.promote_page(p3, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, p3);
    let mut buf = vec![0u8; PAGE];
    engine.read_page(p3, None, &mut buf).unwrap();
    assert_eq!(buf, pattern(4));

    // Demote dirty HBM copy failure: HBM intact, temp RAM slot freed, gen unchanged.
    engine.mark_dirty(p3, MemoryTier::Hbm, None).unwrap();
    let gen_before = engine.page_generation(p3).unwrap();
    let ram_before = backend.live_slots(MemoryTier::HostRam);
    backend.fail_next_copy_on_poll();
    engine.demote_page(p3, MemoryTier::Hbm).unwrap();
    assert_eq!(engine.poll(), 1);
    assert_eq!(engine.page_state(p3).unwrap(), PageState::Ready);
    assert_eq!(engine.page_generation(p3).unwrap(), gen_before);
    assert_eq!(engine.page_info(p3).unwrap().tier, MemoryTier::Hbm);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), ram_before);
    let mut buf = vec![0u8; PAGE];
    engine.read_page(p3, None, &mut buf).unwrap();
    assert_eq!(buf, pattern(4));
    engine.demote_page(p3, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, p3);
    assert_eq!(engine.page_info(p3).unwrap().tier, MemoryTier::HostRam);

    for id in [p1, p2, p3, p4] {
        let _ = engine.drop_page(id);
    }
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
}

fn make_engine_with_quota(backend: &Arc<MockTierBackend>, quota: TierStoreQuota) -> VramEngine {
    VramEngine::new(
        VramEngineConfig::new(PAGE).with_quota(quota),
        backend.clone() as Arc<dyn TierBackend>,
    )
    .unwrap()
}

#[test]
fn cow_clone_and_savepoint_rollback() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_store_engine(&backend, TierStoreQuota::unlimited());
    let data1 = pattern(51);
    let data2 = pattern(52);
    let data3 = pattern(53);
    let id = engine.ensure_page(key(20), PAGE).unwrap().page_id;
    engine.write_page(id, None, &data1).unwrap();
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);
    engine.promote_page(id, MemoryTier::Store).unwrap();
    assert_eq!(engine.poll(), 1);
    assert_eq!(engine.stats().hbm_pages, 1);
    assert_eq!(engine.stats().host_ram_pages, 1);
    assert_eq!(engine.stats().store_pages, 1);

    let sp1 = engine.create_savepoint().unwrap();
    let gen1 = engine.page_generation(id).unwrap();
    engine.write_page(id, Some(gen1), &data2).unwrap();
    let mut buf = vec![0u8; PAGE];
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data2);
    assert_eq!(engine.stats().store_pages, 0);

    // COW clone is independent from the source.
    let clone = engine.cow_clone_page(id).unwrap();
    assert_ne!(clone, id);
    let mut cbuf = vec![0u8; PAGE];
    engine.read_page(clone, None, &mut cbuf).unwrap();
    assert_eq!(cbuf, data2);
    let cgen = engine.page_generation(clone).unwrap();
    engine.write_page(clone, Some(cgen), &data3).unwrap();
    engine.read_page(clone, None, &mut cbuf).unwrap();
    assert_eq!(cbuf, data3);
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data2);
    // Clone does not hijack the original key lookup.
    assert_eq!(engine.lookup_page(&key(20)).unwrap().page_id, id);

    // Rollback restores content and all three tier copies, removes the clone.
    engine.rollback_to_savepoint(sp1).unwrap();
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data1);
    let ula = engine.ula_cache_entry(id).unwrap();
    assert!(ula.hbm.present && ula.host_ram.present && ula.store.present);
    assert_eq!(engine.stats().hbm_pages, 1);
    assert_eq!(engine.stats().host_ram_pages, 1);
    assert_eq!(engine.stats().store_pages, 1);
    assert!(matches!(
        engine.page_info(clone).unwrap_err(),
        VramError::NotFound
    ));
    assert!(engine.page_generation(id).unwrap() > gen1);
    assert!(engine.stats().cow_clones >= 1);

    // Savepoint stays active after rollback.
    let gen2 = engine.page_generation(id).unwrap();
    engine.write_page(id, Some(gen2), &pattern(54)).unwrap();
    engine.rollback_to_savepoint(sp1).unwrap();
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data1);

    // Nested savepoints.
    let spa = engine.create_savepoint().unwrap();
    let gen3 = engine.page_generation(id).unwrap();
    engine.write_page(id, Some(gen3), &pattern(55)).unwrap();
    let spb = engine.create_savepoint().unwrap();
    let gen4 = engine.page_generation(id).unwrap();
    engine.write_page(id, Some(gen4), &pattern(56)).unwrap();
    engine.rollback_to_savepoint(spb).unwrap();
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, pattern(55));
    engine.rollback_to_savepoint(spa).unwrap();
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data1);
    assert!(matches!(
        engine.rollback_to_savepoint(spb).unwrap_err(),
        VramError::NotFound
    ));
    engine.release_savepoint(spa).unwrap();
    assert!(matches!(
        engine.rollback_to_savepoint(spa).unwrap_err(),
        VramError::NotFound
    ));

    // Rollback refuses protected pages without mutating state.
    let sp = engine.create_savepoint().unwrap();
    let gen5 = engine.page_generation(id).unwrap();
    engine.write_page(id, Some(gen5), &pattern(57)).unwrap();
    let lease_gen = engine.acquire_lease(id).unwrap();
    assert!(matches!(
        engine.rollback_to_savepoint(sp).unwrap_err(),
        VramError::LeaseConflict
    ));
    engine.release_lease(id, lease_gen, None).unwrap();
    engine.pin_page(id).unwrap();
    assert!(matches!(
        engine.rollback_to_savepoint(sp).unwrap_err(),
        VramError::Protected
    ));
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, pattern(57));
    engine.unpin_page(id).unwrap();
    engine.rollback_to_savepoint(sp).unwrap();
    engine.read_page(id, None, &mut buf).unwrap();
    assert_eq!(buf, data1);
    engine.release_savepoint(sp).unwrap();

    // Savepoint creation is refused while an async op is in flight.
    let gen6 = engine.page_generation(id).unwrap();
    engine.write_page(id, Some(gen6), &data2).unwrap();
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    assert!(matches!(
        engine.create_savepoint().unwrap_err(),
        VramError::Busy
    ));
    wait_ready(&engine, &backend, id);

    engine.drop_page(id).unwrap();
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
    assert_eq!(engine.stats().store_pages, 0);
}

fn runtime_state_desc() -> ObjectDesc {
    let mut d = ObjectDesc::for_class(ObjectClass::RuntimeState);
    d.session_id = 1;
    d.layer = 2;
    d.ulacache_group = 5;
    d.tier_mask = MemoryTier::Hbm.tier_bit() | MemoryTier::HostRam.tier_bit();
    d.logical_bytes = PAGE;
    d.hbm = TierPlacement::in_tier(MemoryTier::Hbm, 3, 0, PAGE);
    d.host_ram = TierPlacement::in_tier(MemoryTier::HostRam, 7, 0, PAGE);
    d
}

#[test]
fn residency_catalog_objects_and_coherence() {
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_engine(&backend);
    assert_eq!(runtime_state_desc().mapping_kind, MappingKind::PageTable);
    assert!(object_desc_coherent(&runtime_state_desc()).is_ok());

    let id = engine.register_object(runtime_state_desc()).unwrap();
    assert_ne!(id, 0);
    assert_eq!(
        engine.find_object(ObjectClass::RuntimeState, 1, 2),
        Some(id)
    );
    assert_eq!(engine.find_object(ObjectClass::RuntimeState, 9, 2), None);
    let looked = engine.lookup_object(id).unwrap();
    assert_eq!(looked.object_class, ObjectClass::RuntimeState);
    assert_eq!(looked.ulacache_group, 5);

    // Duplicate explicit object_id is rejected.
    let mut dup = runtime_state_desc();
    dup.object_id = id;
    assert!(matches!(
        engine.register_object(dup).unwrap_err(),
        VramError::AlreadyExists
    ));

    // Update the descriptor (store tier now allowed via persistent policy).
    let mut updated = looked.clone();
    updated.generation = 2;
    updated.policy |= POLICY_PERSISTENT;
    updated.tier_mask |= MemoryTier::Store.tier_bit();
    updated.store = TierPlacement::in_tier(MemoryTier::Store, 1, 0, PAGE);
    engine.update_object(updated.clone()).unwrap();
    assert_eq!(engine.lookup_object(id).unwrap().generation, 2);
    let stats = engine.catalog_stats();
    assert_eq!(stats.objects, 1);
    assert_eq!(stats.resident_hbm, 1);
    assert_eq!(stats.resident_ram, 1);
    assert_eq!(stats.store_backed, 1);
    assert_eq!(stats.hbm_bytes, PAGE);
    assert_eq!(stats.host_ram_bytes, PAGE);
    assert_eq!(stats.store_bytes, PAGE);
    let plan_before = stats.plan_calls;
    engine.plan_residency().unwrap();
    assert_eq!(engine.catalog_stats().plan_calls, plan_before + 1);

    // Coherence failures mirror residency_catalog.hpp.
    let cases: Vec<(ObjectDesc, &str)> = vec![
        (
            {
                let mut d = runtime_state_desc();
                d.mapping_kind = MappingKind::ExtentMap;
                d
            },
            "mapping",
        ),
        (
            {
                let mut d = runtime_state_desc();
                d.alignment = 3;
                d
            },
            "alignment",
        ),
        (
            {
                let mut d = runtime_state_desc();
                d.logical_bytes = 0;
                d
            },
            "logical_bytes",
        ),
        (
            {
                let mut d = runtime_state_desc();
                d.element_bytes = 300;
                d
            },
            "element",
        ),
        (
            {
                let mut d = runtime_state_desc();
                d.tier_mask = 0;
                d
            },
            "tier_mask",
        ),
        (
            {
                let mut d = runtime_state_desc();
                d.tier_mask = MemoryTier::Store.tier_bit();
                d
            },
            "Persistent",
        ),
        (
            {
                let mut d = runtime_state_desc();
                d.ulacache_group = 0;
                d
            },
            "UlaCache",
        ),
        (
            {
                let mut d = runtime_state_desc();
                d.policy = POLICY_SEGMENT_PREFETCH;
                d
            },
            "expert",
        ),
        (
            {
                let mut d = ObjectDesc::for_class(ObjectClass::LookupTable);
                d.ulacache_group = 9;
                d.policy |= POLICY_PINNED;
                d.tier_mask = MemoryTier::HostRam.tier_bit();
                d.logical_bytes = PAGE;
                d
            },
            "LookupTable",
        ),
    ];
    let failed_before = engine.catalog_stats().failed_registrations;
    for (desc, needle) in cases {
        let err = engine.register_object(desc).unwrap_err();
        let msg = format!("{err}");
        assert!(matches!(err, VramError::InvalidArgument(_)), "{msg}");
        assert!(msg.contains(needle), "expected '{needle}' in '{msg}'");
    }
    assert_eq!(
        engine.catalog_stats().failed_registrations,
        failed_before + 9
    );

    // Valid descriptors for every class.
    let mut expert = ObjectDesc::for_class(ObjectClass::ExpertParam);
    expert.layer = 4;
    expert.expert = 3;
    expert.tier_mask = MemoryTier::Hbm.tier_bit();
    expert.logical_bytes = 1024;
    expert.element_bytes = 512;
    let expert_id = engine.register_object(expert).unwrap();
    assert_eq!(
        engine.find_object(ObjectClass::ExpertParam, 0, 4),
        Some(expert_id)
    );

    let mut param = ObjectDesc::for_class(ObjectClass::ModelParamResident);
    param.tier_mask = MemoryTier::Hbm.tier_bit();
    param.logical_bytes = 8192;
    param.hbm = TierPlacement::in_tier(MemoryTier::Hbm, 0, 0, 8192);
    let param_id = engine.register_object(param).unwrap();
    assert_eq!(
        engine.find_object(ObjectClass::ModelParamResident, 0, 0),
        Some(param_id)
    );

    let mut table = ObjectDesc::for_class(ObjectClass::LookupTable);
    table.ulacache_group = 11;
    table.tier_mask = MemoryTier::HostRam.tier_bit();
    table.logical_bytes = PAGE;
    let table_id = engine.register_object(table).unwrap();
    assert_eq!(
        engine.find_object(ObjectClass::LookupTable, 0, 0),
        Some(table_id)
    );

    assert_eq!(engine.catalog_stats().objects, 4);
    engine.remove_object(table_id).unwrap();
    assert!(matches!(
        engine.lookup_object(table_id).unwrap_err(),
        VramError::NotFound
    ));
    assert!(matches!(
        engine.remove_object(table_id).unwrap_err(),
        VramError::NotFound
    ));
    assert_eq!(engine.find_object(ObjectClass::LookupTable, 0, 0), None);
    assert!(engine.plan_residency().is_ok());
}

#[test]
fn pte_double_buffer_generation_and_lookup() {
    let mut table = DoubleBufferedPteTable::new(4);
    assert_eq!(table.active_generation(), 0);
    assert_eq!(table.active_buffer_index(), 0);
    assert_eq!(
        device_lookup(table.active_table(), 4, 0, &[0; 4], 4, None),
        INVALID_PAGE
    );

    table.begin_update().unwrap();
    let pte = Pte::new(2, 7, PageKind::Kv.as_u32(), PTE_VALID | PTE_DIRTY);
    table.set_pte(0, pte).unwrap();
    assert!(matches!(
        table.set_pte(9, pte).unwrap_err(),
        VramError::InvalidArgument(_)
    ));
    table.publish().unwrap();
    assert!(matches!(table.publish().unwrap_err(), VramError::Busy));
    assert!(matches!(table.begin_update().unwrap_err(), VramError::Busy));
    assert!(matches!(
        table.commit_generation(false).unwrap_err(),
        VramError::NotReady
    ));
    assert_eq!(table.active_generation(), 0);
    assert_eq!(table.commit_generation(true).unwrap(), 1);
    assert_eq!(table.active_buffer_index(), 1);
    assert_eq!(table.active_table()[0], pte);
    assert!(!table.device_buffer(0).unwrap()[0].is_valid());

    let gens = [0u32, 0, 7, 0];
    assert_eq!(
        device_lookup(table.active_table(), 4, 0, &gens, 4, Some(0)),
        2
    );
    let stale = [0u32, 0, 8, 0];
    assert_eq!(
        device_lookup(table.active_table(), 4, 0, &stale, 4, Some(0)),
        INVALID_PAGE
    );
    assert_eq!(
        device_lookup(table.active_table(), 4, 0, &gens, 4, Some(1)),
        INVALID_PAGE
    );
    assert_eq!(device_lookup(table.active_table(), 4, 0, &gens, 4, None), 2);
    assert_eq!(
        device_lookup(table.active_table(), 4, 4, &gens, 4, None),
        INVALID_PAGE
    );

    // Second publish clears PTE and bumps generation again.
    table.begin_update().unwrap();
    table.clear_pte(0).unwrap();
    table.publish().unwrap();
    assert_eq!(table.commit_generation(true).unwrap(), 2);
    assert_eq!(table.active_buffer_index(), 0);
    assert!(!table.active_table()[0].is_valid());
    assert_eq!(
        device_lookup(table.active_table(), 4, 0, &gens, 4, None),
        INVALID_PAGE
    );

    // LOADING flag is fail-closed on device lookup.
    table.begin_update().unwrap();
    table
        .set_pte(1, make_pte(2, 7, 0, PTE_VALID | PTE_LOADING))
        .unwrap();
    table.publish().unwrap();
    table.commit_generation(true).unwrap();
    assert_eq!(
        device_lookup(table.active_table(), 4, 1, &gens, 4, None),
        INVALID_PAGE
    );

    // Cancel update and commit-without-pending counters.
    table.begin_update().unwrap();
    table.cancel_update().unwrap();
    assert!(matches!(
        table.cancel_update().unwrap_err(),
        VramError::NotReady
    ));
    assert!(matches!(
        table.commit_generation(true).unwrap_err(),
        VramError::NotReady
    ));
    let stats = table.stats();
    assert!(stats.publish_count >= 3);
    assert_eq!(stats.commit_count, 3);
    assert!(stats.rejected_update_pending_commit >= 1);
    assert_eq!(stats.rejected_commit_fence_pending, 1);
    assert!(stats.rejected_commit_no_pending >= 1);

    // Engine helper builds a valid HBM PTE and fails closed when absent.
    let backend = Arc::new(MockTierBackend::new());
    let engine = make_engine(&backend);
    let id = engine.ensure_page(key(30), PAGE).unwrap().page_id;
    assert!(matches!(
        engine.hbm_pte(id).unwrap_err(),
        VramError::Unmapped
    ));
    engine.write_page(id, None, &pattern(7)).unwrap();
    engine.promote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);
    let info = engine.page_info(id).unwrap();
    let hpte = engine.hbm_pte(id).unwrap();
    assert_eq!(hpte.phys_page, info.hbm_phys);
    assert_eq!(hpte.generation, info.hbm_generation);
    assert_eq!(hpte.kind, PageKind::Kv.as_u32());
    assert!(hpte.flags & PTE_VALID != 0);
    assert!(hpte.flags & PTE_DIRTY != 0);
    let mut page_gens = vec![0u32; (info.hbm_phys + 1) as usize];
    page_gens[info.hbm_phys as usize] = hpte.generation;
    let mut tbl = DoubleBufferedPteTable::new(2);
    tbl.begin_update().unwrap();
    tbl.set_pte(0, hpte).unwrap();
    tbl.publish().unwrap();
    tbl.commit_generation(true).unwrap();
    assert_eq!(
        device_lookup(
            tbl.active_table(),
            2,
            0,
            &page_gens,
            page_gens.len() as u32,
            Some(PageKind::Kv.as_u32())
        ),
        info.hbm_phys
    );
    engine.demote_page(id, MemoryTier::Hbm).unwrap();
    wait_ready(&engine, &backend, id);
    assert!(matches!(
        engine.hbm_pte(id).unwrap_err(),
        VramError::Unmapped
    ));
    engine.drop_page(id).unwrap();
}

#[test]
fn concurrent_page_lifecycle_no_leak() {
    let backend = Arc::new(MockTierBackend::auto_complete());
    let engine = Arc::new(
        VramEngine::new(
            VramEngineConfig::new(PAGE)
                .with_quota(TierStoreQuota::unlimited())
                .with_store(StoreTierConfig::ephemeral(32)),
            backend.clone() as Arc<dyn TierBackend>,
        )
        .unwrap(),
    );
    let mut handles = Vec::new();
    for i in 0..8u32 {
        let engine = engine.clone();
        let backend = backend.clone();
        handles.push(thread::spawn(move || {
            let data = pattern(i as u8);
            let k = PageKey::new(i + 1, 0, PageKind::Kv, 0);
            let id = engine.ensure_page(k, PAGE).unwrap().page_id;
            engine.write_page(id, None, &data).unwrap();
            let mut buf = vec![0u8; PAGE];

            engine.promote_page(id, MemoryTier::Hbm).unwrap();
            wait_ready(&engine, &backend, id);
            engine.read_page(id, None, &mut buf).unwrap();
            assert_eq!(buf, data);

            let gen_val = engine.page_generation(id).unwrap();
            engine
                .mark_dirty(id, MemoryTier::Hbm, Some(gen_val))
                .unwrap();
            engine.demote_page(id, MemoryTier::Hbm).unwrap();
            wait_ready(&engine, &backend, id);
            assert_eq!(engine.page_info(id).unwrap().tier, MemoryTier::HostRam);
            engine.read_page(id, None, &mut buf).unwrap();
            assert_eq!(buf, data);

            // Spill, lease briefly, then writeback-and-evict RAM into Store.
            engine.promote_page(id, MemoryTier::Store).unwrap();
            for _ in 0..8 {
                engine.poll();
                if engine.page_state(id).unwrap() == PageState::Ready {
                    break;
                }
            }
            let lease_gen = engine.acquire_lease(id).unwrap();
            engine.release_lease(id, lease_gen, None).unwrap();
            let gen_val = engine.page_generation(id).unwrap();
            engine
                .mark_dirty(id, MemoryTier::HostRam, Some(gen_val))
                .unwrap();
            engine.demote_page(id, MemoryTier::HostRam).unwrap();
            wait_ready(&engine, &backend, id);
            assert_eq!(engine.page_info(id).unwrap().tier, MemoryTier::Store);
            engine.read_page(id, None, &mut buf).unwrap();
            assert_eq!(buf, data);

            engine.promote_page(id, MemoryTier::HostRam).unwrap();
            engine.poll();
            assert_eq!(engine.page_state(id).unwrap(), PageState::Ready);
            engine.drop_page(id).unwrap();
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let stats = engine.stats();
    assert_eq!(stats.pages, 0);
    assert_eq!(stats.hbm_pages, 0);
    assert_eq!(stats.host_ram_pages, 0);
    assert_eq!(stats.store_pages, 0);
    assert_eq!(stats.failed_ops, 0);
    assert!(stats.promote_calls >= 24);
    assert_eq!(backend.live_slots(MemoryTier::Hbm), 0);
    assert_eq!(backend.live_slots(MemoryTier::HostRam), 0);
    let (allocs, deallocs, _) = backend.counters();
    assert_eq!(allocs, deallocs);
}
