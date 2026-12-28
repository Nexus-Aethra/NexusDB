use std::sync::Arc;

use nexusdb::vram_engine::{
    DoubleBufferedPteTable, INVALID_PAGE, MemoryTier, MockTierBackend, PTE_DIRTY, PTE_LOADING,
    PTE_VALID, PageKey, PageKind, PageState, Pte, TierBackend, TierStoreQuota, VramEngine,
    VramEngineConfig, VramError, device_lookup, make_pte,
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
    // Non-empty but too-short generation slice fails closed for in-range phys.
    assert_eq!(
        device_lookup(table.active_table(), 4, 0, &gens[..2], 4, Some(0)),
        INVALID_PAGE
    );
    assert_eq!(
        device_lookup(table.active_table(), 4, 0, &gens, 4, Some(1)),
        INVALID_PAGE
    );
    // Empty slice skips the generation check (NULL in C).
    assert_eq!(
        device_lookup(table.active_table(), 4, 0, &[], 4, Some(0)),
        2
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
