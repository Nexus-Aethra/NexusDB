use std::ffi::c_void;
use std::ptr;

use nexusdb::vram_engine::ffi::*;
use nexusdb::vram_engine::{
    CopyRequest, FenceStatus, INVALID_PAGE, MemoryTier, MockTierBackend, ObjectClass, PTE_DIRTY,
    PTE_VALID, PageKind, TierBackend,
};

const PAGE: usize = 4096;

fn pattern(seed: u8) -> Vec<u8> {
    (0..PAGE)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

unsafe extern "C" fn cb_alloc(ud: *mut c_void, tier: u32, bytes: u64, out_slot: *mut u32) -> i32 {
    let b = unsafe { &*(ud as *const MockTierBackend) };
    let Some(t) = MemoryTier::from_u32(tier) else {
        return 1;
    };
    match b.allocate(t, bytes as usize) {
        Ok(slot) => {
            unsafe { *out_slot = slot };
            0
        }
        Err(_) => 2,
    }
}

unsafe extern "C" fn cb_free(ud: *mut c_void, tier: u32, slot: u32) -> i32 {
    let b = unsafe { &*(ud as *const MockTierBackend) };
    let Some(t) = MemoryTier::from_u32(tier) else {
        return 1;
    };
    match b.deallocate(t, slot) {
        Ok(()) => 0,
        Err(_) => 2,
    }
}

unsafe extern "C" fn cb_read(
    ud: *mut c_void,
    tier: u32,
    slot: u32,
    dst: *mut c_void,
    bytes: u64,
) -> i32 {
    let b = unsafe { &*(ud as *const MockTierBackend) };
    let Some(t) = MemoryTier::from_u32(tier) else {
        return 1;
    };
    let dst = unsafe { std::slice::from_raw_parts_mut(dst.cast::<u8>(), bytes as usize) };
    match b.read_slot(t, slot, dst) {
        Ok(()) => 0,
        Err(_) => 2,
    }
}

unsafe extern "C" fn cb_write(
    ud: *mut c_void,
    tier: u32,
    slot: u32,
    src: *const c_void,
    bytes: u64,
) -> i32 {
    let b = unsafe { &*(ud as *const MockTierBackend) };
    let Some(t) = MemoryTier::from_u32(tier) else {
        return 1;
    };
    let src = unsafe { std::slice::from_raw_parts(src.cast::<u8>(), bytes as usize) };
    match b.write_slot(t, slot, src) {
        Ok(()) => 0,
        Err(_) => 2,
    }
}

unsafe extern "C" fn cb_begin_copy(
    ud: *mut c_void,
    req: *const SiVramCopyReq,
    out_fence: *mut u64,
) -> i32 {
    let b = unsafe { &*(ud as *const MockTierBackend) };
    let r = unsafe { &*req };
    let (Some(src), Some(dst)) = (
        MemoryTier::from_u32(r.src_tier),
        MemoryTier::from_u32(r.dst_tier),
    ) else {
        return 1;
    };
    let copy = CopyRequest {
        src_tier: src,
        src_slot: r.src_slot,
        dst_tier: dst,
        dst_slot: r.dst_slot,
        bytes: r.bytes as usize,
    };
    match b.begin_copy(copy) {
        Ok(fence) => {
            unsafe { *out_fence = fence };
            0
        }
        Err(_) => 2,
    }
}

unsafe extern "C" fn cb_poll(ud: *mut c_void, fence: u64, out_ready: *mut u32) -> i32 {
    let b = unsafe { &*(ud as *const MockTierBackend) };
    match b.poll_fence(fence) {
        Ok(FenceStatus::Ready) => {
            unsafe { *out_ready = 1 };
            0
        }
        Ok(FenceStatus::Pending) => {
            unsafe { *out_ready = 0 };
            0
        }
        Err(_) => 2,
    }
}

struct Harness {
    engine: *mut SiVramEngine,
    backend: *mut MockTierBackend,
    _ops: Box<SiVramBackendOps>,
}

impl Harness {
    fn new() -> Self {
        let backend = Box::into_raw(Box::new(MockTierBackend::new()));
        let mut ops = Box::new(SiVramBackendOps {
            abi_version: SI_VRAM_BACKEND_ABI_VERSION,
            reserved0: 0,
            user_data: backend.cast::<c_void>(),
            allocate: Some(cb_alloc),
            deallocate: Some(cb_free),
            read_slot: Some(cb_read),
            write_slot: Some(cb_write),
            begin_copy: Some(cb_begin_copy),
            poll_fence: Some(cb_poll),
        });
        let store = SiVramStoreConfig {
            enabled: 1,
            durability: 0,
            capacity_pages: 16,
            reserved0: 0,
            data_dir: ptr::null(),
            namespace: ptr::null(),
            space: ptr::null(),
        };
        let cfg = SiVramConfig {
            page_bytes: PAGE as u64,
            hbm_bytes_limit: 0,
            host_ram_bytes_limit: 0,
            store_bytes_limit: 0,
            pinned_staging_bytes: 0,
            backend: &mut *ops,
            store,
        };
        let mut engine: *mut SiVramEngine = ptr::null_mut();
        let rc = unsafe { si_vram_engine_create(&cfg, &mut engine) };
        assert_eq!(rc, SI_VRAM_OK, "engine create failed");
        assert!(!engine.is_null());
        Self {
            engine,
            backend,
            _ops: ops,
        }
    }
    fn last_error(&self) -> String {
        let mut buf = [0i8; 256];
        let rc = unsafe { si_vram_engine_last_error(self.engine, buf.as_mut_ptr(), buf.len()) };
        assert_eq!(rc, SI_VRAM_OK);
        unsafe { std::ffi::CStr::from_ptr(buf.as_ptr()) }
            .to_string_lossy()
            .into_owned()
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        unsafe {
            si_vram_engine_destroy(self.engine);
            drop(Box::from_raw(self.backend));
        }
    }
}

fn key(session: u32, layer: u32, kind: PageKind, logical: u32) -> SiVramPageKey {
    SiVramPageKey {
        session_id: session,
        layer,
        kind: kind.as_u32(),
        logical_page: logical,
    }
}

#[test]
fn c_abi_backend_driver_contract_is_mandatory() {
    // Kernel/driver contract: every mandatory backend op and the ABI version
    // must be present, otherwise si_vram_engine_create fails closed.
    let h = Harness::new();
    let base = *h._ops;
    let store = SiVramStoreConfig {
        enabled: 0,
        durability: 0,
        capacity_pages: 0,
        reserved0: 0,
        data_dir: ptr::null(),
        namespace: ptr::null(),
        space: ptr::null(),
    };
    let try_ops = |ops: &mut SiVramBackendOps| -> i32 {
        let cfg = SiVramConfig {
            page_bytes: PAGE as u64,
            hbm_bytes_limit: 0,
            host_ram_bytes_limit: 0,
            store_bytes_limit: 0,
            pinned_staging_bytes: 0,
            backend: &mut *ops,
            store,
        };
        let mut engine: *mut SiVramEngine = ptr::null_mut();
        let rc = unsafe { si_vram_engine_create(&cfg, &mut engine) };
        if rc == SI_VRAM_OK && !engine.is_null() {
            unsafe { si_vram_engine_destroy(engine) };
        }
        rc
    };

    let mut ok = base;
    assert_eq!(try_ops(&mut ok), SI_VRAM_OK, "complete driver accepted");

    let mut missing = base;
    missing.allocate = None;
    assert_eq!(try_ops(&mut missing), SI_VRAM_ERR_INVALID_ARGUMENT);
    let mut missing = base;
    missing.deallocate = None;
    assert_eq!(try_ops(&mut missing), SI_VRAM_ERR_INVALID_ARGUMENT);
    let mut missing = base;
    missing.read_slot = None;
    assert_eq!(try_ops(&mut missing), SI_VRAM_ERR_INVALID_ARGUMENT);
    let mut missing = base;
    missing.write_slot = None;
    assert_eq!(try_ops(&mut missing), SI_VRAM_ERR_INVALID_ARGUMENT);
    let mut missing = base;
    missing.begin_copy = None;
    assert_eq!(try_ops(&mut missing), SI_VRAM_ERR_INVALID_ARGUMENT);
    let mut missing = base;
    missing.poll_fence = None;
    assert_eq!(try_ops(&mut missing), SI_VRAM_ERR_INVALID_ARGUMENT);

    let mut bad_abi = base;
    bad_abi.abi_version = SI_VRAM_BACKEND_ABI_VERSION + 1;
    assert_eq!(try_ops(&mut bad_abi), SI_VRAM_ERR_INVALID_ARGUMENT);
}

#[test]
fn c_abi_engine_lifecycle_and_page_flow() {
    // create failures are fail-closed
    let mut engine: *mut SiVramEngine = ptr::null_mut();
    let rc = unsafe { si_vram_engine_create(ptr::null(), &mut engine) };
    assert_eq!(rc, SI_VRAM_ERR_INVALID_ARGUMENT);

    let h = Harness::new();
    let e = h.engine;

    let mut info = SiVramPageInfo::default();
    let k = key(3, 4, PageKind::Kv, 0);
    assert_eq!(
        unsafe { si_vram_ensure_page(e, &k, PAGE as u64, &mut info) },
        SI_VRAM_OK
    );
    let id = info.page_id;
    assert_eq!(info.key, k);
    assert_eq!(info.resident, 0);
    assert_eq!(info.bytes, PAGE as u64);

    let data = pattern(11);
    assert_eq!(
        unsafe {
            si_vram_write_page(
                e,
                id,
                0,
                0,
                data.as_ptr().cast::<c_void>(),
                data.len() as u64,
                &mut info,
            )
        },
        SI_VRAM_OK
    );
    assert_eq!(info.tier, SI_VRAM_TIER_HOST_RAM);
    assert_eq!(info.resident, 1);
    assert_eq!(info.dirty, 1);
    let gen0 = info.generation;

    // stale write generation fails closed and records last_error
    assert_eq!(
        unsafe {
            si_vram_write_page(
                e,
                id,
                gen0.wrapping_sub(1),
                1,
                data.as_ptr().cast::<c_void>(),
                data.len() as u64,
                &mut info,
            )
        },
        SI_VRAM_ERR_STALE_GENERATION
    );
    assert!(h.last_error().contains("generation"));

    let mut out = SiVramPageInfo::default();
    assert_eq!(unsafe { si_vram_lookup_page(e, &k, &mut out) }, SI_VRAM_OK);
    assert_eq!(out.page_id, id);

    // promote HBM, fence pending then complete + poll
    assert_eq!(
        unsafe { si_vram_promote_page(e, id, SI_VRAM_TIER_HBM, &mut info) },
        SI_VRAM_OK
    );
    assert_eq!(info.resident, 1);
    let mut completed = 0u64;
    assert_eq!(unsafe { si_vram_poll(e, &mut completed) }, SI_VRAM_OK);
    assert_eq!(completed, 0);
    assert_eq!(unsafe { si_vram_page_info(e, id, &mut out) }, SI_VRAM_OK);
    assert_eq!(out.tier, SI_VRAM_TIER_HOST_RAM);

    unsafe {
        (*h.backend).complete_all();
    }
    assert_eq!(unsafe { si_vram_poll(e, &mut completed) }, SI_VRAM_OK);
    assert_eq!(completed, 1);
    assert_eq!(unsafe { si_vram_page_info(e, id, &mut out) }, SI_VRAM_OK);
    assert_eq!(out.tier, SI_VRAM_TIER_HBM);
    assert_ne!(out.hbm_phys, INVALID_PAGE);
    let hbm_gen = out.hbm_generation;
    assert_ne!(hbm_gen, 0);

    // read back through C ABI
    let mut buf = vec![0u8; PAGE];
    assert_eq!(
        unsafe {
            si_vram_read_page(
                e,
                id,
                0,
                0,
                buf.as_mut_ptr().cast::<c_void>(),
                buf.len() as u64,
            )
        },
        SI_VRAM_OK
    );
    assert_eq!(buf, data);

    // lease + fence retirement
    let mut lease_gen = 0u32;
    assert_eq!(
        unsafe { si_vram_acquire_lease(e, id, &mut lease_gen) },
        SI_VRAM_OK
    );
    assert_eq!(unsafe { si_vram_page_info(e, id, &mut out) }, SI_VRAM_OK);
    assert_eq!(out.leased, 1);
    assert_eq!(
        unsafe { si_vram_demote_page(e, id, SI_VRAM_TIER_HBM, &mut info) },
        SI_VRAM_ERR_LEASE_CONFLICT
    );
    assert_eq!(
        unsafe { si_vram_release_lease(e, id, lease_gen.wrapping_add(1), 0, 0) },
        SI_VRAM_ERR_STALE_GENERATION
    );
    assert_eq!(
        unsafe { si_vram_release_lease(e, id, lease_gen, 1, 4242) },
        SI_VRAM_OK
    );
    assert_eq!(unsafe { si_vram_poll(e, &mut completed) }, SI_VRAM_OK);
    assert_eq!(completed, 0);
    unsafe {
        (*h.backend).complete_external_fence(4242);
    }
    assert_eq!(unsafe { si_vram_poll(e, &mut completed) }, SI_VRAM_OK);
    assert!(completed >= 1);
    assert_eq!(unsafe { si_vram_page_info(e, id, &mut out) }, SI_VRAM_OK);
    assert_eq!(out.tier, SI_VRAM_TIER_HOST_RAM);

    // spill to Store then UlaCache entry shows all tiers
    assert_eq!(
        unsafe { si_vram_promote_page(e, id, SI_VRAM_TIER_STORE, &mut info) },
        SI_VRAM_OK
    );
    assert_eq!(unsafe { si_vram_poll(e, &mut completed) }, SI_VRAM_OK);
    assert!(completed >= 1);
    let mut ula = SiVramUlaEntry::default();
    assert_eq!(unsafe { si_vram_ula_entry(e, id, &mut ula) }, SI_VRAM_OK);
    assert_eq!(ula.page_id, id);
    assert_eq!(ula.host_ram.present, 1);
    assert_eq!(ula.store.present, 1);
    assert_eq!(ula.hbm.present, 0);

    // savepoint + COW + rollback
    let mut sp = 0u64;
    assert_eq!(unsafe { si_vram_create_savepoint(e, &mut sp) }, SI_VRAM_OK);
    let data2 = pattern(12);
    assert_eq!(
        unsafe {
            si_vram_write_page(
                e,
                id,
                0,
                0,
                data2.as_ptr().cast::<c_void>(),
                data2.len() as u64,
                &mut info,
            )
        },
        SI_VRAM_OK
    );
    let mut clone = 0u64;
    assert_eq!(
        unsafe { si_vram_cow_clone_page(e, id, &mut clone) },
        SI_VRAM_OK
    );
    assert_ne!(clone, id);
    assert_eq!(unsafe { si_vram_rollback_to_savepoint(e, sp) }, SI_VRAM_OK);
    assert_eq!(
        unsafe {
            si_vram_read_page(
                e,
                id,
                0,
                0,
                buf.as_mut_ptr().cast::<c_void>(),
                buf.len() as u64,
            )
        },
        SI_VRAM_OK
    );
    assert_eq!(buf, data);
    assert_eq!(
        unsafe { si_vram_page_info(e, clone, &mut out) },
        SI_VRAM_ERR_NOT_FOUND
    );
    assert_eq!(unsafe { si_vram_release_savepoint(e, sp) }, SI_VRAM_OK);

    // quota round-trip
    let mut quota = SiVramQuota::default();
    assert_eq!(unsafe { si_vram_get_quota(e, &mut quota) }, SI_VRAM_OK);
    assert_eq!(quota.hbm_bytes_limit, 0);
    assert_eq!(
        unsafe { si_vram_set_quota(e, ptr::null()) },
        SI_VRAM_ERR_INVALID_ARGUMENT
    );

    // store flush/checkpoint on ephemeral store
    assert_eq!(unsafe { si_vram_flush_store(e) }, SI_VRAM_OK);
    assert_eq!(unsafe { si_vram_checkpoint_store(e) }, SI_VRAM_OK);

    // stats + drop + leak check
    let mut stats = SiVramStats::default();
    assert_eq!(unsafe { si_vram_stats(e, &mut stats) }, SI_VRAM_OK);
    assert_eq!(stats.pages, 1);
    assert!(stats.promote_calls >= 2);
    assert_eq!(unsafe { si_vram_drop_page(e, id) }, SI_VRAM_OK);
    assert_eq!(unsafe { si_vram_stats(e, &mut stats) }, SI_VRAM_OK);
    assert_eq!(stats.pages, 0);
    assert_eq!(stats.store_pages, 0);
    unsafe {
        assert_eq!((*h.backend).live_slots(MemoryTier::Hbm), 0);
        assert_eq!((*h.backend).live_slots(MemoryTier::HostRam), 0);
    }
    assert_eq!(
        unsafe { si_vram_promote_page(e, 999, 7, &mut info) },
        SI_VRAM_ERR_INVALID_ARGUMENT
    );
}

#[test]
fn c_abi_catalog_and_pte_table() {
    let h = Harness::new();
    let e = h.engine;

    let mut desc = SiVramObjectDesc {
        object_class: ObjectClass::RuntimeState.as_u16(),
        session_id: 5,
        layer: 6,
        policy: (1 << 2) | (1 << 4), // PAGE_LRU | ULA_CACHE_LINKED
        mapping_kind: 2,             // PageTable
        alignment: 256,
        logical_bytes: PAGE as u64,
        ulacache_group: 7,
        tier_mask: 0b011,
        ..Default::default()
    };
    desc.hbm = SiVramTierPlacement {
        tier: SI_VRAM_TIER_HBM,
        present: 1,
        slot: 2,
        offset: 0,
        bytes: PAGE as u64,
        ..Default::default()
    };
    desc.host_ram = SiVramTierPlacement {
        tier: SI_VRAM_TIER_HOST_RAM,
        present: 1,
        slot: 4,
        offset: 0,
        bytes: PAGE as u64,
        ..Default::default()
    };
    let mut obj_id = 0u64;
    assert_eq!(
        unsafe { si_vram_register_object(e, &desc, &mut obj_id) },
        SI_VRAM_OK
    );
    assert_ne!(obj_id, 0);
    let mut looked = SiVramObjectDesc::default();
    assert_eq!(
        unsafe { si_vram_lookup_object(e, obj_id, &mut looked) },
        SI_VRAM_OK
    );
    assert_eq!(looked.session_id, 5);
    assert_eq!(looked.layer, 6);
    assert_eq!(looked.ulacache_group, 7);
    let mut found = 0u32;
    let mut found_id = 0u64;
    assert_eq!(
        unsafe { si_vram_find_object(e, desc.object_class, 5, 6, &mut found_id, &mut found) },
        SI_VRAM_OK
    );
    assert_eq!(found, 1);
    assert_eq!(found_id, obj_id);
    assert_eq!(
        unsafe { si_vram_find_object(e, desc.object_class, 9, 9, &mut found_id, &mut found) },
        SI_VRAM_OK
    );
    assert_eq!(found, 0);

    // incoherent descriptor is rejected with INVALID_ARGUMENT
    let mut bad = desc;
    bad.mapping_kind = 0;
    let mut bad_id = 0u64;
    assert_eq!(
        unsafe { si_vram_register_object(e, &bad, &mut bad_id) },
        SI_VRAM_ERR_INVALID_ARGUMENT
    );
    let mut cat = SiVramCatalogStats::default();
    assert_eq!(unsafe { si_vram_catalog_stats(e, &mut cat) }, SI_VRAM_OK);
    assert_eq!(cat.objects, 1);
    assert_eq!(cat.failed_registrations, 1);
    assert_eq!(cat.hbm_bytes, PAGE as u64);
    assert_eq!(cat.host_ram_bytes, PAGE as u64);
    assert_eq!(unsafe { si_vram_plan_residency(e) }, SI_VRAM_OK);
    assert_eq!(unsafe { si_vram_remove_object(e, obj_id) }, SI_VRAM_OK);
    assert_eq!(
        unsafe { si_vram_remove_object(e, obj_id) },
        SI_VRAM_ERR_NOT_FOUND
    );

    // PTE table C ABI
    let mut tbl: *mut SiVramPteTable = ptr::null_mut();
    assert_eq!(unsafe { si_vram_pte_table_create(4, &mut tbl) }, SI_VRAM_OK);
    assert_eq!(unsafe { si_vram_pte_table_begin_update(tbl) }, SI_VRAM_OK);
    let pte = unsafe { si_vram_make_pte(3, 9, PageKind::Kv.as_u32(), PTE_VALID | PTE_DIRTY) };
    assert_eq!(
        unsafe { si_vram_pte_table_set_pte(tbl, 0, &pte) },
        SI_VRAM_OK
    );
    assert_eq!(
        unsafe { si_vram_pte_table_set_pte(tbl, 9, &pte) },
        SI_VRAM_ERR_INVALID_ARGUMENT
    );
    assert_eq!(unsafe { si_vram_pte_table_publish(tbl) }, SI_VRAM_OK);
    let mut gen_val = 0u32;
    assert_eq!(
        unsafe { si_vram_pte_table_commit_generation(tbl, 0, &mut gen_val) },
        SI_VRAM_ERR_NOT_READY
    );
    assert_eq!(
        unsafe { si_vram_pte_table_commit_generation(tbl, 1, &mut gen_val) },
        SI_VRAM_OK
    );
    assert_eq!(gen_val, 1);
    let mut active_gen = 0u32;
    assert_eq!(
        unsafe { si_vram_pte_table_active_generation(tbl, &mut active_gen) },
        SI_VRAM_OK
    );
    assert_eq!(active_gen, 1);
    let mut buf_idx = 0u32;
    assert_eq!(
        unsafe { si_vram_pte_table_active_buffer_index(tbl, &mut buf_idx) },
        SI_VRAM_OK
    );
    assert_eq!(buf_idx, 1);
    let mut pte_ptr: *const nexusdb::vram_engine::Pte = ptr::null();
    let mut pte_len = 0u32;
    assert_eq!(
        unsafe { si_vram_pte_table_active_table(tbl, &mut pte_ptr, &mut pte_len) },
        SI_VRAM_OK
    );
    assert_eq!(pte_len, 4);
    let table = unsafe { std::slice::from_raw_parts(pte_ptr, pte_len as usize) };
    assert_eq!(table[0].phys_page, 3);
    assert_eq!(table[0].generation, 9);

    let gens = [0u32, 0, 0, 9];
    assert_eq!(
        unsafe {
            si_vram_device_lookup(
                pte_ptr,
                4,
                0,
                gens.as_ptr(),
                gens.len() as u32,
                PageKind::Kv.as_u32(),
                1,
            )
        },
        3
    );
    let stale = [0u32, 0, 0, 10];
    assert_eq!(
        unsafe {
            si_vram_device_lookup(
                pte_ptr,
                4,
                0,
                stale.as_ptr(),
                stale.len() as u32,
                PageKind::Kv.as_u32(),
                1,
            )
        },
        INVALID_PAGE
    );
    let mut dev_ptr: *const nexusdb::vram_engine::Pte = ptr::null();
    let mut dev_len = 0u32;
    assert_eq!(
        unsafe { si_vram_pte_table_device_buffer(tbl, 0, &mut dev_ptr, &mut dev_len) },
        SI_VRAM_OK
    );
    assert_eq!(dev_len, 4);
    assert_eq!(
        unsafe { si_vram_pte_table_device_buffer(tbl, 2, &mut dev_ptr, &mut dev_len) },
        SI_VRAM_ERR_INVALID_ARGUMENT
    );
    let mut pstats = SiVramPteTableStats::default();
    assert_eq!(
        unsafe { si_vram_pte_table_stats(tbl, &mut pstats) },
        SI_VRAM_OK
    );
    assert_eq!(pstats.commit_count, 1);
    assert_eq!(pstats.rejected_commit_fence_pending, 1);
    assert_eq!(unsafe { si_vram_pte_table_destroy(tbl) }, SI_VRAM_OK);
    assert_eq!(
        unsafe { si_vram_pte_table_destroy(ptr::null_mut()) },
        SI_VRAM_ERR_INVALID_ARGUMENT
    );

    // last_error is cleared after successful calls
    let mut info = SiVramPageInfo::default();
    let k = key(1, 1, PageKind::Kv, 0);
    assert_eq!(
        unsafe { si_vram_ensure_page(e, &k, PAGE as u64, &mut info) },
        SI_VRAM_OK
    );
    assert_eq!(h.last_error(), "");
}
