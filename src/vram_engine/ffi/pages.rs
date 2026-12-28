use super::*;

// ---------------------------------------------------------------------------
// Engine lifecycle
// ---------------------------------------------------------------------------

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_engine_create(
    config: *const SiVramConfig,
    out_engine: *mut *mut SiVramEngine,
) -> i32 {
    if config.is_null() || out_engine.is_null() {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    }
    let cfg = unsafe { &*config };
    let Some(ops) = (unsafe { cfg.backend.as_ref() }).copied() else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    if ops.abi_version != SI_VRAM_BACKEND_ABI_VERSION {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    }
    if ops.allocate.is_none()
        || ops.deallocate.is_none()
        || ops.read_slot.is_none()
        || ops.write_slot.is_none()
        || ops.begin_copy.is_none()
        || ops.poll_fence.is_none()
    {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    }
    let quota = TierStoreQuota {
        hbm_bytes_limit: cfg.hbm_bytes_limit as usize,
        host_ram_bytes_limit: cfg.host_ram_bytes_limit as usize,
        store_bytes_limit: cfg.store_bytes_limit as usize,
        pinned_staging_bytes: cfg.pinned_staging_bytes as usize,
    };
    let mut engine_cfg = VramEngineConfig::new(cfg.page_bytes as usize).with_quota(quota);
    if cfg.store.enabled != 0 {
        let durability = match cfg.store.durability {
            0 => Durability::Ephemeral,
            1 => Durability::Relaxed,
            2 => Durability::Strict,
            _ => return SI_VRAM_ERR_INVALID_ARGUMENT,
        };
        let namespace = c_str_to_string(cfg.store.namespace).unwrap_or_else(|| "vram".to_string());
        let space = c_str_to_string(cfg.store.space).unwrap_or_else(|| "pages".to_string());
        let data_dir = c_str_to_string(cfg.store.data_dir).map(PathBuf::from);
        engine_cfg = engine_cfg.with_store(StoreTierConfig {
            data_dir,
            durability,
            capacity_pages: cfg.store.capacity_pages,
            namespace,
            space,
        });
    }
    let backend: Arc<dyn TierBackend> = Arc::new(CBridgeBackend { ops });
    let engine = match VramEngine::new(engine_cfg, backend) {
        Ok(e) => e,
        Err(err) => return status_from_error(&err),
    };
    let handle = Box::new(SiVramEngine {
        engine,
        last_error: Mutex::new(String::new()),
    });
    unsafe { *out_engine = Box::into_raw(handle) };
    SI_VRAM_OK
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_engine_destroy(engine: *mut SiVramEngine) -> i32 {
    if engine.is_null() {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    }
    unsafe { drop(Box::from_raw(engine)) };
    SI_VRAM_OK
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_engine_last_error(
    engine: *mut SiVramEngine,
    out_buf: *mut c_char,
    buf_len: usize,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    if out_buf.is_null() || buf_len == 0 {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    }
    let msg = e.last_error.lock().map(|g| g.clone()).unwrap_or_default();
    let bytes = msg.as_bytes();
    let n = bytes.len().min(buf_len - 1);
    unsafe {
        ptr::copy_nonoverlapping(bytes.as_ptr(), out_buf.cast::<u8>(), n);
        *out_buf.add(n) = 0;
    }
    SI_VRAM_OK
}

// ---------------------------------------------------------------------------
// Logical pages
// ---------------------------------------------------------------------------

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_ensure_page(
    engine: *mut SiVramEngine,
    key: *const SiVramPageKey,
    bytes: u64,
    out_info: *mut SiVramPageInfo,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    if key.is_null() {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "key is null");
    }
    let Ok(k) = key_from_c(unsafe { *key }) else {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "invalid page key/kind");
    };
    match e.engine.ensure_page(k, bytes as usize) {
        Ok(info) => {
            if let Err(rc) = unsafe { write_out(out_info, info_to_c(&info)) } {
                return e.fail_msg(rc, "out_info is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_lookup_page(
    engine: *mut SiVramEngine,
    key: *const SiVramPageKey,
    out_info: *mut SiVramPageInfo,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    if key.is_null() || out_info.is_null() {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "null argument");
    }
    let Ok(k) = key_from_c(unsafe { *key }) else {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "invalid page key/kind");
    };
    match e.engine.lookup_page(&k) {
        Ok(info) => {
            if let Err(rc) = unsafe { write_out(out_info, info_to_c(&info)) } {
                return e.fail_msg(rc, "out_info is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_page_info(
    engine: *mut SiVramEngine,
    page_id: u64,
    out_info: *mut SiVramPageInfo,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.page_info(page_id) {
        Ok(info) => {
            if let Err(rc) = unsafe { write_out(out_info, info_to_c(&info)) } {
                return e.fail_msg(rc, "out_info is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_drop_page(engine: *mut SiVramEngine, page_id: u64) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.drop_page(page_id) {
        Ok(()) => {
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_write_page(
    engine: *mut SiVramEngine,
    page_id: u64,
    expected_generation: u32,
    has_expected_generation: u32,
    data: *const c_void,
    len: u64,
    out_info: *mut SiVramPageInfo,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    if data.is_null() {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "data is null");
    }
    let slice = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), len as usize) };
    let expected = (has_expected_generation != 0).then_some(expected_generation);
    match e.engine.write_page(page_id, expected, slice) {
        Ok(info) => {
            if let Err(rc) = unsafe { write_out(out_info, info_to_c(&info)) } {
                return e.fail_msg(rc, "out_info is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_read_page(
    engine: *mut SiVramEngine,
    page_id: u64,
    expected_generation: u32,
    has_expected_generation: u32,
    dst: *mut c_void,
    len: u64,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    if dst.is_null() {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "dst is null");
    }
    let slice = unsafe { std::slice::from_raw_parts_mut(dst.cast::<u8>(), len as usize) };
    let expected = (has_expected_generation != 0).then_some(expected_generation);
    match e.engine.read_page(page_id, expected, slice) {
        Ok(()) => {
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_mark_dirty(
    engine: *mut SiVramEngine,
    page_id: u64,
    tier: u32,
    expected_generation: u32,
    has_expected_generation: u32,
    out_info: *mut SiVramPageInfo,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let Ok(t) = tier_from_c(tier) else {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "invalid tier");
    };
    let expected = (has_expected_generation != 0).then_some(expected_generation);
    match e.engine.mark_dirty(page_id, t, expected) {
        Ok(info) => {
            if let Err(rc) = unsafe { write_out(out_info, info_to_c(&info)) } {
                return e.fail_msg(rc, "out_info is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_promote_page(
    engine: *mut SiVramEngine,
    page_id: u64,
    target_tier: u32,
    out_info: *mut SiVramPageInfo,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let Ok(t) = tier_from_c(target_tier) else {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "invalid target tier");
    };
    match e.engine.promote_page(page_id, t) {
        Ok(info) => {
            if let Err(rc) = unsafe { write_out(out_info, info_to_c(&info)) } {
                return e.fail_msg(rc, "out_info is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_demote_page(
    engine: *mut SiVramEngine,
    page_id: u64,
    from_tier: u32,
    out_info: *mut SiVramPageInfo,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let Ok(t) = tier_from_c(from_tier) else {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "invalid source tier");
    };
    match e.engine.demote_page(page_id, t) {
        Ok(info) => {
            if let Err(rc) = unsafe { write_out(out_info, info_to_c(&info)) } {
                return e.fail_msg(rc, "out_info is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_poll(engine: *mut SiVramEngine, out_completed: *mut u64) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let n = e.engine.poll() as u64;
    if !out_completed.is_null() {
        unsafe { *out_completed = n };
    }
    if let Some(msg) = e.engine.take_poll_error() {
        return e.fail_msg(SI_VRAM_ERR_BACKEND, &msg);
    }
    e.record_ok();
    SI_VRAM_OK
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_acquire_lease(
    engine: *mut SiVramEngine,
    page_id: u64,
    out_generation: *mut u32,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.acquire_lease(page_id) {
        Ok(gen_value) => {
            if let Err(rc) = unsafe { write_out(out_generation, gen_value) } {
                return e.fail_msg(rc, "out_generation is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_release_lease(
    engine: *mut SiVramEngine,
    page_id: u64,
    generation: u32,
    has_fence: u32,
    fence: u64,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let fence = (has_fence != 0).then_some(fence);
    match e.engine.release_lease(page_id, generation, fence) {
        Ok(()) => {
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_page_generation(
    engine: *mut SiVramEngine,
    page_id: u64,
    out_generation: *mut u32,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.page_generation(page_id) {
        Ok(gen_value) => {
            if let Err(rc) = unsafe { write_out(out_generation, gen_value) } {
                return e.fail_msg(rc, "out_generation is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pin_page(
    engine: *mut SiVramEngine,
    page_id: u64,
    out_info: *mut SiVramPageInfo,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.pin_page(page_id) {
        Ok(info) => {
            if let Err(rc) = unsafe { write_out(out_info, info_to_c(&info)) } {
                return e.fail_msg(rc, "out_info is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_unpin_page(
    engine: *mut SiVramEngine,
    page_id: u64,
    out_info: *mut SiVramPageInfo,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.unpin_page(page_id) {
        Ok(info) => {
            if let Err(rc) = unsafe { write_out(out_info, info_to_c(&info)) } {
                return e.fail_msg(rc, "out_info is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_set_in_use(
    engine: *mut SiVramEngine,
    page_id: u64,
    in_use: u32,
    out_info: *mut SiVramPageInfo,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.set_in_use(page_id, in_use != 0) {
        Ok(info) => {
            if let Err(rc) = unsafe { write_out(out_info, info_to_c(&info)) } {
                return e.fail_msg(rc, "out_info is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_create_savepoint(
    engine: *mut SiVramEngine,
    out_id: *mut u64,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.create_savepoint() {
        Ok(id) => {
            if let Err(rc) = unsafe { write_out(out_id, id) } {
                return e.fail_msg(rc, "out_id is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_rollback_to_savepoint(
    engine: *mut SiVramEngine,
    savepoint_id: u64,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.rollback_to_savepoint(savepoint_id) {
        Ok(()) => {
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_release_savepoint(
    engine: *mut SiVramEngine,
    savepoint_id: u64,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.release_savepoint(savepoint_id) {
        Ok(()) => {
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_cow_clone_page(
    engine: *mut SiVramEngine,
    page_id: u64,
    out_clone_page_id: *mut u64,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.cow_clone_page(page_id) {
        Ok(id) => {
            if let Err(rc) = unsafe { write_out(out_clone_page_id, id) } {
                return e.fail_msg(rc, "out_clone_page_id is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_get_quota(
    engine: *mut SiVramEngine,
    out_quota: *mut SiVramQuota,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let q = quota_to_c(&e.engine.quota());
    if let Err(rc) = unsafe { write_out(out_quota, q) } {
        return e.fail_msg(rc, "out_quota is null");
    }
    e.record_ok();
    SI_VRAM_OK
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_set_quota(
    engine: *mut SiVramEngine,
    quota: *const SiVramQuota,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    if quota.is_null() {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "quota is null");
    }
    let q = quota_from_c(unsafe { *quota });
    match e.engine.set_quota(q) {
        Ok(()) => {
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_stats(
    engine: *mut SiVramEngine,
    out_stats: *mut SiVramStats,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let s = stats_to_c(&e.engine.stats());
    if let Err(rc) = unsafe { write_out(out_stats, s) } {
        return e.fail_msg(rc, "out_stats is null");
    }
    e.record_ok();
    SI_VRAM_OK
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_ula_entry(
    engine: *mut SiVramEngine,
    page_id: u64,
    out_entry: *mut SiVramUlaEntry,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.ula_cache_entry(page_id) {
        Ok(entry) => {
            if let Err(rc) = unsafe { write_out(out_entry, ula_to_c(&entry)) } {
                return e.fail_msg(rc, "out_entry is null");
            }
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_flush_store(engine: *mut SiVramEngine) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.flush_store() {
        Ok(()) => {
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_checkpoint_store(engine: *mut SiVramEngine) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.checkpoint_store() {
        Ok(()) => {
            e.record_ok();
            SI_VRAM_OK
        }
        Err(err) => e.fail(&err),
    }
}
