use super::*;

// ---------------------------------------------------------------------------
// Residency catalog
// ---------------------------------------------------------------------------

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_register_object(
    engine: *mut SiVramEngine,
    desc: *const SiVramObjectDesc,
    out_object_id: *mut u64,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    if desc.is_null() {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "desc is null");
    }
    let Ok(d) = desc_from_c(unsafe { &*desc }) else {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "invalid descriptor enum");
    };
    match e.engine.register_object(d) {
        Ok(id) => {
            if let Err(rc) = unsafe { write_out(out_object_id, id) } {
                return e.fail_msg(rc, "out_object_id is null");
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
pub unsafe extern "C" fn si_vram_update_object(
    engine: *mut SiVramEngine,
    desc: *const SiVramObjectDesc,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    if desc.is_null() {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "desc is null");
    }
    let Ok(d) = desc_from_c(unsafe { &*desc }) else {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "invalid descriptor enum");
    };
    match e.engine.update_object(d) {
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
pub unsafe extern "C" fn si_vram_lookup_object(
    engine: *mut SiVramEngine,
    object_id: u64,
    out_desc: *mut SiVramObjectDesc,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.lookup_object(object_id) {
        Ok(d) => {
            if let Err(rc) = unsafe { write_out(out_desc, desc_to_c(&d)) } {
                return e.fail_msg(rc, "out_desc is null");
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
pub unsafe extern "C" fn si_vram_find_object(
    engine: *mut SiVramEngine,
    object_class: u16,
    session_id: u32,
    layer: u32,
    out_object_id: *mut u64,
    out_found: *mut u32,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let Some(class) = ObjectClass::from_u16(object_class) else {
        return e.fail_msg(SI_VRAM_ERR_INVALID_ARGUMENT, "invalid object class");
    };
    match e.engine.find_object(class, session_id, layer) {
        Some(id) => {
            if let Err(rc) = unsafe { write_out(out_object_id, id) } {
                return e.fail_msg(rc, "out_object_id is null");
            }
            if !out_found.is_null() {
                unsafe { *out_found = 1 };
            }
            e.record_ok();
            SI_VRAM_OK
        }
        None => {
            if !out_found.is_null() {
                unsafe { *out_found = 0 };
            }
            e.record_ok();
            SI_VRAM_OK
        }
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_remove_object(engine: *mut SiVramEngine, object_id: u64) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.remove_object(object_id) {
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
pub unsafe extern "C" fn si_vram_plan_residency(engine: *mut SiVramEngine) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    match e.engine.plan_residency() {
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
pub unsafe extern "C" fn si_vram_catalog_stats(
    engine: *mut SiVramEngine,
    out_stats: *mut SiVramCatalogStats,
) -> i32 {
    let Ok(e) = (unsafe { engine_ref(engine) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let s = stats_catalog_to_c(&e.engine.catalog_stats());
    if let Err(rc) = unsafe { write_out(out_stats, s) } {
        return e.fail_msg(rc, "out_stats is null");
    }
    e.record_ok();
    SI_VRAM_OK
}
