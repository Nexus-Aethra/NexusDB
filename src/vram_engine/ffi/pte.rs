use super::*;

// ---------------------------------------------------------------------------
// Double-buffered PTE table
// ---------------------------------------------------------------------------

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_create(
    num_logical_pages: u32,
    out_table: *mut *mut SiVramPteTable,
) -> i32 {
    if out_table.is_null() {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    }
    let handle = Box::new(SiVramPteTable {
        inner: Mutex::new(DoubleBufferedPteTable::new(num_logical_pages)),
    });
    unsafe { *out_table = Box::into_raw(handle) };
    SI_VRAM_OK
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_destroy(table: *mut SiVramPteTable) -> i32 {
    if table.is_null() {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    }
    unsafe { drop(Box::from_raw(table)) };
    SI_VRAM_OK
}

unsafe fn pte_table_ref<'a>(table: *mut SiVramPteTable) -> Result<&'a SiVramPteTable, i32> {
    if table.is_null() {
        return Err(SI_VRAM_ERR_INVALID_ARGUMENT);
    }
    Ok(unsafe { &*table })
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_begin_update(table: *mut SiVramPteTable) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let mut g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    match g.begin_update() {
        Ok(()) => SI_VRAM_OK,
        Err(err) => status_from_error(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_set_pte(
    table: *mut SiVramPteTable,
    logical_page: u32,
    pte: *const Pte,
) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    if pte.is_null() {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    }
    let p = unsafe { *pte };
    let mut g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    match g.set_pte(logical_page, p) {
        Ok(()) => SI_VRAM_OK,
        Err(err) => status_from_error(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_clear_pte(
    table: *mut SiVramPteTable,
    logical_page: u32,
) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let mut g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    match g.clear_pte(logical_page) {
        Ok(()) => SI_VRAM_OK,
        Err(err) => status_from_error(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_publish(table: *mut SiVramPteTable) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let mut g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    match g.publish() {
        Ok(()) => SI_VRAM_OK,
        Err(err) => status_from_error(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_commit_generation(
    table: *mut SiVramPteTable,
    compute_fence_ready: u32,
    out_generation: *mut u32,
) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let mut g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    match g.commit_generation(compute_fence_ready != 0) {
        Ok(gen_value) => {
            if !out_generation.is_null() {
                unsafe { *out_generation = gen_value };
            }
            SI_VRAM_OK
        }
        Err(err) => status_from_error(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_cancel_update(table: *mut SiVramPteTable) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let mut g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    match g.cancel_update() {
        Ok(()) => SI_VRAM_OK,
        Err(err) => status_from_error(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_active_generation(
    table: *mut SiVramPteTable,
    out_generation: *mut u32,
) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    if !out_generation.is_null() {
        unsafe { *out_generation = g.active_generation() };
    }
    SI_VRAM_OK
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_active_buffer_index(
    table: *mut SiVramPteTable,
    out_index: *mut u32,
) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    if !out_index.is_null() {
        unsafe { *out_index = g.active_buffer_index() as u32 };
    }
    SI_VRAM_OK
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_active_table(
    table: *mut SiVramPteTable,
    out_pte_table: *mut *const Pte,
    out_len: *mut u32,
) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    if !out_pte_table.is_null() {
        unsafe { *out_pte_table = g.active_table().as_ptr() };
    }
    if !out_len.is_null() {
        unsafe { *out_len = g.num_logical_pages() };
    }
    SI_VRAM_OK
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_device_buffer(
    table: *mut SiVramPteTable,
    buffer_index: u32,
    out_pte_table: *mut *const Pte,
    out_len: *mut u32,
) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    match g.device_buffer(buffer_index as usize) {
        Ok(buf) => {
            if !out_pte_table.is_null() {
                unsafe { *out_pte_table = buf.as_ptr() };
            }
            if !out_len.is_null() {
                unsafe { *out_len = buf.len() as u32 };
            }
            SI_VRAM_OK
        }
        Err(err) => status_from_error(&err),
    }
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_pte_table_stats(
    table: *mut SiVramPteTable,
    out_stats: *mut SiVramPteTableStats,
) -> i32 {
    let Ok(t) = (unsafe { pte_table_ref(table) }) else {
        return SI_VRAM_ERR_INVALID_ARGUMENT;
    };
    let g = t.inner.lock().unwrap_or_else(|p| p.into_inner());
    if !out_stats.is_null() {
        unsafe { *out_stats = pte_stats_to_c(&g.stats()) };
    }
    SI_VRAM_OK
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_device_lookup(
    table: *const Pte,
    num_logical_pages: u32,
    logical_page: u32,
    page_generations: *const u32,
    num_phys_pages: u32,
    expected_kind: u32,
    check_kind: u32,
) -> u32 {
    if table.is_null() || num_logical_pages == 0 {
        return crate::vram_engine::types::INVALID_PAGE;
    }
    let tbl = unsafe { std::slice::from_raw_parts(table, num_logical_pages as usize) };
    let gens: &[u32] = if page_generations.is_null() {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(page_generations, num_phys_pages as usize) }
    };
    let expected = (check_kind != 0).then_some(expected_kind);
    device_lookup(
        tbl,
        num_logical_pages,
        logical_page,
        gens,
        num_phys_pages,
        expected,
    )
}

#[unsafe(no_mangle)]
/// # Safety
/// The caller must pass valid non-null pointers and a live handle owned by this engine
/// (see `include/nexusdb_vram_engine.h`); handles must not be used after destroy.
pub unsafe extern "C" fn si_vram_make_pte(
    phys_page: u32,
    generation: u32,
    kind: u32,
    flags: u32,
) -> Pte {
    crate::vram_engine::pte::make_pte(phys_page, generation, kind, flags)
}
