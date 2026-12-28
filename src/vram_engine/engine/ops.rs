use super::*;

pub(super) fn page_info(page: &Page) -> TierPageInfo {
    let (tier, dirty) = if let Some(c) = page.hbm {
        (MemoryTier::Hbm, c.dirty)
    } else if let Some(c) = page.ram {
        (MemoryTier::HostRam, c.dirty)
    } else if let Some(s) = page.store {
        (MemoryTier::Store, s.dirty)
    } else {
        (MemoryTier::Store, false)
    };
    TierPageInfo {
        key: page.key,
        page_id: page.id,
        tier,
        resident: page.has_copy(),
        generation: page.generation,
        hbm_generation: page.hbm.map_or(0, |c| c.generation),
        hbm_phys: page.hbm.map_or(INVALID_PAGE, |c| c.slot),
        dirty,
        pinned: page.pinned,
        leased: page.lease_count > 0,
        bytes: page.bytes,
        host_ram_ptr: 0,
    }
}

pub(super) fn bump_generation(page: &mut Page, stats: &mut TierStoreStats) {
    page.generation = page.generation.wrapping_add(1);
    if page.generation == 0 {
        page.generation = 1;
    }
    stats.page_generation_bumps += 1;
}

pub(super) fn check_tier_quota(
    inner: &Inner,
    tier: MemoryTier,
    freed: usize,
    extra: usize,
) -> Result<(), VramError> {
    let (used, limit) = match tier {
        MemoryTier::Hbm => (inner.usage.hbm, inner.quota.hbm_bytes_limit),
        MemoryTier::HostRam => (inner.usage.ram, inner.quota.host_ram_bytes_limit),
        MemoryTier::Store => (inner.usage.store, inner.quota.store_bytes_limit),
    };
    if limit > 0 && used.saturating_sub(freed) + extra > limit {
        return Err(VramError::QuotaExceeded {
            tier: Some(tier),
            used,
            requested: extra,
            limit,
        });
    }
    Ok(())
}

pub(super) fn check_staging_quota(inner: &Inner, extra: usize) -> Result<(), VramError> {
    let limit = inner.quota.pinned_staging_bytes;
    let used = inner.usage.staging;
    if limit > 0 && used + extra > limit {
        return Err(VramError::QuotaExceeded {
            tier: None,
            used,
            requested: extra,
            limit,
        });
    }
    Ok(())
}

pub(super) fn ensure_mutable(page: &Page) -> Result<(), VramError> {
    if page.pending {
        return Err(VramError::Busy);
    }
    if page.lease_count > 0 {
        return Err(VramError::LeaseConflict);
    }
    if page.pinned || page.in_use {
        return Err(VramError::Protected);
    }
    Ok(())
}

pub(super) fn check_expected_generation(
    page: &Page,
    expected: Option<u32>,
) -> Result<(), VramError> {
    if let Some(expected) = expected
        && expected != page.generation
    {
        return Err(VramError::StaleGeneration {
            expected,
            actual: page.generation,
        });
    }
    Ok(())
}

pub(super) fn drop_locked(inner: &mut Inner, page_id: u64) -> Result<(), VramError> {
    let Some(page) = inner.pages.get(&page_id) else {
        return Err(VramError::NotFound);
    };
    ensure_mutable(page)?;
    let key = page.key;
    let bytes = page.bytes;
    let (hbm, ram, store) = (page.hbm, page.ram, page.store);
    let backend = inner.backend();
    if let Some(c) = hbm {
        let _ = backend.deallocate(MemoryTier::Hbm, c.slot);
        inner.usage.hbm -= bytes;
        inner.stats.hbm_generation_bumps += 1;
    }
    if let Some(c) = ram {
        let _ = backend.deallocate(MemoryTier::HostRam, c.slot);
        inner.usage.ram -= bytes;
    }
    if let Some(s) = store {
        if let Some(store) = inner.store.as_ref() {
            store.free(s.page)?;
        }
        inner.usage.store -= bytes;
    }
    inner.pages.remove(&page_id);
    if inner.key_index.get(&key) == Some(&page_id) {
        inner.key_index.remove(&key);
    }
    Ok(())
}

pub(super) fn write_locked(
    inner: &mut Inner,
    page_id: u64,
    expected_generation: Option<u32>,
    data: &[u8],
) -> Result<TierPageInfo, VramError> {
    let bytes = inner.page_bytes;
    if data.len() != bytes {
        return Err(VramError::InvalidArgument(format!(
            "write length {} != page bytes {bytes}",
            data.len()
        )));
    }
    {
        let page = inner.pages.get(&page_id).ok_or(VramError::NotFound)?;
        ensure_mutable(page)?;
        check_expected_generation(page, expected_generation)?;
    }
    let (old_ram, old_hbm, old_store) = {
        let page = inner.pages.get(&page_id).expect("checked");
        (page.ram, page.hbm, page.store)
    };
    let freed_ram = if old_ram.is_some() { bytes } else { 0 };
    check_tier_quota(inner, MemoryTier::HostRam, freed_ram, bytes)?;
    let backend = inner.backend();
    let new_slot = backend.allocate(MemoryTier::HostRam, bytes)?;
    inner.usage.ram += bytes;
    if let Err(err) = backend.write_slot(MemoryTier::HostRam, new_slot, data) {
        let _ = backend.deallocate(MemoryTier::HostRam, new_slot);
        inner.usage.ram -= bytes;
        return Err(err);
    }
    if let Some(c) = old_ram {
        let _ = backend.deallocate(MemoryTier::HostRam, c.slot);
        inner.usage.ram -= bytes;
    }
    if let Some(c) = old_hbm {
        let _ = backend.deallocate(MemoryTier::Hbm, c.slot);
        inner.usage.hbm -= bytes;
        inner.stats.hbm_generation_bumps += 1;
    }
    if let Some(s) = old_store {
        if let Some(store) = inner.store.as_ref() {
            store.free(s.page)?;
        }
        inner.usage.store -= bytes;
    }
    let page = inner.pages.get_mut(&page_id).expect("checked");
    page.ram_copy_gen = page.ram_copy_gen.wrapping_add(1).max(1);
    let copy_gen = page.ram_copy_gen;
    page.ram = Some(MemCopy {
        slot: new_slot,
        generation: copy_gen,
        dirty: true,
    });
    page.hbm = None;
    page.store = None;
    page.pending = false;
    bump_generation(page, &mut inner.stats);
    page.recompute_state();
    Ok(page_info(page))
}

pub(super) fn read_locked(
    inner: &Inner,
    page_id: u64,
    expected_generation: Option<u32>,
    dst: &mut [u8],
) -> Result<(), VramError> {
    let page = inner.pages.get(&page_id).ok_or(VramError::NotFound)?;
    check_expected_generation(page, expected_generation)?;
    if dst.len() != page.bytes {
        return Err(VramError::InvalidArgument(format!(
            "read length {} != page bytes {}",
            dst.len(),
            page.bytes
        )));
    }
    let backend = inner.backend();
    if let Some(c) = page.hbm {
        return backend.read_slot(MemoryTier::Hbm, c.slot, dst);
    }
    if let Some(c) = page.ram {
        return backend.read_slot(MemoryTier::HostRam, c.slot, dst);
    }
    if let Some(s) = page.store {
        let store = inner.store.as_ref().ok_or(VramError::Unsupported)?;
        return store.read(s.page, dst);
    }
    Err(VramError::Unmapped)
}

pub(super) fn mark_dirty_locked(
    inner: &mut Inner,
    page_id: u64,
    tier: MemoryTier,
    expected_generation: Option<u32>,
) -> Result<TierPageInfo, VramError> {
    if tier == MemoryTier::Store {
        return Err(VramError::InvalidArgument(
            "mark_dirty applies to HBM/HostRam copies only".into(),
        ));
    }
    let (bytes, target, other, store_dirty_needed) = {
        let page = inner.pages.get(&page_id).ok_or(VramError::NotFound)?;
        ensure_mutable(page)?;
        check_expected_generation(page, expected_generation)?;
        match tier {
            MemoryTier::Hbm => {
                let target = page
                    .hbm
                    .ok_or_else(|| VramError::InvalidState("page not resident in hbm".into()))?;
                (page.bytes, target, page.ram, page.store.is_some())
            }
            MemoryTier::HostRam => {
                let target = page.ram.ok_or_else(|| {
                    VramError::InvalidState("page not resident in host_ram".into())
                })?;
                (page.bytes, target, page.hbm, page.store.is_some())
            }
            MemoryTier::Store => unreachable!(),
        }
    };
    let backend = inner.backend();
    if let Some(c) = other {
        if tier == MemoryTier::Hbm {
            let _ = backend.deallocate(MemoryTier::HostRam, c.slot);
            inner.usage.ram -= bytes;
            if let Some(page) = inner.pages.get_mut(&page_id) {
                page.ram = None;
            }
        } else {
            let _ = backend.deallocate(MemoryTier::Hbm, c.slot);
            inner.usage.hbm -= bytes;
            if let Some(page) = inner.pages.get_mut(&page_id) {
                page.hbm = None;
                page.hbm_copy_gen = page.hbm_copy_gen.wrapping_add(1).max(1);
            }
            inner.stats.hbm_generation_bumps += 1;
        }
    }
    let page = inner.pages.get_mut(&page_id).expect("checked");
    let copy = match tier {
        MemoryTier::Hbm => page.hbm.as_mut(),
        MemoryTier::HostRam => page.ram.as_mut(),
        MemoryTier::Store => None,
    }
    .expect("copy checked present");
    copy.dirty = true;
    let _ = target;
    if store_dirty_needed && let Some(s) = page.store.as_mut() {
        s.dirty = true;
    }
    bump_generation(page, &mut inner.stats);
    page.recompute_state();
    Ok(page_info(page))
}
