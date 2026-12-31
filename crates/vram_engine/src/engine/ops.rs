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
        retiring: page.fence_retiring,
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

/// A page may be mutated only when it has no op in flight, no active lease or
/// pending fence-bound retirement, and is neither pinned nor marked in-use.
pub(super) fn ensure_mutable(page: &Page) -> Result<(), VramError> {
    if page.pending {
        return Err(VramError::Busy);
    }
    if page.lease_count > 0 || page.fence_retiring {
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

/// Best-effort release after the page no longer references the slot.  A
/// backend failure is never swallowed silently: the slot moves to the orphan
/// queue, `failed_ops` is bumped and `poll()` retries the deallocation.
pub(super) fn release_slot(inner: &mut Inner, tier: MemoryTier, slot: u32) {
    let backend = inner.backend();
    if let Err(err) = backend.deallocate(tier, slot) {
        inner.stats.failed_ops += 1;
        inner.orphan_slots.push((tier, slot));
        inner.last_poll_error = Some(format!("deallocate {tier} slot {slot} failed: {err}"));
    }
}

/// Best-effort Store page release after the page stops referencing it.
/// On failure the page moves to the orphan queue and is retried by `poll()` /
/// engine destruction.
pub(super) fn release_store_page(inner: &mut Inner, page: PageId) {
    if let Some(store) = inner.store.as_ref()
        && let Err(err) = store.free(page)
    {
        inner.stats.failed_ops += 1;
        inner.orphan_store_pages.push(page);
        inner.last_poll_error = Some(format!("store free page {} failed: {err}", page.index()));
    }
}

pub(super) fn drop_locked(inner: &mut Inner, page_id: u64) -> Result<(), VramError> {
    let Some(page) = inner.pages.get(&page_id) else {
        return Err(VramError::NotFound);
    };
    ensure_mutable(page)?;
    let key = page.key;
    let bytes = page.bytes;
    let (hbm, ram, store) = (page.hbm, page.ram, page.store);
    // Fallible Store free happens before any destructive metadata change.
    if let Some(s) = store
        && let Some(store_tier) = inner.store.as_ref()
    {
        store_tier.free(s.page)?;
    }
    inner.pages.remove(&page_id);
    if inner.key_index.get(&key) == Some(&page_id) {
        inner.key_index.remove(&key);
    }
    if store.is_some() {
        inner.usage.store = inner.usage.store.saturating_sub(bytes);
    }
    if let Some(c) = hbm {
        inner.usage.hbm = inner.usage.hbm.saturating_sub(bytes);
        inner.stats.hbm_generation_bumps += 1;
        release_slot(inner, MemoryTier::Hbm, c.slot);
    }
    if let Some(c) = ram {
        inner.usage.ram = inner.usage.ram.saturating_sub(bytes);
        release_slot(inner, MemoryTier::HostRam, c.slot);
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
    let (old_ram, old_hbm, old_store) = {
        let page = inner.pages.get(&page_id).ok_or(VramError::NotFound)?;
        ensure_mutable(page)?;
        check_expected_generation(page, expected_generation)?;
        (page.ram, page.hbm, page.store)
    };
    let freed_ram = if old_ram.is_some() { bytes } else { 0 };
    check_tier_quota(inner, MemoryTier::HostRam, freed_ram, bytes)?;
    let backend = inner.backend();
    let new_slot = backend.allocate(MemoryTier::HostRam, bytes)?;
    if let Err(err) = backend.write_slot(MemoryTier::HostRam, new_slot, data) {
        release_slot(inner, MemoryTier::HostRam, new_slot);
        return Err(err);
    }
    // Fail closed before touching metadata if the stale Store page cannot be
    // freed.
    if let Some(s) = old_store
        && let Some(store) = inner.store.as_ref()
        && let Err(err) = store.free(s.page)
    {
        release_slot(inner, MemoryTier::HostRam, new_slot);
        return Err(err);
    }
    // Commit new metadata and exact accounting.
    if old_ram.is_some() {
        inner.usage.ram = inner.usage.ram.saturating_sub(bytes);
    } else {
        inner.usage.ram += bytes;
    }
    if old_hbm.is_some() {
        inner.usage.hbm = inner.usage.hbm.saturating_sub(bytes);
        inner.stats.hbm_generation_bumps += 1;
    }
    if old_store.is_some() {
        inner.usage.store = inner.usage.store.saturating_sub(bytes);
    }
    let info = {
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
        page_info(page)
    };
    if let Some(c) = old_ram {
        release_slot(inner, MemoryTier::HostRam, c.slot);
    }
    if let Some(c) = old_hbm {
        release_slot(inner, MemoryTier::Hbm, c.slot);
    }
    Ok(info)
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
    let (bytes, other_tier, other_slot, store_dirty_needed) = {
        let page = inner.pages.get(&page_id).ok_or(VramError::NotFound)?;
        ensure_mutable(page)?;
        check_expected_generation(page, expected_generation)?;
        match tier {
            MemoryTier::Hbm => {
                page.hbm
                    .ok_or_else(|| VramError::InvalidState("page not resident in hbm".into()))?;
                (
                    page.bytes,
                    MemoryTier::HostRam,
                    page.ram.map(|c| c.slot),
                    page.store.is_some(),
                )
            }
            MemoryTier::HostRam => {
                page.ram.ok_or_else(|| {
                    VramError::InvalidState("page not resident in host_ram".into())
                })?;
                (
                    page.bytes,
                    MemoryTier::Hbm,
                    page.hbm.map(|c| c.slot),
                    page.store.is_some(),
                )
            }
            MemoryTier::Store => unreachable!(),
        }
    };
    let info = {
        let page = inner.pages.get_mut(&page_id).expect("checked");
        match tier {
            MemoryTier::Hbm => {
                if let Some(c) = page.hbm.as_mut() {
                    c.dirty = true;
                }
                if other_slot.is_some() {
                    page.ram = None;
                }
            }
            MemoryTier::HostRam => {
                if let Some(c) = page.ram.as_mut() {
                    c.dirty = true;
                }
                if other_slot.is_some() {
                    page.hbm = None;
                    page.hbm_copy_gen = page.hbm_copy_gen.wrapping_add(1).max(1);
                    inner.stats.hbm_generation_bumps += 1;
                }
            }
            MemoryTier::Store => unreachable!(),
        }
        if store_dirty_needed && let Some(s) = page.store.as_mut() {
            s.dirty = true;
        }
        bump_generation(page, &mut inner.stats);
        page.recompute_state();
        page_info(page)
    };
    if let Some(slot) = other_slot {
        if other_tier == MemoryTier::HostRam {
            inner.usage.ram = inner.usage.ram.saturating_sub(bytes);
        } else {
            inner.usage.hbm = inner.usage.hbm.saturating_sub(bytes);
        }
        release_slot(inner, other_tier, slot);
    }
    Ok(info)
}

pub(super) fn release_lease_locked(
    inner: &mut Inner,
    page_id: u64,
    generation: u32,
    compute_fence: Option<FenceId>,
) -> Result<(), VramError> {
    let result = (|| {
        let mut retire_fence = None;
        {
            let page = inner.pages.get_mut(&page_id).ok_or(VramError::NotFound)?;
            if page.generation != generation {
                return Err(VramError::StaleGeneration {
                    expected: generation,
                    actual: page.generation,
                });
            }
            if page.lease_count == 0 {
                return Err(VramError::InvalidState("no active lease".into()));
            }
            if compute_fence.is_some() && page.fence_retiring {
                return Err(VramError::Busy);
            }
            if compute_fence == Some(0) {
                return Err(VramError::InvalidArgument(
                    "compute fence token must be non-zero".into(),
                ));
            }
            page.lease_count -= 1;
            if let Some(fence) = compute_fence
                && page.hbm.is_some()
            {
                // Keep the page protected (InUse via fence_retiring) until
                // poll() observes the fence ready; the HBM copy must not be
                // mutated/released while compute may still read it.
                page.fence_retiring = true;
                retire_fence = Some(fence);
            }
            page.recompute_state();
        }
        if let Some(fence) = retire_fence {
            inner.pending_retires.push(PendingRetire {
                page_id,
                generation,
                fence,
            });
        }
        Ok(())
    })();
    if result.is_err() {
        inner.stats.failed_ops += 1;
    }
    result
}
