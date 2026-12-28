use super::ops::*;
use super::*;

pub(super) fn snapshot_page(inner: &Inner, page: &Page) -> Result<PageSnapshot, VramError> {
    let backend = inner.backend();
    let bytes = page.bytes;
    let hbm = match page.hbm {
        Some(c) => {
            let mut data = vec![0u8; bytes];
            backend.read_slot(MemoryTier::Hbm, c.slot, &mut data)?;
            Some(MemSnapshot {
                dirty: c.dirty,
                data,
            })
        }
        None => None,
    };
    let ram = match page.ram {
        Some(c) => {
            let mut data = vec![0u8; bytes];
            backend.read_slot(MemoryTier::HostRam, c.slot, &mut data)?;
            Some(MemSnapshot {
                dirty: c.dirty,
                data,
            })
        }
        None => None,
    };
    let store = match page.store {
        Some(s) => {
            let mut data = vec![0u8; bytes];
            let store_ref = inner.store.as_ref().ok_or(VramError::Unsupported)?;
            store_ref.read(s.page, &mut data)?;
            Some(StoreSnapshot {
                dirty: s.dirty,
                data,
            })
        }
        None => None,
    };
    Ok(PageSnapshot {
        id: page.id,
        key: page.key,
        bytes,
        generation: page.generation,
        hbm_copy_gen: page.hbm_copy_gen,
        ram_copy_gen: page.ram_copy_gen,
        hbm,
        ram,
        store,
    })
}

pub(super) fn create_savepoint_locked(inner: &mut Inner) -> Result<u64, VramError> {
    if inner.pages.values().any(|p| p.pending) {
        return Err(VramError::Busy);
    }
    let mut pages = BTreeMap::new();
    for page in inner.pages.values() {
        pages.insert(page.id, snapshot_page(inner, page)?);
    }
    let id = inner.next_savepoint_id;
    inner.next_savepoint_id = inner.next_savepoint_id.saturating_add(1);
    inner.savepoints.push(Savepoint { id, pages });
    inner.stats.savepoints += 1;
    Ok(id)
}

struct PreparedPage {
    snapshot: PageSnapshot,
    generation: u32,
    hbm_copy_gen: u32,
    ram_copy_gen: u32,
    hbm_slot: Option<u32>,
    ram_slot: Option<u32>,
    store_page: Option<PageId>,
}

pub(super) fn rollback_locked(inner: &mut Inner, savepoint_id: u64) -> Result<(), VramError> {
    let idx = inner
        .savepoints
        .iter()
        .position(|s| s.id == savepoint_id)
        .ok_or(VramError::NotFound)?;
    let bytes = inner.page_bytes;
    // Validate all pages are quiescent/unprotected first (fail-closed).
    for page in inner.pages.values() {
        ensure_mutable(page)?;
    }
    if !inner.pending_ops.is_empty() {
        return Err(VramError::Busy);
    }
    let snapshot_pages = inner.savepoints[idx].pages.clone();
    // Check desired quota usage.
    let mut desired_hbm = 0usize;
    let mut desired_ram = 0usize;
    let mut desired_store = 0usize;
    for sp in snapshot_pages.values() {
        if sp.hbm.is_some() {
            desired_hbm += sp.bytes;
        }
        if sp.ram.is_some() {
            desired_ram += sp.bytes;
        }
        if sp.store.is_some() {
            desired_store += sp.bytes;
        }
    }
    for (tier, used, limit) in [
        (MemoryTier::Hbm, desired_hbm, inner.quota.hbm_bytes_limit),
        (
            MemoryTier::HostRam,
            desired_ram,
            inner.quota.host_ram_bytes_limit,
        ),
        (
            MemoryTier::Store,
            desired_store,
            inner.quota.store_bytes_limit,
        ),
    ] {
        if limit > 0 && used > limit {
            return Err(VramError::QuotaExceeded {
                tier: Some(tier),
                used,
                requested: 0,
                limit,
            });
        }
    }
    let backend = inner.backend();
    // Prepare fresh copies without touching current state.
    let mut prepared: Vec<PreparedPage> = Vec::new();
    let mut prep_err: Option<VramError> = None;
    for snap in snapshot_pages.values() {
        let existing_gen = inner.pages.get(&snap.id).map(|p| p.generation).unwrap_or(0);
        let existing_hgen = inner
            .pages
            .get(&snap.id)
            .map(|p| p.hbm_copy_gen)
            .unwrap_or(0);
        let existing_rgen = inner
            .pages
            .get(&snap.id)
            .map(|p| p.ram_copy_gen)
            .unwrap_or(0);
        let mut pp = PreparedPage {
            snapshot: snap.clone(),
            generation: ExistingGen::next(existing_gen, snap.generation),
            hbm_copy_gen: ExistingGen::next(existing_hgen, snap.hbm_copy_gen),
            ram_copy_gen: ExistingGen::next(existing_rgen, snap.ram_copy_gen),
            hbm_slot: None,
            ram_slot: None,
            store_page: None,
        };
        let mut ok = true;
        if let Some(h) = &snap.hbm {
            match backend.allocate(MemoryTier::Hbm, bytes) {
                Ok(slot) => {
                    if backend.write_slot(MemoryTier::Hbm, slot, &h.data).is_ok() {
                        pp.hbm_slot = Some(slot);
                    } else {
                        let _ = backend.deallocate(MemoryTier::Hbm, slot);
                        ok = false;
                    }
                }
                Err(err) => {
                    prep_err = Some(err);
                    ok = false;
                }
            }
        }
        if ok && let Some(r) = &snap.ram {
            match backend.allocate(MemoryTier::HostRam, bytes) {
                Ok(slot) => {
                    if backend
                        .write_slot(MemoryTier::HostRam, slot, &r.data)
                        .is_ok()
                    {
                        pp.ram_slot = Some(slot);
                    } else {
                        let _ = backend.deallocate(MemoryTier::HostRam, slot);
                        ok = false;
                    }
                }
                Err(err) => {
                    prep_err = Some(err);
                    ok = false;
                }
            }
        }
        if ok && let Some(s) = &snap.store {
            match inner.store.as_ref() {
                Some(store) => match store.alloc() {
                    Ok(page) => match store.write(page, &s.data) {
                        Ok(()) => pp.store_page = Some(page),
                        Err(err) => {
                            let _ = store.free(page);
                            prep_err = Some(err);
                            ok = false;
                        }
                    },
                    Err(err) => {
                        prep_err = Some(err);
                        ok = false;
                    }
                },
                None => {
                    prep_err = Some(VramError::Unsupported);
                    ok = false;
                }
            }
        }
        if ok {
            prepared.push(pp);
        } else {
            // Free any copies prepared for this page and abort.
            if let Some(slot) = pp.hbm_slot {
                let _ = backend.deallocate(MemoryTier::Hbm, slot);
            }
            if let Some(slot) = pp.ram_slot {
                let _ = backend.deallocate(MemoryTier::HostRam, slot);
            }
            if let Some(page) = pp.store_page
                && let Some(store) = inner.store.as_ref()
            {
                let _ = store.free(page);
            }
            break;
        }
    }
    if prepared.len() != snapshot_pages.len() {
        for pp in &prepared {
            if let Some(slot) = pp.hbm_slot {
                let _ = backend.deallocate(MemoryTier::Hbm, slot);
            }
            if let Some(slot) = pp.ram_slot {
                let _ = backend.deallocate(MemoryTier::HostRam, slot);
            }
            if let Some(page) = pp.store_page
                && let Some(store) = inner.store.as_ref()
            {
                let _ = store.free(page);
            }
        }
        return Err(prep_err.unwrap_or_else(|| VramError::Backend("rollback prep failed".into())));
    }
    // Free every current copy and drop newer pages.
    let current_ids: Vec<u64> = inner.pages.keys().copied().collect();
    for id in current_ids {
        let (hbm, ram, store, key) = {
            let p = inner.pages.get(&id).expect("exists");
            (p.hbm, p.ram, p.store, p.key)
        };
        if let Some(c) = hbm {
            let _ = backend.deallocate(MemoryTier::Hbm, c.slot);
        }
        if let Some(c) = ram {
            let _ = backend.deallocate(MemoryTier::HostRam, c.slot);
        }
        if let Some(s) = store
            && let Some(store_tier) = inner.store.as_ref()
        {
            let _ = store_tier.free(s.page);
        }
        inner.pages.remove(&id);
        if inner.key_index.get(&key) == Some(&id) {
            inner.key_index.remove(&key);
        }
    }
    inner.usage.hbm = 0;
    inner.usage.ram = 0;
    inner.usage.store = 0;
    // Install prepared pages.
    for pp in prepared {
        let snap = &pp.snapshot;
        let page = Page {
            id: snap.id,
            key: snap.key,
            bytes: snap.bytes,
            generation: pp.generation,
            state: PageState::Reserved,
            hbm: pp.hbm_slot.map(|slot| MemCopy {
                slot,
                generation: pp.hbm_copy_gen,
                dirty: snap.hbm.as_ref().is_some_and(|h| h.dirty),
            }),
            ram: pp.ram_slot.map(|slot| MemCopy {
                slot,
                generation: pp.ram_copy_gen,
                dirty: snap.ram.as_ref().is_some_and(|r| r.dirty),
            }),
            store: pp.store_page.map(|page| StoreCopy {
                page,
                dirty: snap.store.as_ref().is_some_and(|s| s.dirty),
            }),
            hbm_copy_gen: pp.hbm_copy_gen,
            ram_copy_gen: pp.ram_copy_gen,
            lease_count: 0,
            pinned: false,
            in_use: false,
            pending: false,
        };
        if page.hbm.is_some() {
            inner.usage.hbm += bytes;
            inner.stats.hbm_generation_bumps += 1;
        }
        if page.ram.is_some() {
            inner.usage.ram += bytes;
        }
        if page.store.is_some() {
            inner.usage.store += bytes;
        }
        inner.stats.page_generation_bumps += 1;
        let mut page = page;
        page.recompute_state();
        inner.key_index.insert(page.key, page.id);
        inner.pages.insert(page.id, page);
    }
    // Keep the target savepoint active with its original snapshot; drop later
    // savepoints only.
    inner.savepoints.truncate(idx + 1);
    Ok(())
}

struct ExistingGen;
impl ExistingGen {
    fn next(current: u32, snapshot: u32) -> u32 {
        let m = current.max(snapshot);
        let n = m.wrapping_add(1);
        if n == 0 { 1 } else { n }
    }
}

pub(super) fn cow_clone_locked(inner: &mut Inner, page_id: u64) -> Result<u64, VramError> {
    let src = {
        let page = inner.pages.get(&page_id).ok_or(VramError::NotFound)?;
        if page.pending {
            return Err(VramError::Busy);
        }
        if !page.has_copy() {
            return Err(VramError::Unmapped);
        }
        page.clone()
    };
    let snap = snapshot_page(inner, &src)?;
    let bytes = src.bytes;
    let backend = inner.backend();
    let mut hbm_slot = None;
    let mut ram_slot = None;
    let mut store_page = None;
    let cleanup = |inner: &mut Inner, hbm: Option<u32>, ram: Option<u32>, store: Option<PageId>| {
        if let Some(s) = hbm {
            let _ = inner.backend.deallocate(MemoryTier::Hbm, s);
        }
        if let Some(s) = ram {
            let _ = inner.backend.deallocate(MemoryTier::HostRam, s);
        }
        if let Some(p) = store
            && let Some(st) = inner.store.as_ref()
        {
            let _ = st.free(p);
        }
    };
    check_tier_quota(
        inner,
        MemoryTier::Hbm,
        0,
        bytes * usize::from(snap.hbm.is_some()),
    )?;
    check_tier_quota(
        inner,
        MemoryTier::HostRam,
        0,
        bytes * usize::from(snap.ram.is_some()),
    )?;
    check_tier_quota(
        inner,
        MemoryTier::Store,
        0,
        bytes * usize::from(snap.store.is_some()),
    )?;
    if let Some(h) = &snap.hbm {
        let slot = match backend.allocate(MemoryTier::Hbm, bytes) {
            Ok(s) => s,
            Err(err) => {
                cleanup(inner, hbm_slot, ram_slot, store_page);
                return Err(err);
            }
        };
        hbm_slot = Some(slot);
        if let Err(err) = backend.write_slot(MemoryTier::Hbm, slot, &h.data) {
            cleanup(inner, hbm_slot, ram_slot, store_page);
            return Err(err);
        }
    }
    if let Some(r) = &snap.ram {
        let slot = match backend.allocate(MemoryTier::HostRam, bytes) {
            Ok(s) => s,
            Err(err) => {
                cleanup(inner, hbm_slot, ram_slot, store_page);
                return Err(err);
            }
        };
        ram_slot = Some(slot);
        if let Err(err) = backend.write_slot(MemoryTier::HostRam, slot, &r.data) {
            cleanup(inner, hbm_slot, ram_slot, store_page);
            return Err(err);
        }
    }
    if let Some(s) = &snap.store {
        let Some(store) = inner.store.as_ref() else {
            cleanup(inner, hbm_slot, ram_slot, store_page);
            return Err(VramError::Unsupported);
        };
        let p = match store.alloc() {
            Ok(p) => p,
            Err(err) => {
                cleanup(inner, hbm_slot, ram_slot, store_page);
                return Err(err);
            }
        };
        store_page = Some(p);
        if let Err(err) = store.write(p, &s.data) {
            cleanup(inner, hbm_slot, ram_slot, store_page);
            return Err(err);
        }
    }
    let id = inner.next_page_id;
    inner.next_page_id = inner.next_page_id.saturating_add(1);
    let mut page = Page {
        id,
        key: src.key,
        bytes,
        generation: 1,
        state: PageState::Reserved,
        hbm: hbm_slot.map(|slot| MemCopy {
            slot,
            generation: 1,
            dirty: snap.hbm.as_ref().is_some_and(|h| h.dirty),
        }),
        ram: ram_slot.map(|slot| MemCopy {
            slot,
            generation: 1,
            dirty: snap.ram.as_ref().is_some_and(|r| r.dirty),
        }),
        store: store_page.map(|page| StoreCopy {
            page,
            dirty: snap.store.as_ref().is_some_and(|s| s.dirty),
        }),
        hbm_copy_gen: u32::from(hbm_slot.is_some()),
        ram_copy_gen: u32::from(ram_slot.is_some()),
        lease_count: 0,
        pinned: false,
        in_use: false,
        pending: false,
    };
    if page.hbm.is_some() {
        inner.usage.hbm += bytes;
        inner.stats.hbm_generation_bumps += 1;
    }
    if page.ram.is_some() {
        inner.usage.ram += bytes;
    }
    if page.store.is_some() {
        inner.usage.store += bytes;
    }
    page.recompute_state();
    inner.pages.insert(id, page);
    inner.stats.cow_clones += 1;
    Ok(id)
}
