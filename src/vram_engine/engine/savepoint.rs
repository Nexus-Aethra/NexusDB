use super::ops::*;
use super::*;

const MAX_SAVEPOINTS: usize = 16;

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
    // Snapshotting reads device slots synchronously, so no page may have an
    // in-flight op, active lease, fence-bound retirement or in-use flag.
    for page in inner.pages.values() {
        if page.pending {
            return Err(VramError::Busy);
        }
        if page.lease_count > 0 || page.fence_retiring {
            return Err(VramError::LeaseConflict);
        }
        if page.in_use {
            return Err(VramError::Protected);
        }
    }
    if !inner.pending_ops.is_empty() {
        return Err(VramError::Busy);
    }
    if inner.savepoints.len() >= MAX_SAVEPOINTS {
        return Err(VramError::InvalidState(format!(
            "savepoint limit reached ({MAX_SAVEPOINTS})"
        )));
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
    store_reused: bool,
}

fn cleanup_prepared(inner: &mut Inner, pp: &PreparedPage) {
    if let Some(slot) = pp.hbm_slot {
        release_slot(inner, MemoryTier::Hbm, slot);
    }
    if let Some(slot) = pp.ram_slot {
        release_slot(inner, MemoryTier::HostRam, slot);
    }
    if let Some(page) = pp.store_page
        && !pp.store_reused
    {
        release_store_page(inner, page);
    }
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
    if !inner.pending_ops.is_empty() || !inner.pending_retires.is_empty() {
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
    // Prepare fresh copies without touching current state.  Store pages that
    // already exist for the same page id are reused in place (with a backup
    // for rollback of the overwrite) so a full Store capacity does not block
    // rollback.
    let mut prepared: Vec<PreparedPage> = Vec::new();
    let mut backups: Vec<(PageId, Vec<u8>)> = Vec::new();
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
        let existing_store = inner.pages.get(&snap.id).and_then(|p| p.store);
        let mut pp = PreparedPage {
            snapshot: snap.clone(),
            generation: ExistingGen::next(existing_gen, snap.generation),
            hbm_copy_gen: ExistingGen::next(existing_hgen, snap.hbm_copy_gen),
            ram_copy_gen: ExistingGen::next(existing_rgen, snap.ram_copy_gen),
            hbm_slot: None,
            ram_slot: None,
            store_page: None,
            store_reused: false,
        };
        let mut ok = true;
        if let Some(h) = &snap.hbm {
            match inner.backend().allocate(MemoryTier::Hbm, bytes) {
                Ok(slot) => {
                    if inner
                        .backend()
                        .write_slot(MemoryTier::Hbm, slot, &h.data)
                        .is_ok()
                    {
                        pp.hbm_slot = Some(slot);
                    } else {
                        release_slot(inner, MemoryTier::Hbm, slot);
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
            match inner.backend().allocate(MemoryTier::HostRam, bytes) {
                Ok(slot) => {
                    if inner
                        .backend()
                        .write_slot(MemoryTier::HostRam, slot, &r.data)
                        .is_ok()
                    {
                        pp.ram_slot = Some(slot);
                    } else {
                        release_slot(inner, MemoryTier::HostRam, slot);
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
            if let Some(existing) = existing_store {
                let backup = {
                    let mut buf = vec![0u8; bytes];
                    match inner.store.as_ref() {
                        Some(store) => match store.read(existing.page, &mut buf) {
                            Ok(()) => Some(buf),
                            Err(err) => {
                                prep_err = Some(err);
                                None
                            }
                        },
                        None => {
                            prep_err = Some(VramError::Unsupported);
                            None
                        }
                    }
                };
                if let Some(buf) = backup {
                    pp.store_page = Some(existing.page);
                    pp.store_reused = true;
                    backups.push((existing.page, buf));
                } else {
                    ok = false;
                }
            } else {
                match inner.store.as_ref() {
                    Some(store) => match store.alloc() {
                        Ok(page) => match store.write(page, &s.data) {
                            Ok(()) => pp.store_page = Some(page),
                            Err(err) => {
                                release_store_page(inner, page);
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
        }
        if ok {
            prepared.push(pp);
        } else {
            cleanup_prepared(inner, &pp);
            break;
        }
    }
    if prepared.len() != snapshot_pages.len() {
        for pp in &prepared {
            cleanup_prepared(inner, pp);
        }
        return Err(prep_err.unwrap_or_else(|| VramError::Backend("rollback prep failed".into())));
    }
    // Overwrite reused Store pages now that all allocations succeeded.  On
    // failure restore every reused page from its backup and abort unchanged.
    for pp in &prepared {
        if pp.store_reused {
            let snap = &pp.snapshot;
            let Some(s) = &snap.store else { continue };
            let Some(page) = pp.store_page else { continue };
            let Some(store) = inner.store.as_ref() else {
                continue;
            };
            if let Err(err) = store.write(page, &s.data) {
                if let Some(store) = inner.store.as_ref() {
                    for (backup_page, data) in &backups {
                        let _ = store.write(*backup_page, data);
                    }
                }
                for pp in &prepared {
                    cleanup_prepared(inner, pp);
                }
                return Err(err);
            }
        }
    }
    let reused_pages: Vec<PageId> = prepared
        .iter()
        .filter(|pp| pp.store_reused)
        .filter_map(|pp| pp.store_page)
        .collect();
    // Free every current copy (except reused Store pages) and drop newer pages.
    let current_ids: Vec<u64> = inner.pages.keys().copied().collect();
    for id in current_ids {
        let (hbm, ram, store, key) = {
            let p = inner.pages.get(&id).expect("exists");
            (p.hbm, p.ram, p.store, p.key)
        };
        if let Some(c) = hbm {
            release_slot(inner, MemoryTier::Hbm, c.slot);
        }
        if let Some(c) = ram {
            release_slot(inner, MemoryTier::HostRam, c.slot);
        }
        if let Some(s) = store
            && !reused_pages.contains(&s.page)
        {
            release_store_page(inner, s.page);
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
        let mut page = Page {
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
            fence_retiring: false,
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

fn cleanup_clone(inner: &mut Inner, hbm: Option<u32>, ram: Option<u32>, store: Option<PageId>) {
    if let Some(s) = hbm {
        release_slot(inner, MemoryTier::Hbm, s);
    }
    if let Some(s) = ram {
        release_slot(inner, MemoryTier::HostRam, s);
    }
    if let Some(p) = store {
        release_store_page(inner, p);
    }
}

pub(super) fn cow_clone_locked(inner: &mut Inner, page_id: u64) -> Result<u64, VramError> {
    let src = {
        let page = inner.pages.get(&page_id).ok_or(VramError::NotFound)?;
        if page.pending {
            return Err(VramError::Busy);
        }
        if page.lease_count > 0 || page.fence_retiring {
            return Err(VramError::LeaseConflict);
        }
        if !page.has_copy() {
            return Err(VramError::Unmapped);
        }
        page.clone()
    };
    let snap = snapshot_page(inner, &src)?;
    let bytes = src.bytes;
    let mut hbm_slot = None;
    let mut ram_slot = None;
    let mut store_page = None;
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
        let slot = match inner.backend().allocate(MemoryTier::Hbm, bytes) {
            Ok(s) => s,
            Err(err) => {
                cleanup_clone(inner, hbm_slot, ram_slot, store_page);
                return Err(err);
            }
        };
        hbm_slot = Some(slot);
        if let Err(err) = inner.backend().write_slot(MemoryTier::Hbm, slot, &h.data) {
            cleanup_clone(inner, hbm_slot, ram_slot, store_page);
            return Err(err);
        }
    }
    if let Some(r) = &snap.ram {
        let slot = match inner.backend().allocate(MemoryTier::HostRam, bytes) {
            Ok(s) => s,
            Err(err) => {
                cleanup_clone(inner, hbm_slot, ram_slot, store_page);
                return Err(err);
            }
        };
        ram_slot = Some(slot);
        if let Err(err) = inner
            .backend()
            .write_slot(MemoryTier::HostRam, slot, &r.data)
        {
            cleanup_clone(inner, hbm_slot, ram_slot, store_page);
            return Err(err);
        }
    }
    if let Some(s) = &snap.store {
        let Some(store) = inner.store.as_ref() else {
            cleanup_clone(inner, hbm_slot, ram_slot, store_page);
            return Err(VramError::Unsupported);
        };
        let p = match store.alloc() {
            Ok(p) => p,
            Err(err) => {
                cleanup_clone(inner, hbm_slot, ram_slot, store_page);
                return Err(err);
            }
        };
        store_page = Some(p);
        if let Err(err) = store.write(p, &s.data) {
            cleanup_clone(inner, hbm_slot, ram_slot, store_page);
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
        fence_retiring: false,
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
