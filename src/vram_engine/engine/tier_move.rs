use super::ops::*;
use super::*;

pub(super) fn promote_locked(
    inner: &mut Inner,
    page_id: u64,
    target: MemoryTier,
) -> Result<TierPageInfo, VramError> {
    let bytes = inner.page_bytes;
    let (generation, ram, hbm, store_copy) = {
        let page = inner.pages.get(&page_id).ok_or(VramError::NotFound)?;
        ensure_mutable(page)?;
        (page.generation, page.ram, page.hbm, page.store)
    };
    let backend = inner.backend();
    match target {
        MemoryTier::Hbm => {
            if hbm.is_some() {
                return Ok(page_info(inner.pages.get(&page_id).expect("checked")));
            }
            check_staging_quota(inner, bytes)?;
            if let Some(src) = ram {
                check_tier_quota(inner, MemoryTier::Hbm, 0, bytes)?;
                let hbm_slot = backend.allocate(MemoryTier::Hbm, bytes)?;
                inner.usage.hbm += bytes;
                let req = CopyRequest {
                    src_tier: MemoryTier::HostRam,
                    src_slot: src.slot,
                    dst_tier: MemoryTier::Hbm,
                    dst_slot: hbm_slot,
                    bytes,
                };
                let fence = match backend.begin_copy(req) {
                    Ok(f) => f,
                    Err(err) => {
                        inner.usage.hbm -= bytes;
                        release_slot(inner, MemoryTier::Hbm, hbm_slot);
                        return Err(err);
                    }
                };
                inner.usage.staging += bytes;
                let page = inner.pages.get_mut(&page_id).expect("checked");
                page.pending = true;
                page.state = PageState::Loading;
                inner.stats.promote_calls += 1;
                inner.pending_ops.push(PendingOp {
                    kind: PendingKind::PromoteHbm {
                        page_id,
                        hbm_slot,
                        src_dirty: src.dirty,
                        install_ram_slot: None,
                    },
                    page_generation: generation,
                    fence: Some(fence),
                    staging_bytes: bytes,
                });
                return Ok(page_info(inner.pages.get(&page_id).expect("checked")));
            }
            if let Some(sc) = store_copy {
                check_tier_quota(inner, MemoryTier::HostRam, 0, bytes)?;
                let ram_slot = backend.allocate(MemoryTier::HostRam, bytes)?;
                inner.usage.ram += bytes;
                let mut buf = vec![0u8; bytes];
                let load_result = match inner.store.as_ref() {
                    Some(store) => store.read(sc.page, &mut buf),
                    None => Err(VramError::Unsupported),
                };
                if let Err(err) = load_result {
                    inner.usage.ram -= bytes;
                    release_slot(inner, MemoryTier::HostRam, ram_slot);
                    return Err(err);
                }
                if let Err(err) = backend.write_slot(MemoryTier::HostRam, ram_slot, &buf) {
                    inner.usage.ram -= bytes;
                    release_slot(inner, MemoryTier::HostRam, ram_slot);
                    return Err(err);
                }
                if let Err(err) = check_tier_quota(inner, MemoryTier::Hbm, 0, bytes) {
                    inner.usage.ram -= bytes;
                    release_slot(inner, MemoryTier::HostRam, ram_slot);
                    return Err(err);
                }
                let hbm_slot = match backend.allocate(MemoryTier::Hbm, bytes) {
                    Ok(s) => s,
                    Err(err) => {
                        inner.usage.ram -= bytes;
                        release_slot(inner, MemoryTier::HostRam, ram_slot);
                        return Err(err);
                    }
                };
                inner.usage.hbm += bytes;
                let req = CopyRequest {
                    src_tier: MemoryTier::HostRam,
                    src_slot: ram_slot,
                    dst_tier: MemoryTier::Hbm,
                    dst_slot: hbm_slot,
                    bytes,
                };
                let fence = match backend.begin_copy(req) {
                    Ok(f) => f,
                    Err(err) => {
                        inner.usage.hbm -= bytes;
                        inner.usage.ram -= bytes;
                        release_slot(inner, MemoryTier::Hbm, hbm_slot);
                        release_slot(inner, MemoryTier::HostRam, ram_slot);
                        return Err(err);
                    }
                };
                inner.usage.staging += bytes;
                let page = inner.pages.get_mut(&page_id).expect("checked");
                page.pending = true;
                page.state = PageState::Loading;
                inner.stats.promote_calls += 1;
                inner.pending_ops.push(PendingOp {
                    kind: PendingKind::PromoteHbm {
                        page_id,
                        hbm_slot,
                        src_dirty: false,
                        install_ram_slot: Some(ram_slot),
                    },
                    page_generation: generation,
                    fence: Some(fence),
                    staging_bytes: bytes,
                });
                return Ok(page_info(inner.pages.get(&page_id).expect("checked")));
            }
            Err(VramError::Unmapped)
        }
        MemoryTier::HostRam => {
            if ram.is_some() {
                return Ok(page_info(inner.pages.get(&page_id).expect("checked")));
            }
            check_tier_quota(inner, MemoryTier::HostRam, 0, bytes)?;
            if let Some(src) = hbm {
                check_staging_quota(inner, bytes)?;
                let ram_slot = backend.allocate(MemoryTier::HostRam, bytes)?;
                inner.usage.ram += bytes;
                let req = CopyRequest {
                    src_tier: MemoryTier::Hbm,
                    src_slot: src.slot,
                    dst_tier: MemoryTier::HostRam,
                    dst_slot: ram_slot,
                    bytes,
                };
                let fence = match backend.begin_copy(req) {
                    Ok(f) => f,
                    Err(err) => {
                        inner.usage.ram -= bytes;
                        release_slot(inner, MemoryTier::HostRam, ram_slot);
                        return Err(err);
                    }
                };
                inner.usage.staging += bytes;
                let page = inner.pages.get_mut(&page_id).expect("checked");
                page.pending = true;
                page.state = PageState::Loading;
                inner.stats.promote_calls += 1;
                inner.pending_ops.push(PendingOp {
                    kind: PendingKind::PromoteRam {
                        page_id,
                        ram_slot,
                        dirty: src.dirty,
                    },
                    page_generation: generation,
                    fence: Some(fence),
                    staging_bytes: bytes,
                });
                return Ok(page_info(inner.pages.get(&page_id).expect("checked")));
            }
            if let Some(sc) = store_copy {
                let ram_slot = backend.allocate(MemoryTier::HostRam, bytes)?;
                inner.usage.ram += bytes;
                let mut buf = vec![0u8; bytes];
                let load_result = match inner.store.as_ref() {
                    Some(store) => store.read(sc.page, &mut buf),
                    None => Err(VramError::Unsupported),
                };
                let write_result = load_result
                    .and_then(|_| backend.write_slot(MemoryTier::HostRam, ram_slot, &buf));
                if let Err(err) = write_result {
                    inner.usage.ram -= bytes;
                    release_slot(inner, MemoryTier::HostRam, ram_slot);
                    return Err(err);
                }
                let page = inner.pages.get_mut(&page_id).expect("checked");
                page.pending = true;
                page.state = PageState::Loading;
                inner.stats.promote_calls += 1;
                inner.pending_ops.push(PendingOp {
                    kind: PendingKind::PromoteRamStore { page_id, ram_slot },
                    page_generation: generation,
                    fence: None,
                    staging_bytes: 0,
                });
                return Ok(page_info(inner.pages.get(&page_id).expect("checked")));
            }
            Err(VramError::Unmapped)
        }
        MemoryTier::Store => {
            if let Some(sc) = store_copy {
                if !sc.dirty {
                    return Ok(page_info(inner.pages.get(&page_id).expect("checked")));
                }
                // Existing Store copy is stale (marked dirty after a content
                // change): refresh it in place instead of reporting success.
                if inner.store.is_none() {
                    return Err(VramError::Unsupported);
                }
                let (src_tier, src_slot) = if let Some(c) = hbm {
                    (MemoryTier::Hbm, c.slot)
                } else if let Some(c) = ram {
                    (MemoryTier::HostRam, c.slot)
                } else {
                    return Err(VramError::Unmapped);
                };
                let mut buf = vec![0u8; bytes];
                backend.read_slot(src_tier, src_slot, &mut buf)?;
                {
                    let store = inner.store.as_ref().expect("checked store");
                    store.write(sc.page, &buf)?;
                }
                let page = inner.pages.get_mut(&page_id).expect("checked");
                if let Some(s) = page.store.as_mut() {
                    s.dirty = false;
                }
                if let Some(c) = page.hbm.as_mut() {
                    c.dirty = false;
                }
                if let Some(c) = page.ram.as_mut() {
                    c.dirty = false;
                }
                page.recompute_state();
                inner.stats.promote_calls += 1;
                return Ok(page_info(page));
            }
            if inner.store.is_none() {
                return Err(VramError::Unsupported);
            }
            let (src_tier, src_slot) = if let Some(c) = hbm {
                (MemoryTier::Hbm, c.slot)
            } else if let Some(c) = ram {
                (MemoryTier::HostRam, c.slot)
            } else {
                return Err(VramError::Unmapped);
            };
            check_tier_quota(inner, MemoryTier::Store, 0, bytes)?;
            let mut buf = vec![0u8; bytes];
            backend.read_slot(src_tier, src_slot, &mut buf)?;
            let store_page = inner.store.as_ref().expect("checked store").alloc()?;
            if let Err(err) = inner
                .store
                .as_ref()
                .expect("checked store")
                .write(store_page, &buf)
            {
                release_store_page(inner, store_page);
                return Err(err);
            }
            inner.usage.store += bytes;
            let page = inner.pages.get_mut(&page_id).expect("checked");
            page.pending = true;
            page.state = PageState::Spilling;
            inner.stats.promote_calls += 1;
            inner.pending_ops.push(PendingOp {
                kind: PendingKind::SpillStore {
                    page_id,
                    store_page,
                },
                page_generation: generation,
                fence: None,
                staging_bytes: 0,
            });
            Ok(page_info(inner.pages.get(&page_id).expect("checked")))
        }
    }
}

pub(super) fn demote_locked(
    inner: &mut Inner,
    page_id: u64,
    from_tier: MemoryTier,
) -> Result<TierPageInfo, VramError> {
    let bytes = inner.page_bytes;
    let (generation, hbm, ram, store_copy) = {
        let page = inner.pages.get(&page_id).ok_or(VramError::NotFound)?;
        ensure_mutable(page)?;
        (page.generation, page.hbm, page.ram, page.store)
    };
    let backend = inner.backend();
    match from_tier {
        MemoryTier::Hbm => {
            let c =
                hbm.ok_or_else(|| VramError::InvalidState("page not resident in hbm".into()))?;
            match ram {
                Some(r) => {
                    if r.dirty == c.dirty {
                        let page = inner.pages.get_mut(&page_id).expect("checked");
                        page.pending = true;
                        page.state = PageState::Evicting;
                        inner.stats.demote_calls += 1;
                        inner.pending_ops.push(PendingOp {
                            kind: PendingKind::FreeHbm {
                                page_id,
                                hbm_slot: c.slot,
                            },
                            page_generation: generation,
                            fence: None,
                            staging_bytes: 0,
                        });
                    } else if c.dirty && !r.dirty {
                        check_tier_quota(inner, MemoryTier::HostRam, 0, bytes)?;
                        check_staging_quota(inner, bytes)?;
                        let new_slot = backend.allocate(MemoryTier::HostRam, bytes)?;
                        inner.usage.ram += bytes;
                        let req = CopyRequest {
                            src_tier: MemoryTier::Hbm,
                            src_slot: c.slot,
                            dst_tier: MemoryTier::HostRam,
                            dst_slot: new_slot,
                            bytes,
                        };
                        let fence = match backend.begin_copy(req) {
                            Ok(f) => f,
                            Err(err) => {
                                inner.usage.ram -= bytes;
                                release_slot(inner, MemoryTier::HostRam, new_slot);
                                return Err(err);
                            }
                        };
                        inner.usage.staging += bytes;
                        let page = inner.pages.get_mut(&page_id).expect("checked");
                        page.pending = true;
                        page.state = PageState::Loading;
                        inner.stats.demote_calls += 1;
                        inner.pending_ops.push(PendingOp {
                            kind: PendingKind::DemoteHbmToRam {
                                page_id,
                                hbm_slot: c.slot,
                                new_ram_slot: new_slot,
                                old_ram_slot: Some(r.slot),
                                dirty: true,
                            },
                            page_generation: generation,
                            fence: Some(fence),
                            staging_bytes: bytes,
                        });
                    } else {
                        return Err(VramError::InvalidState(
                            "inconsistent dirty flags across copies".into(),
                        ));
                    }
                }
                None => {
                    if c.dirty {
                        check_tier_quota(inner, MemoryTier::HostRam, 0, bytes)?;
                        check_staging_quota(inner, bytes)?;
                        let new_slot = backend.allocate(MemoryTier::HostRam, bytes)?;
                        inner.usage.ram += bytes;
                        let req = CopyRequest {
                            src_tier: MemoryTier::Hbm,
                            src_slot: c.slot,
                            dst_tier: MemoryTier::HostRam,
                            dst_slot: new_slot,
                            bytes,
                        };
                        let fence = match backend.begin_copy(req) {
                            Ok(f) => f,
                            Err(err) => {
                                inner.usage.ram -= bytes;
                                release_slot(inner, MemoryTier::HostRam, new_slot);
                                return Err(err);
                            }
                        };
                        inner.usage.staging += bytes;
                        let page = inner.pages.get_mut(&page_id).expect("checked");
                        page.pending = true;
                        page.state = PageState::Loading;
                        inner.stats.demote_calls += 1;
                        inner.pending_ops.push(PendingOp {
                            kind: PendingKind::DemoteHbmToRam {
                                page_id,
                                hbm_slot: c.slot,
                                new_ram_slot: new_slot,
                                old_ram_slot: None,
                                dirty: true,
                            },
                            page_generation: generation,
                            fence: Some(fence),
                            staging_bytes: bytes,
                        });
                    } else {
                        let has_clean_store = store_copy.is_some_and(|s| !s.dirty);
                        if !has_clean_store {
                            return Err(VramError::NoFallback);
                        }
                        let page = inner.pages.get_mut(&page_id).expect("checked");
                        page.pending = true;
                        page.state = PageState::Evicting;
                        inner.stats.demote_calls += 1;
                        inner.pending_ops.push(PendingOp {
                            kind: PendingKind::FreeHbm {
                                page_id,
                                hbm_slot: c.slot,
                            },
                            page_generation: generation,
                            fence: None,
                            staging_bytes: 0,
                        });
                    }
                }
            }
        }
        MemoryTier::HostRam => {
            let c =
                ram.ok_or_else(|| VramError::InvalidState("page not resident in host_ram".into()))?;
            if c.dirty {
                if inner.store.is_none() {
                    return Err(VramError::NoFallback);
                }
                let existing_page = store_copy.map(|s| s.page);
                // Overwriting an existing Store page adds no net usage.
                match existing_page {
                    Some(_) => check_tier_quota(inner, MemoryTier::Store, bytes, 0)?,
                    None => check_tier_quota(inner, MemoryTier::Store, 0, bytes)?,
                }
                let mut buf = vec![0u8; bytes];
                backend.read_slot(MemoryTier::HostRam, c.slot, &mut buf)?;
                let (store_page, new_page) = match existing_page {
                    Some(p) => (p, false),
                    None => {
                        let p = inner.store.as_ref().expect("checked store").alloc()?;
                        if let Err(err) =
                            inner.store.as_ref().expect("checked store").write(p, &buf)
                        {
                            release_store_page(inner, p);
                            return Err(err);
                        }
                        (p, true)
                    }
                };
                if !new_page && let Some(store) = inner.store.as_ref() {
                    store.write(store_page, &buf)?;
                }
                if new_page {
                    inner.usage.store += bytes;
                    let page = inner.pages.get_mut(&page_id).expect("checked");
                    page.store = Some(StoreCopy {
                        page: store_page,
                        dirty: false,
                    });
                } else {
                    let page = inner.pages.get_mut(&page_id).expect("checked");
                    if let Some(s) = page.store.as_mut() {
                        s.dirty = false;
                    }
                }
                let page = inner.pages.get_mut(&page_id).expect("checked");
                page.pending = true;
                page.state = PageState::Evicting;
                inner.stats.demote_calls += 1;
                inner.pending_ops.push(PendingOp {
                    kind: PendingKind::FreeRam {
                        page_id,
                        ram_slot: c.slot,
                    },
                    page_generation: generation,
                    fence: None,
                    staging_bytes: 0,
                });
            } else {
                let has_fallback = hbm.is_some() || store_copy.is_some_and(|s| !s.dirty);
                if !has_fallback {
                    return Err(VramError::NoFallback);
                }
                let page = inner.pages.get_mut(&page_id).expect("checked");
                page.pending = true;
                page.state = PageState::Evicting;
                inner.stats.demote_calls += 1;
                inner.pending_ops.push(PendingOp {
                    kind: PendingKind::FreeRam {
                        page_id,
                        ram_slot: c.slot,
                    },
                    page_generation: generation,
                    fence: None,
                    staging_bytes: 0,
                });
            }
        }
        MemoryTier::Store => {
            let s = store_copy
                .ok_or_else(|| VramError::InvalidState("page not resident in store".into()))?;
            if hbm.is_none() && ram.is_none() {
                return Err(VramError::NoFallback);
            }
            let page = inner.pages.get_mut(&page_id).expect("checked");
            page.pending = true;
            page.state = PageState::Evicting;
            inner.stats.demote_calls += 1;
            inner.pending_ops.push(PendingOp {
                kind: PendingKind::FreeStore {
                    page_id,
                    store_page: s.page,
                },
                page_generation: generation,
                fence: None,
                staging_bytes: 0,
            });
        }
    }
    Ok(page_info(inner.pages.get(&page_id).expect("checked")))
}
