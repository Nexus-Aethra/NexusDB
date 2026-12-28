use super::ops::*;
use super::tier_move::*;
use super::*;

pub(super) fn poll_locked(inner: &mut Inner) -> usize {
    retry_orphans(inner);
    let mut completed = 0usize;
    let backend = inner.backend();

    // 1. Fence-bound lease retirements.
    let retires = std::mem::take(&mut inner.pending_retires);
    let mut keep_retires = Vec::new();
    for retire in retires {
        match backend.poll_fence(retire.fence) {
            Ok(FenceStatus::Pending) => keep_retires.push(retire),
            Ok(FenceStatus::Ready) => {
                let page_id = retire.page_id;
                let mut keep_pending = false;
                let mut eligible = false;
                let mut invalid = false;
                if let Some(p) = inner.pages.get(&page_id) {
                    if p.generation != retire.generation {
                        invalid = true;
                    } else if p.pending || p.lease_count > 0 || p.pinned || p.in_use {
                        // Still protected (e.g. another lease, pin, in-use
                        // flag or op started before retirement): keep the page
                        // protected and retry on a later poll.
                        keep_pending = true;
                    } else {
                        eligible = true;
                    }
                } else {
                    invalid = true;
                }
                if keep_pending {
                    keep_retires.push(retire);
                    continue;
                }
                if eligible {
                    if let Some(p) = inner.pages.get_mut(&page_id) {
                        p.fence_retiring = false;
                        p.recompute_state();
                    }
                    match demote_locked(inner, page_id, MemoryTier::Hbm) {
                        Ok(_) => {
                            completed += 1;
                        }
                        Err(err) => {
                            inner.stats.failed_ops += 1;
                            inner.last_poll_error = Some(format!(
                                "HBM retirement after fence {} failed: {err}",
                                retire.fence
                            ));
                            completed += 1;
                        }
                    }
                } else {
                    if invalid {
                        inner.stats.failed_ops += 1;
                        inner.last_poll_error = Some(format!(
                            "retire fence {} stale/missing page {page_id}",
                            retire.fence
                        ));
                    }
                    if let Some(p) = inner.pages.get_mut(&page_id)
                        && p.generation == retire.generation
                    {
                        p.fence_retiring = false;
                        p.recompute_state();
                    }
                    completed += 1;
                }
            }
            Err(err) => {
                if let Some(p) = inner.pages.get_mut(&retire.page_id)
                    && p.generation == retire.generation
                {
                    p.fence_retiring = false;
                    p.recompute_state();
                }
                inner.stats.failed_ops += 1;
                inner.last_poll_error =
                    Some(format!("retire fence {} failed: {err}", retire.fence));
                completed += 1;
            }
        }
    }
    inner.pending_retires = keep_retires;

    // 2. Pending async/immediate tier moves.
    let ops = std::mem::take(&mut inner.pending_ops);
    let mut remaining = Vec::new();
    for op in ops {
        if let Some(fence) = op.fence {
            match backend.poll_fence(fence) {
                Ok(FenceStatus::Ready) => {}
                Ok(FenceStatus::Pending) => {
                    remaining.push(op);
                    continue;
                }
                Err(err) => {
                    rollback_op(inner, &op);
                    inner.stats.failed_ops += 1;
                    inner.last_poll_error = Some(format!("copy fence {fence} failed: {err}"));
                    completed += 1;
                    continue;
                }
            }
        }
        if !op_still_valid(inner, &op) {
            rollback_op(inner, &op);
            inner.stats.failed_ops += 1;
            inner.last_poll_error = Some("stale pending op rolled back".into());
            completed += 1;
            continue;
        }
        if let Err(err) = complete_op(inner, &op) {
            rollback_op(inner, &op);
            inner.stats.failed_ops += 1;
            inner.last_poll_error = Some(format!("op completion failed: {err}"));
        }
        completed += 1;
    }
    inner.pending_ops.append(&mut remaining);
    completed
}

fn retry_orphans(inner: &mut Inner) {
    let backend = inner.backend();
    let slots = std::mem::take(&mut inner.orphan_slots);
    for (tier, slot) in slots {
        if let Err(err) = backend.deallocate(tier, slot) {
            inner.orphan_slots.push((tier, slot));
            inner.last_poll_error = Some(format!(
                "orphan deallocate {tier} slot {slot} retry failed: {err}"
            ));
        }
    }
    let pages = std::mem::take(&mut inner.orphan_store_pages);
    for page in pages {
        if let Some(store) = inner.store.as_ref()
            && let Err(err) = store.free(page)
        {
            inner.orphan_store_pages.push(page);
            inner.last_poll_error = Some(format!(
                "orphan store free page {} retry failed: {err}",
                page.index()
            ));
        }
    }
}

pub(super) fn op_still_valid(inner: &Inner, op: &PendingOp) -> bool {
    let page_id = match &op.kind {
        PendingKind::PromoteHbm { page_id, .. }
        | PendingKind::PromoteRam { page_id, .. }
        | PendingKind::PromoteRamStore { page_id, .. }
        | PendingKind::SpillStore { page_id, .. }
        | PendingKind::DemoteHbmToRam { page_id, .. }
        | PendingKind::FreeHbm { page_id, .. }
        | PendingKind::FreeRam { page_id, .. }
        | PendingKind::FreeStore { page_id, .. } => *page_id,
    };
    inner
        .pages
        .get(&page_id)
        .is_some_and(|p| p.generation == op.page_generation && p.pending)
}

pub(super) fn rollback_op(inner: &mut Inner, op: &PendingOp) {
    let bytes = inner.page_bytes;
    match &op.kind {
        PendingKind::PromoteHbm {
            page_id,
            hbm_slot,
            install_ram_slot,
            ..
        } => {
            inner.usage.hbm = inner.usage.hbm.saturating_sub(bytes);
            release_slot(inner, MemoryTier::Hbm, *hbm_slot);
            if let Some(rs) = install_ram_slot {
                inner.usage.ram = inner.usage.ram.saturating_sub(bytes);
                release_slot(inner, MemoryTier::HostRam, *rs);
            }
            clear_pending(inner, *page_id);
        }
        PendingKind::PromoteRam {
            page_id, ram_slot, ..
        }
        | PendingKind::PromoteRamStore {
            page_id, ram_slot, ..
        } => {
            inner.usage.ram = inner.usage.ram.saturating_sub(bytes);
            release_slot(inner, MemoryTier::HostRam, *ram_slot);
            clear_pending(inner, *page_id);
        }
        PendingKind::SpillStore {
            page_id,
            store_page,
        } => {
            inner.usage.store = inner.usage.store.saturating_sub(bytes);
            release_store_page(inner, *store_page);
            clear_pending(inner, *page_id);
        }
        PendingKind::DemoteHbmToRam {
            page_id,
            new_ram_slot,
            ..
        } => {
            inner.usage.ram = inner.usage.ram.saturating_sub(bytes);
            release_slot(inner, MemoryTier::HostRam, *new_ram_slot);
            clear_pending(inner, *page_id);
        }
        PendingKind::FreeHbm { page_id, .. }
        | PendingKind::FreeRam { page_id, .. }
        | PendingKind::FreeStore { page_id, .. } => {
            // Immediate ops have no temporary allocations to roll back.
            clear_pending(inner, *page_id);
        }
    }
    inner.usage.staging = inner.usage.staging.saturating_sub(op.staging_bytes);
}

pub(super) fn clear_pending(inner: &mut Inner, page_id: u64) {
    if let Some(page) = inner.pages.get_mut(&page_id) {
        page.pending = false;
        page.recompute_state();
    }
}

pub(super) fn complete_op(inner: &mut Inner, op: &PendingOp) -> Result<(), VramError> {
    let bytes = inner.page_bytes;
    inner.usage.staging = inner.usage.staging.saturating_sub(op.staging_bytes);
    match &op.kind {
        PendingKind::PromoteHbm {
            page_id,
            hbm_slot,
            src_dirty,
            install_ram_slot,
        } => {
            let page = inner.pages.get_mut(page_id).expect("validated");
            page.hbm_copy_gen = page.hbm_copy_gen.wrapping_add(1).max(1);
            let hgen = page.hbm_copy_gen;
            page.hbm = Some(MemCopy {
                slot: *hbm_slot,
                generation: hgen,
                dirty: *src_dirty,
            });
            if let Some(rs) = install_ram_slot {
                page.ram_copy_gen = page.ram_copy_gen.wrapping_add(1).max(1);
                let rgen = page.ram_copy_gen;
                page.ram = Some(MemCopy {
                    slot: *rs,
                    generation: rgen,
                    dirty: *src_dirty,
                });
            }
            page.pending = false;
            page.recompute_state();
            inner.stats.hbm_generation_bumps += 1;
        }
        PendingKind::PromoteRam {
            page_id,
            ram_slot,
            dirty,
        } => {
            let page = inner.pages.get_mut(page_id).expect("validated");
            page.ram_copy_gen = page.ram_copy_gen.wrapping_add(1).max(1);
            let copy_gen = page.ram_copy_gen;
            page.ram = Some(MemCopy {
                slot: *ram_slot,
                generation: copy_gen,
                dirty: *dirty,
            });
            page.pending = false;
            page.recompute_state();
        }
        PendingKind::PromoteRamStore { page_id, ram_slot } => {
            let page = inner.pages.get_mut(page_id).expect("validated");
            page.ram_copy_gen = page.ram_copy_gen.wrapping_add(1).max(1);
            let copy_gen = page.ram_copy_gen;
            page.ram = Some(MemCopy {
                slot: *ram_slot,
                generation: copy_gen,
                dirty: false,
            });
            page.pending = false;
            page.recompute_state();
        }
        PendingKind::SpillStore {
            page_id,
            store_page,
        } => {
            let page = inner.pages.get_mut(page_id).expect("validated");
            page.store = Some(StoreCopy {
                page: *store_page,
                dirty: false,
            });
            if let Some(c) = page.hbm.as_mut() {
                c.dirty = false;
            }
            if let Some(c) = page.ram.as_mut() {
                c.dirty = false;
            }
            page.pending = false;
            page.recompute_state();
        }
        PendingKind::DemoteHbmToRam {
            page_id,
            hbm_slot,
            new_ram_slot,
            old_ram_slot,
            dirty,
        } => {
            inner.usage.hbm = inner.usage.hbm.saturating_sub(bytes);
            release_slot(inner, MemoryTier::Hbm, *hbm_slot);
            if let Some(old) = old_ram_slot {
                inner.usage.ram = inner.usage.ram.saturating_sub(bytes);
                release_slot(inner, MemoryTier::HostRam, *old);
            }
            let page = inner.pages.get_mut(page_id).expect("validated");
            page.ram_copy_gen = page.ram_copy_gen.wrapping_add(1).max(1);
            let copy_gen = page.ram_copy_gen;
            page.ram = Some(MemCopy {
                slot: *new_ram_slot,
                generation: copy_gen,
                dirty: *dirty,
            });
            page.hbm = None;
            page.pending = false;
            inner.stats.hbm_generation_bumps += 1;
            bump_generation(page, &mut inner.stats);
            page.recompute_state();
        }
        PendingKind::FreeHbm { page_id, hbm_slot } => {
            inner.usage.hbm = inner.usage.hbm.saturating_sub(bytes);
            release_slot(inner, MemoryTier::Hbm, *hbm_slot);
            let page = inner.pages.get_mut(page_id).expect("validated");
            page.hbm = None;
            page.pending = false;
            inner.stats.hbm_generation_bumps += 1;
            bump_generation(page, &mut inner.stats);
            page.recompute_state();
        }
        PendingKind::FreeRam { page_id, ram_slot } => {
            inner.usage.ram = inner.usage.ram.saturating_sub(bytes);
            release_slot(inner, MemoryTier::HostRam, *ram_slot);
            let page = inner.pages.get_mut(page_id).expect("validated");
            page.ram = None;
            page.pending = false;
            bump_generation(page, &mut inner.stats);
            page.recompute_state();
        }
        PendingKind::FreeStore {
            page_id,
            store_page,
        } => {
            let Some(store) = inner.store.as_ref() else {
                return Err(VramError::Unsupported);
            };
            // Fallible Store free happens before clearing page metadata.
            store.free(*store_page)?;
            inner.usage.store = inner.usage.store.saturating_sub(bytes);
            let page = inner.pages.get_mut(page_id).expect("validated");
            page.store = None;
            page.pending = false;
            bump_generation(page, &mut inner.stats);
            page.recompute_state();
        }
    }
    Ok(())
}
