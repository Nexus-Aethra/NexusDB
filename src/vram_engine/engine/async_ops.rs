use super::ops::*;
use super::tier_move::*;
use super::*;

pub(super) fn poll_locked(inner: &mut Inner) -> usize {
    let mut completed = 0usize;
    let backend = inner.backend();
    // 1. Fence-bound lease retirements.
    let retires = std::mem::take(&mut inner.pending_retires);
    let mut keep_retires = Vec::new();
    for retire in retires {
        match backend.poll_fence(retire.fence) {
            Ok(FenceStatus::Pending) => keep_retires.push(retire),
            Ok(FenceStatus::Ready) => {
                let eligible = inner.pages.get(&retire.page_id).is_some_and(|p| {
                    p.generation == retire.generation
                        && p.lease_count == 0
                        && !p.pinned
                        && !p.in_use
                        && !p.pending
                        && p.state == PageState::Ready
                });
                if eligible {
                    let page_id = retire.page_id;
                    if demote_locked(inner, page_id, MemoryTier::Hbm).is_ok() {
                        completed += 1;
                    } else {
                        inner.stats.failed_ops += 1;
                    }
                } else {
                    inner.stats.failed_ops += 1;
                }
            }
            Err(_) => {
                inner.stats.failed_ops += 1;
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
                Err(_) => {
                    rollback_op(inner, &op);
                    inner.stats.failed_ops += 1;
                    completed += 1;
                    continue;
                }
            }
        }
        if !op_still_valid(inner, &op) {
            rollback_op(inner, &op);
            inner.stats.failed_ops += 1;
            completed += 1;
            continue;
        }
        complete_op(inner, &op);
        completed += 1;
    }
    inner.pending_ops.append(&mut remaining);
    completed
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
    let backend = inner.backend();
    match &op.kind {
        PendingKind::PromoteHbm {
            page_id,
            hbm_slot,
            install_ram_slot,
            ..
        } => {
            let _ = backend.deallocate(MemoryTier::Hbm, *hbm_slot);
            inner.usage.hbm -= bytes;
            if let Some(rs) = install_ram_slot {
                let _ = backend.deallocate(MemoryTier::HostRam, *rs);
                inner.usage.ram -= bytes;
            }
            clear_pending(inner, *page_id);
        }
        PendingKind::PromoteRam {
            page_id, ram_slot, ..
        }
        | PendingKind::PromoteRamStore {
            page_id, ram_slot, ..
        } => {
            let _ = backend.deallocate(MemoryTier::HostRam, *ram_slot);
            inner.usage.ram -= bytes;
            clear_pending(inner, *page_id);
        }
        PendingKind::SpillStore {
            page_id,
            store_page,
        } => {
            if let Some(store) = inner.store.as_ref() {
                let _ = store.free(*store_page);
            }
            inner.usage.store -= bytes;
            clear_pending(inner, *page_id);
        }
        PendingKind::DemoteHbmToRam {
            page_id,
            new_ram_slot,
            ..
        } => {
            let _ = backend.deallocate(MemoryTier::HostRam, *new_ram_slot);
            inner.usage.ram -= bytes;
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

pub(super) fn complete_op(inner: &mut Inner, op: &PendingOp) {
    let bytes = inner.page_bytes;
    let backend = inner.backend();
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
            let _ = backend.deallocate(MemoryTier::Hbm, *hbm_slot);
            inner.usage.hbm -= bytes;
            if let Some(old) = old_ram_slot {
                let _ = backend.deallocate(MemoryTier::HostRam, *old);
                inner.usage.ram -= bytes;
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
            let _ = backend.deallocate(MemoryTier::Hbm, *hbm_slot);
            inner.usage.hbm -= bytes;
            let page = inner.pages.get_mut(page_id).expect("validated");
            page.hbm = None;
            page.pending = false;
            inner.stats.hbm_generation_bumps += 1;
            bump_generation(page, &mut inner.stats);
            page.recompute_state();
        }
        PendingKind::FreeRam { page_id, ram_slot } => {
            let _ = backend.deallocate(MemoryTier::HostRam, *ram_slot);
            inner.usage.ram -= bytes;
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
            if let Some(store) = inner.store.as_ref() {
                let _ = store.free(*store_page);
            }
            inner.usage.store -= bytes;
            let page = inner.pages.get_mut(page_id).expect("validated");
            page.store = None;
            page.pending = false;
            bump_generation(page, &mut inner.stats);
            page.recompute_state();
        }
    }
}
