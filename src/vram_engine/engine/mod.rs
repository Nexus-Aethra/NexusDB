//! Three-tier virtual page manager: HBM <-> Host RAM <-> Store.
//!
//! Control-plane only.  All methods acquire the engine mutex and are safe to
//! call from multiple threads; the hot GPU path never calls into this module
//! (it reads device-resident pointers/PTEs published by the device adapter).
//!
//! Invariants:
//! * A page mutation (promote/demote/write/mark_dirty/drop/clone) is refused
//!   while the page is leased, pinned, in-use or has an op in flight.
//! * Every async move allocates a fresh destination slot and installs it only
//!   after `poll()` observes the copy fence ready; failures roll back and free
//!   the temporary slot.
//! * Multiple resident memory copies are always identical; content changes
//!   (`write_page`, `mark_dirty`) free the other copies and keep the Store copy
//!   marked stale (`dirty`) until the next spill.
//! * Page generations advance monotonically (never rolled back); demoting or
//!   recycling a copy bumps the page generation and the HBM copy generation.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::page_space::{Durability, PageId};

use super::backend::{CopyRequest, FenceId, FenceStatus, TierBackend};
use super::catalog::Catalog;
use super::pte::{Pte, ready_flags};
use super::store_tier::{StoreTier, StoreTierConfig};
use super::types::{
    CatalogStats, CopyRecord, INVALID_PAGE, MemoryTier, ObjectClass, ObjectDesc, PageKey,
    PageState, TierPageInfo, TierStoreQuota, TierStoreStats, UlaCacheEntry, VramError,
};

mod async_ops;
mod ops;
mod savepoint;
mod tier_move;

use async_ops::poll_locked;
use ops::release_lease_locked;
use ops::{drop_locked, mark_dirty_locked, page_info, read_locked, write_locked};
use savepoint::{cow_clone_locked, create_savepoint_locked, rollback_locked};
use tier_move::{demote_locked, promote_locked};

/// Engine configuration.
#[derive(Clone, Debug)]
pub struct VramEngineConfig {
    /// Fixed logical page size in bytes.  Must match a PageClass when the
    /// Store tier is enabled.
    pub page_bytes: usize,
    pub quota: TierStoreQuota,
    pub store: Option<StoreTierConfig>,
}

impl VramEngineConfig {
    pub fn new(page_bytes: usize) -> Self {
        Self {
            page_bytes,
            quota: TierStoreQuota::default(),
            store: None,
        }
    }

    pub fn with_quota(mut self, quota: TierStoreQuota) -> Self {
        self.quota = quota;
        self
    }

    pub fn with_store(mut self, store: StoreTierConfig) -> Self {
        self.store = Some(store);
        self
    }
}

#[derive(Clone, Copy, Debug)]
struct MemCopy {
    slot: u32,
    generation: u32,
    dirty: bool,
}

#[derive(Clone, Copy, Debug)]
struct StoreCopy {
    page: PageId,
    dirty: bool,
}

#[derive(Clone, Debug)]
struct Page {
    id: u64,
    key: PageKey,
    bytes: usize,
    generation: u32,
    state: PageState,
    hbm: Option<MemCopy>,
    ram: Option<MemCopy>,
    store: Option<StoreCopy>,
    hbm_copy_gen: u32,
    ram_copy_gen: u32,
    lease_count: u32,
    pinned: bool,
    in_use: bool,
    pending: bool,
    fence_retiring: bool,
}

impl Page {
    fn recompute_state(&mut self) {
        if self.pending {
            return;
        }
        self.state = if self.pinned {
            PageState::Pinned
        } else if self.lease_count > 0 || self.in_use || self.fence_retiring {
            PageState::InUse
        } else if self.hbm.is_some() || self.ram.is_some() || self.store.is_some() {
            PageState::Ready
        } else {
            PageState::Reserved
        };
    }

    fn has_copy(&self) -> bool {
        self.hbm.is_some() || self.ram.is_some() || self.store.is_some()
    }
}

#[derive(Clone, Debug)]
enum PendingKind {
    PromoteHbm {
        page_id: u64,
        hbm_slot: u32,
        src_dirty: bool,
        install_ram_slot: Option<u32>,
    },
    PromoteRam {
        page_id: u64,
        ram_slot: u32,
        dirty: bool,
    },
    PromoteRamStore {
        page_id: u64,
        ram_slot: u32,
    },
    SpillStore {
        page_id: u64,
        store_page: PageId,
    },
    DemoteHbmToRam {
        page_id: u64,
        hbm_slot: u32,
        new_ram_slot: u32,
        old_ram_slot: Option<u32>,
        dirty: bool,
    },
    FreeHbm {
        page_id: u64,
        hbm_slot: u32,
    },
    FreeRam {
        page_id: u64,
        ram_slot: u32,
    },
    FreeStore {
        page_id: u64,
        store_page: PageId,
    },
}

#[derive(Clone, Debug)]
struct PendingOp {
    kind: PendingKind,
    /// Page generation captured at begin; a mismatch at completion cancels
    /// the op fail-closed (stale completion).
    page_generation: u32,
    fence: Option<FenceId>,
    staging_bytes: usize,
}

#[derive(Clone, Debug)]
struct PendingRetire {
    page_id: u64,
    generation: u32,
    fence: FenceId,
}

#[derive(Default)]
struct Usage {
    hbm: usize,
    ram: usize,
    store: usize,
    staging: usize,
}

#[derive(Clone, Debug)]
struct MemSnapshot {
    dirty: bool,
    data: Vec<u8>,
}

#[derive(Clone, Debug)]
struct StoreSnapshot {
    dirty: bool,
    data: Vec<u8>,
}

#[derive(Clone, Debug)]
struct PageSnapshot {
    id: u64,
    key: PageKey,
    bytes: usize,
    generation: u32,
    hbm_copy_gen: u32,
    ram_copy_gen: u32,
    hbm: Option<MemSnapshot>,
    ram: Option<MemSnapshot>,
    store: Option<StoreSnapshot>,
}

#[derive(Clone, Debug)]
struct Savepoint {
    id: u64,
    pages: BTreeMap<u64, PageSnapshot>,
}

struct Inner {
    page_bytes: usize,
    quota: TierStoreQuota,
    backend: Arc<dyn TierBackend>,
    store: Option<StoreTier>,
    pages: HashMap<u64, Page>,
    key_index: HashMap<PageKey, u64>,
    next_page_id: u64,
    catalog: Catalog,
    next_savepoint_id: u64,
    savepoints: Vec<Savepoint>,
    pending_ops: Vec<PendingOp>,
    pending_retires: Vec<PendingRetire>,
    orphan_slots: Vec<(MemoryTier, u32)>,
    orphan_store_pages: Vec<PageId>,
    last_poll_error: Option<String>,
    stats: TierStoreStats,
    usage: Usage,
}

impl Inner {
    fn backend(&self) -> Arc<dyn TierBackend> {
        self.backend.clone()
    }
}

/// The virtual-VRAM engine: logical page authority, residency catalog and
/// three-tier manager (HBM <-> Host RAM <-> Store).
pub struct VramEngine {
    inner: Mutex<Inner>,
}

impl VramEngine {
    pub fn new(config: VramEngineConfig, backend: Arc<dyn TierBackend>) -> Result<Self, VramError> {
        if config.page_bytes == 0 {
            return Err(VramError::InvalidArgument("page_bytes must be > 0".into()));
        }
        let store = match &config.store {
            Some(cfg) => Some(StoreTier::open(config.page_bytes, cfg)?),
            None => None,
        };
        Ok(Self {
            inner: Mutex::new(Inner {
                page_bytes: config.page_bytes,
                quota: config.quota,
                backend,
                store,
                pages: HashMap::new(),
                key_index: HashMap::new(),
                next_page_id: 1,
                catalog: Catalog::new(),
                next_savepoint_id: 1,
                savepoints: Vec::new(),
                pending_ops: Vec::new(),
                pending_retires: Vec::new(),
                orphan_slots: Vec::new(),
                orphan_store_pages: Vec::new(),
                last_poll_error: None,
                stats: TierStoreStats::default(),
                usage: Usage::default(),
            }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    // ---- logical page table ------------------------------------------------

    pub fn ensure_page(&self, key: PageKey, bytes: usize) -> Result<TierPageInfo, VramError> {
        let mut g = self.lock();
        if bytes != g.page_bytes {
            return Err(VramError::InvalidArgument(format!(
                "page bytes {bytes} must equal engine page_bytes {}",
                g.page_bytes
            )));
        }
        if let Some(id) = g.key_index.get(&key).copied()
            && let Some(page) = g.pages.get(&id)
        {
            return Ok(page_info(page));
        }
        let id = g.next_page_id;
        g.next_page_id = g.next_page_id.saturating_add(1);
        let page = Page {
            id,
            key,
            bytes,
            generation: 1,
            state: PageState::Reserved,
            hbm: None,
            ram: None,
            store: None,
            hbm_copy_gen: 0,
            ram_copy_gen: 0,
            lease_count: 0,
            pinned: false,
            in_use: false,
            pending: false,
            fence_retiring: false,
        };
        let info = page_info(&page);
        g.pages.insert(id, page);
        g.key_index.insert(key, id);
        Ok(info)
    }

    pub fn lookup_page(&self, key: &PageKey) -> Result<TierPageInfo, VramError> {
        let g = self.lock();
        let id = g.key_index.get(key).copied().ok_or(VramError::NotFound)?;
        let page = g.pages.get(&id).ok_or(VramError::NotFound)?;
        Ok(page_info(page))
    }

    pub fn page_info(&self, page_id: u64) -> Result<TierPageInfo, VramError> {
        let g = self.lock();
        let page = g.pages.get(&page_id).ok_or(VramError::NotFound)?;
        Ok(page_info(page))
    }

    pub fn ula_cache_entry(&self, page_id: u64) -> Result<UlaCacheEntry, VramError> {
        let g = self.lock();
        let page = g.pages.get(&page_id).ok_or(VramError::NotFound)?;
        let hbm = page.hbm.map_or(CopyRecord::default(), |c| CopyRecord {
            present: true,
            slot: c.slot,
            generation: c.generation as u64,
            dirty: c.dirty,
        });
        let host_ram = page.ram.map_or(CopyRecord::default(), |c| CopyRecord {
            present: true,
            slot: c.slot,
            generation: c.generation as u64,
            dirty: c.dirty,
        });
        let store = page.store.map_or(CopyRecord::default(), |s| CopyRecord {
            present: true,
            slot: s.page.index(),
            generation: s.page.generation(),
            dirty: s.dirty,
        });
        Ok(UlaCacheEntry {
            page_id: page.id,
            key: page.key,
            generation: page.generation,
            hbm,
            host_ram,
            store,
        })
    }

    pub fn page_generation(&self, page_id: u64) -> Result<u32, VramError> {
        let g = self.lock();
        g.pages
            .get(&page_id)
            .map(|p| p.generation)
            .ok_or(VramError::NotFound)
    }

    pub fn page_state(&self, page_id: u64) -> Result<PageState, VramError> {
        let g = self.lock();
        g.pages
            .get(&page_id)
            .map(|p| p.state)
            .ok_or(VramError::NotFound)
    }

    /// Build the active HBM PTE for `page_id` (fail-closed if not in HBM).
    pub fn hbm_pte(&self, page_id: u64) -> Result<Pte, VramError> {
        let g = self.lock();
        let page = g.pages.get(&page_id).ok_or(VramError::NotFound)?;
        if page.pending || page.fence_retiring {
            return Err(VramError::Busy);
        }
        let Some(hbm) = page.hbm else {
            return Err(VramError::Unmapped);
        };
        let flags = ready_flags(hbm.dirty, page.pinned || page.lease_count > 0);
        Ok(Pte::new(
            hbm.slot,
            hbm.generation,
            page.key.kind.as_u32(),
            flags,
        ))
    }

    pub fn drop_page(&self, page_id: u64) -> Result<(), VramError> {
        let mut g = self.lock();
        let result = drop_locked(&mut g, page_id);
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    // ---- content write / read / dirty --------------------------------------

    pub fn write_page(
        &self,
        page_id: u64,
        expected_generation: Option<u32>,
        data: &[u8],
    ) -> Result<TierPageInfo, VramError> {
        let mut g = self.lock();
        let result = write_locked(&mut g, page_id, expected_generation, data);
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    pub fn read_page(
        &self,
        page_id: u64,
        expected_generation: Option<u32>,
        dst: &mut [u8],
    ) -> Result<(), VramError> {
        let g = self.lock();
        read_locked(&g, page_id, expected_generation, dst)
    }

    pub fn mark_dirty(
        &self,
        page_id: u64,
        tier: MemoryTier,
        expected_generation: Option<u32>,
    ) -> Result<TierPageInfo, VramError> {
        let mut g = self.lock();
        let result = mark_dirty_locked(&mut g, page_id, tier, expected_generation);
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    // ---- tier movement -----------------------------------------------------

    pub fn promote_page(
        &self,
        page_id: u64,
        target: MemoryTier,
    ) -> Result<TierPageInfo, VramError> {
        let mut g = self.lock();
        let result = promote_locked(&mut g, page_id, target);
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    pub fn demote_page(
        &self,
        page_id: u64,
        from_tier: MemoryTier,
    ) -> Result<TierPageInfo, VramError> {
        let mut g = self.lock();
        let result = demote_locked(&mut g, page_id, from_tier);
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    /// Complete ready async moves and fence-bound retirements.  Returns the
    /// number of pending operations removed (completed or failed).
    pub fn poll(&self) -> usize {
        let mut g = self.lock();
        poll_locked(&mut g)
    }

    /// Consume the most recent asynchronous retire/copy failure observed by
    /// [`Self::poll`].  The C ABI surfaces this through `last_error`.
    pub fn take_poll_error(&self) -> Option<String> {
        self.lock().last_poll_error.take()
    }

    // ---- leases / protection ----------------------------------------------

    pub fn acquire_lease(&self, page_id: u64) -> Result<u32, VramError> {
        let mut g = self.lock();
        let result = (|| {
            let page = g.pages.get_mut(&page_id).ok_or(VramError::NotFound)?;
            if page.pending || page.fence_retiring {
                return Err(VramError::Busy);
            }
            if !page.has_copy() {
                return Err(VramError::Unmapped);
            }
            page.lease_count = page.lease_count.saturating_add(1);
            page.recompute_state();
            let generation = page.generation;
            g.stats.lease_calls += 1;
            Ok(generation)
        })();
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    pub fn release_lease(
        &self,
        page_id: u64,
        generation: u32,
        compute_fence: Option<FenceId>,
    ) -> Result<(), VramError> {
        let mut g = self.lock();
        release_lease_locked(&mut g, page_id, generation, compute_fence)
    }

    pub fn pin_page(&self, page_id: u64) -> Result<TierPageInfo, VramError> {
        let mut g = self.lock();
        let result = (|| {
            let page = g.pages.get_mut(&page_id).ok_or(VramError::NotFound)?;
            if page.pending {
                return Err(VramError::Busy);
            }
            page.pinned = true;
            page.recompute_state();
            Ok(page_info(page))
        })();
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    pub fn unpin_page(&self, page_id: u64) -> Result<TierPageInfo, VramError> {
        let mut g = self.lock();
        let result = (|| {
            let page = g.pages.get_mut(&page_id).ok_or(VramError::NotFound)?;
            page.pinned = false;
            page.recompute_state();
            Ok(page_info(page))
        })();
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    pub fn set_in_use(&self, page_id: u64, in_use: bool) -> Result<TierPageInfo, VramError> {
        let mut g = self.lock();
        let result = (|| {
            let page = g.pages.get_mut(&page_id).ok_or(VramError::NotFound)?;
            if in_use && page.pending {
                return Err(VramError::Busy);
            }
            page.in_use = in_use;
            page.recompute_state();
            Ok(page_info(page))
        })();
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    // ---- savepoints / COW --------------------------------------------------

    pub fn create_savepoint(&self) -> Result<u64, VramError> {
        let mut g = self.lock();
        let result = create_savepoint_locked(&mut g);
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    pub fn rollback_to_savepoint(&self, savepoint_id: u64) -> Result<(), VramError> {
        let mut g = self.lock();
        let result = rollback_locked(&mut g, savepoint_id);
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    pub fn release_savepoint(&self, savepoint_id: u64) -> Result<(), VramError> {
        let mut g = self.lock();
        let idx = g
            .savepoints
            .iter()
            .position(|s| s.id == savepoint_id)
            .ok_or(VramError::NotFound);
        match idx {
            Ok(idx) => {
                g.savepoints.remove(idx);
                Ok(())
            }
            Err(err) => {
                g.stats.failed_ops += 1;
                Err(err)
            }
        }
    }

    pub fn cow_clone_page(&self, page_id: u64) -> Result<u64, VramError> {
        let mut g = self.lock();
        let result = cow_clone_locked(&mut g, page_id);
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    // ---- quota / stats / store lifecycle ----------------------------------

    pub fn quota(&self) -> TierStoreQuota {
        self.lock().quota
    }

    pub fn set_quota(&self, quota: TierStoreQuota) -> Result<(), VramError> {
        let mut g = self.lock();
        let result = (|| {
            for (tier, used, limit) in [
                (MemoryTier::Hbm, g.usage.hbm, quota.hbm_bytes_limit),
                (MemoryTier::HostRam, g.usage.ram, quota.host_ram_bytes_limit),
                (MemoryTier::Store, g.usage.store, quota.store_bytes_limit),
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
            if quota.pinned_staging_bytes > 0 && g.usage.staging > quota.pinned_staging_bytes {
                return Err(VramError::QuotaExceeded {
                    tier: None,
                    used: g.usage.staging,
                    requested: 0,
                    limit: quota.pinned_staging_bytes,
                });
            }
            g.quota = quota;
            Ok(())
        })();
        if result.is_err() {
            g.stats.failed_ops += 1;
        }
        result
    }

    pub fn stats(&self) -> TierStoreStats {
        let g = self.lock();
        let mut out = g.stats;
        out.pages = g.pages.len() as u64;
        out.hbm_pages = g.pages.values().filter(|p| p.hbm.is_some()).count() as u64;
        out.host_ram_pages = g.pages.values().filter(|p| p.ram.is_some()).count() as u64;
        out.store_pages = g.pages.values().filter(|p| p.store.is_some()).count() as u64;
        out.pinned_staging_bytes = g.usage.staging;
        out
    }

    /// Flush the Store tier (Relaxed durability explicit persistence point).
    pub fn flush_store(&self) -> Result<(), VramError> {
        let g = self.lock();
        match &g.store {
            Some(store) => store.flush(),
            None => Err(VramError::Unsupported),
        }
    }

    /// Checkpoint the Store tier (atomic snapshot + WAL truncate).
    pub fn checkpoint_store(&self) -> Result<(), VramError> {
        let g = self.lock();
        match &g.store {
            Some(store) => store.checkpoint(),
            None => Err(VramError::Unsupported),
        }
    }

    pub fn store_durability(&self) -> Option<Durability> {
        self.lock().store.as_ref().map(|s| s.durability())
    }

    // ---- residency catalog -------------------------------------------------

    pub fn register_object(&self, desc: ObjectDesc) -> Result<u64, VramError> {
        self.lock().catalog.register(desc)
    }

    pub fn update_object(&self, desc: ObjectDesc) -> Result<(), VramError> {
        self.lock().catalog.update(desc)
    }

    pub fn lookup_object(&self, object_id: u64) -> Result<ObjectDesc, VramError> {
        self.lock().catalog.lookup(object_id)
    }

    pub fn find_object(&self, class: ObjectClass, session_id: u32, layer: u32) -> Option<u64> {
        self.lock().catalog.find(class, session_id, layer)
    }

    pub fn remove_object(&self, object_id: u64) -> Result<(), VramError> {
        self.lock().catalog.remove(object_id)
    }

    pub fn plan_residency(&self) -> Result<(), VramError> {
        self.lock().catalog.plan()
    }

    pub fn catalog_stats(&self) -> CatalogStats {
        self.lock().catalog.stats()
    }
}

impl Drop for VramEngine {
    fn drop(&mut self) {
        let mut g = self.lock();
        let backend = g.backend.clone();
        let pages = std::mem::take(&mut g.pages);
        for (_, page) in pages {
            if let Some(c) = page.hbm {
                let _ = backend.deallocate(MemoryTier::Hbm, c.slot);
            }
            if let Some(c) = page.ram {
                let _ = backend.deallocate(MemoryTier::HostRam, c.slot);
            }
            if let Some(s) = page.store
                && let Some(store) = g.store.as_ref()
            {
                let _ = store.free(s.page);
            }
        }
        let ops = std::mem::take(&mut g.pending_ops);
        for op in ops {
            match op.kind {
                PendingKind::PromoteHbm {
                    hbm_slot,
                    install_ram_slot,
                    ..
                } => {
                    let _ = backend.deallocate(MemoryTier::Hbm, hbm_slot);
                    if let Some(rs) = install_ram_slot {
                        let _ = backend.deallocate(MemoryTier::HostRam, rs);
                    }
                }
                PendingKind::PromoteRam { ram_slot, .. }
                | PendingKind::PromoteRamStore { ram_slot, .. } => {
                    let _ = backend.deallocate(MemoryTier::HostRam, ram_slot);
                }
                PendingKind::DemoteHbmToRam { new_ram_slot, .. } => {
                    let _ = backend.deallocate(MemoryTier::HostRam, new_ram_slot);
                }
                PendingKind::SpillStore { store_page, .. } => {
                    if let Some(store) = g.store.as_ref() {
                        let _ = store.free(store_page);
                    }
                }
                PendingKind::FreeHbm { .. }
                | PendingKind::FreeRam { .. }
                | PendingKind::FreeStore { .. } => {}
            }
        }
        for (tier, slot) in std::mem::take(&mut g.orphan_slots) {
            let _ = backend.deallocate(tier, slot);
        }
        for page in std::mem::take(&mut g.orphan_store_pages) {
            if let Some(store) = g.store.as_ref() {
                let _ = store.free(page);
            }
        }
        if let Some(store) = g.store.as_ref() {
            let _ = store.flush();
        }
        g.pending_retires.clear();
        g.savepoints.clear();
        g.pages.clear();
    }
}
