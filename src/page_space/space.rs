//! Low-level fixed-page backing, lease/refcount, epoch reclamation and
//! allocator state. All public PageSpace methods that need WAL/undo/quota
//! coordination live in `store.rs`; this module keeps the memory-safety core
//! compact and auditable.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::metrics::Metrics;
use super::store::StoreShared;
use super::{PageClass, PageError, PageId, PageLeaseMode, PageSpaceStats};

pub(crate) const STATE_FREE: u8 = 0;
pub(crate) const STATE_ALLOCATED: u8 = 1;
pub(crate) const STATE_RETIRED: u8 = 2;

const ACCESS_WRITER: u32 = 1 << 31;
const ACCESS_FREE_LOCK: u32 = 1 << 30;
const ACCESS_READERS_MASK: u32 = ACCESS_FREE_LOCK - 1;
const EPOCH_SLOTS: usize = 256;

// ---------------------------------------------------------------------------
// Anonymous mmap backing (boxed-slice fallback on non-Unix)
// ---------------------------------------------------------------------------

pub(crate) struct PageBacking {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: the backing region is owned by PageBacking, page access is
// synchronized by per-page access bitfields, and the mapping is immutable in
// address/length until Drop.
unsafe impl Send for PageBacking {}
unsafe impl Sync for PageBacking {}

impl PageBacking {
    fn new(len: usize) -> Result<Self, PageError> {
        if len == 0 || len > isize::MAX as usize {
            return Err(PageError::InvalidCapacity(format!(
                "backing length {len} out of range"
            )));
        }
        #[cfg(unix)]
        {
            // SAFETY: anonymous private mapping; checked non-zero length.
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                )
            };
            if ptr == libc::MAP_FAILED {
                return Err(PageError::Io(std::io::Error::last_os_error()));
            }
            Ok(Self {
                ptr: ptr.cast::<u8>(),
                len,
            })
        }
        #[cfg(not(unix))]
        {
            let mut v = vec![0u8; len].into_boxed_slice();
            let ptr = v.as_mut_ptr();
            std::mem::forget(v);
            Ok(Self { ptr, len })
        }
    }

    #[inline(always)]
    fn ptr(&self) -> *mut u8 {
        self.ptr
    }

    #[inline(always)]
    fn len(&self) -> usize {
        self.len
    }
}

impl Drop for PageBacking {
    fn drop(&mut self) {
        if self.len == 0 {
            return;
        }
        #[cfg(unix)]
        {
            // SAFETY: mapping came from mmap with the same pointer and length.
            unsafe {
                libc::munmap(self.ptr.cast(), self.len);
            }
        }
        #[cfg(not(unix))]
        {
            // SAFETY: reconstructed from the leaked Box<[u8]> allocation.
            unsafe {
                let slice = std::ptr::slice_from_raw_parts_mut(self.ptr, self.len);
                drop(Box::from_raw(slice));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Epoch tracker
// ---------------------------------------------------------------------------

pub(crate) struct EpochTracker {
    current: AtomicU64,
    slots: Box<[AtomicU64]>,
    active_count: AtomicU32,
}

impl EpochTracker {
    fn new() -> Self {
        let slots = (0..EPOCH_SLOTS)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            current: AtomicU64::new(2),
            slots,
            active_count: AtomicU32::new(0),
        }
    }

    fn pin(&self) -> (usize, u64) {
        loop {
            let epoch = self.current.load(Ordering::Acquire);
            for (slot, cell) in self.slots.iter().enumerate() {
                if cell
                    .compare_exchange(0, epoch, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    self.active_count.fetch_add(1, Ordering::AcqRel);
                    return (slot, epoch);
                }
            }
            std::thread::yield_now();
        }
    }

    fn release(&self, slot: usize) {
        if let Some(cell) = self.slots.get(slot) {
            cell.store(0, Ordering::Release);
            self.active_count.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Advance the epoch and return the epoch being retired.  Readers that
    /// pinned at or before the returned epoch block reclamation.
    fn retire_epoch(&self) -> u64 {
        self.current.fetch_add(1, Ordering::AcqRel)
    }

    /// True when no active guard pins an epoch <= `retire_epoch`.
    fn can_reclaim(&self, retire_epoch: u64) -> bool {
        if self.active_count.load(Ordering::Acquire) == 0 {
            return true;
        }
        for cell in self.slots.iter() {
            let epoch = cell.load(Ordering::Acquire);
            if epoch != 0 && epoch <= retire_epoch {
                return false;
            }
        }
        true
    }
}

/// RAII epoch guard. While any guard pinned before a page retirement is alive,
/// retired pages stay in the pending list and are not reused. Dropping the
/// last blocking guard attempts immediate reclamation.
pub struct EpochGuard {
    shared: Arc<StoreShared>,
    inner: Arc<SpaceInner>,
    slot: usize,
    epoch: u64,
}

impl EpochGuard {
    /// Epoch captured when the guard was pinned.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Borrow the owning space.
    pub fn space(&self) -> crate::page_space::PageSpace {
        crate::page_space::PageSpace {
            shared: self.shared.clone(),
            inner: self.inner.clone(),
        }
    }
}

impl Drop for EpochGuard {
    fn drop(&mut self) {
        self.inner.epochs.release(self.slot);
        let _ = self.inner.reclaim();
    }
}

// ---------------------------------------------------------------------------
// Per-page metadata and access synchronization
// ---------------------------------------------------------------------------

pub(crate) struct PageMeta {
    pub(crate) state: AtomicU8,
    pub(crate) generation: AtomicU64,
    /// Monotonic high-water mark per slot; never decreases, even on rollback,
    /// so an id handed out then rolled back can never become valid again.
    pub(crate) generation_seq: AtomicU64,
    access: AtomicU32,
    lease_count: AtomicU32,
}

impl PageMeta {
    fn new() -> Self {
        Self {
            state: AtomicU8::new(STATE_FREE),
            generation: AtomicU64::new(0),
            generation_seq: AtomicU64::new(0),
            access: AtomicU32::new(0),
            lease_count: AtomicU32::new(0),
        }
    }

    #[inline]
    fn try_acquire_reader(&self) -> bool {
        loop {
            let cur = self.access.load(Ordering::Acquire);
            if cur & (ACCESS_WRITER | ACCESS_FREE_LOCK) != 0 {
                return false;
            }
            let readers = cur & ACCESS_READERS_MASK;
            if readers == ACCESS_READERS_MASK {
                return false;
            }
            if self
                .access
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }

    #[inline]
    fn release_reader(&self) {
        self.access.fetch_sub(1, Ordering::Release);
    }

    #[inline]
    fn try_acquire_writer(&self) -> bool {
        self.access
            .compare_exchange(0, ACCESS_WRITER, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    #[inline]
    fn release_writer(&self) {
        self.access.store(0, Ordering::Release);
    }

    #[inline]
    fn try_lock_free(&self) -> bool {
        self.access
            .compare_exchange(0, ACCESS_FREE_LOCK, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    #[inline]
    fn unlock_free(&self) {
        self.access.store(0, Ordering::Release);
    }
}

struct RetiredEntry {
    index: u32,
    retire_epoch: u64,
}

struct SpaceState {
    free_list: VecDeque<u32>,
    next_unused: u32,
    retired: VecDeque<RetiredEntry>,
}

// ---------------------------------------------------------------------------
// SpaceInner
// ---------------------------------------------------------------------------

/// Generation sequences per page plus `(index, generation, bytes)` for every
/// currently allocated page, used by snapshot/export and restore.
pub(crate) type SpaceSnapshot = (Vec<u64>, Vec<(u32, u64, Vec<u8>)>);

pub(crate) struct SpaceInner {
    pub(crate) namespace: Arc<str>,
    pub(crate) name: Arc<str>,
    pub(crate) class: PageClass,
    pub(crate) page_size: usize,
    pub(crate) capacity: u32,
    pub(crate) dropped: AtomicBool,
    backing: PageBacking,
    metas: Box<[PageMeta]>,
    state: Mutex<SpaceState>,
    epochs: EpochTracker,
    stat_allocated: AtomicU32,
    stat_retired: AtomicU32,
    stat_leased_pages: AtomicU32,
    stat_lease_count: AtomicU32,
    stat_total_leases: AtomicU64,
    stat_reclaimed: AtomicU64,
    stat_retired_total: AtomicU64,
    metrics: Arc<Metrics>,
}

impl SpaceInner {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        namespace: Arc<str>,
        name: Arc<str>,
        class: PageClass,
        capacity: u32,
        metrics: Arc<Metrics>,
        generation_seqs: Option<Vec<u64>>,
        allocated: &[(u32, u64, Vec<u8>)],
    ) -> Result<Arc<Self>, PageError> {
        if capacity == 0 {
            return Err(PageError::InvalidCapacity(
                "capacity_pages must be > 0".into(),
            ));
        }
        let page_size = class.size_bytes();
        let total = usize::try_from(capacity)
            .ok()
            .and_then(|c| c.checked_mul(page_size))
            .ok_or_else(|| PageError::InvalidCapacity(format!("capacity {capacity} overflows")))?;
        let backing = PageBacking::new(total)?;
        let metas = (0..capacity)
            .map(|_| PageMeta::new())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let mut state = SpaceState {
            free_list: VecDeque::new(),
            next_unused: 0,
            retired: VecDeque::new(),
        };
        if let Some(seqs) = generation_seqs {
            if seqs.len() != capacity as usize {
                return Err(PageError::Corrupt(format!(
                    "generation table length {} != capacity {capacity}",
                    seqs.len()
                )));
            }
            let mut highest_used = 0u32;
            let mut used_prefix = 0u32;
            for (i, &seq) in seqs.iter().enumerate() {
                metas[i].generation_seq.store(seq, Ordering::Relaxed);
                if seq > 0 {
                    highest_used = highest_used.max(i as u32 + 1);
                }
            }
            // Our allocator uses slots in a growing prefix; preserve that
            // invariant when rebuilding the free list from a snapshot.
            while (used_prefix as usize) < seqs.len() && seqs[used_prefix as usize] > 0 {
                used_prefix += 1;
            }
            state.next_unused = highest_used;
            for i in 0..highest_used {
                if i >= used_prefix {
                    break;
                }
                state.free_list.push_back(i);
            }
        }
        let inner = Arc::new(Self {
            namespace,
            name,
            class,
            page_size,
            capacity,
            dropped: AtomicBool::new(false),
            backing,
            metas,
            state: Mutex::new(state),
            epochs: EpochTracker::new(),
            stat_allocated: AtomicU32::new(0),
            stat_retired: AtomicU32::new(0),
            stat_leased_pages: AtomicU32::new(0),
            stat_lease_count: AtomicU32::new(0),
            stat_total_leases: AtomicU64::new(0),
            stat_reclaimed: AtomicU64::new(0),
            stat_retired_total: AtomicU64::new(0),
            metrics,
        });
        for (index, generation, data) in allocated {
            inner.install_allocated(*index, *generation, data)?;
        }
        Ok(inner)
    }

    #[inline]
    pub(crate) fn meta(&self, index: u32) -> Result<&PageMeta, PageError> {
        self.metas
            .get(index as usize)
            .ok_or_else(|| PageError::InvalidPageId(PageId::new(index, 0)))
    }

    pub(crate) fn validate_id(&self, page: PageId) -> Result<&PageMeta, PageError> {
        let Some(meta) = self.metas.get(page.index() as usize) else {
            return Err(PageError::InvalidPageId(page));
        };
        let current = meta.generation.load(Ordering::Acquire);
        if current != page.generation() {
            return Err(PageError::StaleGeneration {
                page,
                actual: Some(current),
            });
        }
        if meta.state.load(Ordering::Acquire) != STATE_ALLOCATED {
            return Err(PageError::PageNotAllocated(page));
        }
        Ok(meta)
    }

    #[inline]
    fn page_offset(&self, index: u32) -> usize {
        index as usize * self.page_size
    }

    /// SAFETY: caller must hold a valid page access (reader or writer) and
    /// index must be in bounds. The backing region is stable for `&self`.
    #[inline]
    unsafe fn slice_raw(&self, index: u32) -> &[u8] {
        let off = self.page_offset(index);
        debug_assert!(off + self.page_size <= self.backing.len());
        unsafe { std::slice::from_raw_parts(self.backing.ptr().add(off), self.page_size) }
    }

    /// SAFETY: caller must hold the exclusive writer bit for this page.
    ///
    /// The `&mut [u8]` is synthesized from the raw mmap/boxed backing pointer
    /// while `&self` is shared; aliasing is excluded by the per-page access
    /// bitfield (exclusive writer lease), not by Rust borrow checking, so
    /// `clippy::mut_from_ref` is intentionally allowed for this raw accessor.
    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn slice_raw_mut(&self, index: u32) -> &mut [u8] {
        let off = self.page_offset(index);
        debug_assert!(off + self.page_size <= self.backing.len());
        unsafe { std::slice::from_raw_parts_mut(self.backing.ptr().add(off), self.page_size) }
    }

    pub(crate) fn with_page_read<R>(
        &self,
        page: PageId,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<R, PageError> {
        let meta = self.validate_id(page)?;
        loop {
            if meta.try_acquire_reader() {
                if meta.state.load(Ordering::Acquire) != STATE_ALLOCATED
                    || meta.generation.load(Ordering::Acquire) != page.generation()
                {
                    meta.release_reader();
                    return self.validate_id(page).map(|_| unreachable!());
                }
                let slice = unsafe { self.slice_raw(page.index()) };
                let result = f(slice);
                meta.release_reader();
                return Ok(result);
            }
            if meta.lease_count.load(Ordering::Acquire) > 0
                && meta.access.load(Ordering::Acquire) & ACCESS_WRITER != 0
            {
                return Err(PageError::LeaseConflict {
                    page,
                    mode: PageLeaseMode::Read,
                });
            }
            std::thread::yield_now();
        }
    }

    /// Exclusive short-lived write access. Fails `PageLeased` when an explicit
    /// lease exists; otherwise waits for transient readers/writers to finish.
    pub(crate) fn with_page_write<R>(
        &self,
        page: PageId,
        f: impl FnOnce(&mut [u8]) -> R,
    ) -> Result<R, PageError> {
        let meta = self.validate_id(page)?;
        loop {
            let leases = meta.lease_count.load(Ordering::Acquire);
            if leases > 0 {
                return Err(PageError::PageLeased { page, leases });
            }
            if meta.try_acquire_writer() {
                if meta.state.load(Ordering::Acquire) != STATE_ALLOCATED
                    || meta.generation.load(Ordering::Acquire) != page.generation()
                {
                    meta.release_writer();
                    return self.validate_id(page).map(|_| unreachable!());
                }
                let slice = unsafe { self.slice_raw_mut(page.index()) };
                let result = f(slice);
                meta.release_writer();
                return Ok(result);
            }
            std::thread::yield_now();
        }
    }

    /// Run a mutation while a Write lease's exclusive bit is already held.
    pub(crate) fn with_lease_write_raw<R>(&self, index: u32, f: impl FnOnce(&mut [u8]) -> R) -> R {
        let slice = unsafe { self.slice_raw_mut(index) };
        f(slice)
    }

    pub(crate) fn as_lease_slice(&self, index: u32) -> &[u8] {
        unsafe { self.slice_raw(index) }
    }

    fn reclaim_locked(&self, state: &mut SpaceState) -> usize {
        let mut reclaimed = 0usize;
        while let Some(front) = state.retired.front() {
            if !self.epochs.can_reclaim(front.retire_epoch) {
                break;
            }
            let entry = state.retired.pop_front().expect("front exists");
            let meta = &self.metas[entry.index as usize];
            if meta.state.load(Ordering::Acquire) == STATE_RETIRED {
                meta.state.store(STATE_FREE, Ordering::Release);
                state.free_list.push_back(entry.index);
                self.stat_retired.fetch_sub(1, Ordering::AcqRel);
                self.stat_reclaimed.fetch_add(1, Ordering::Relaxed);
                Metrics::inc(&self.metrics.reclaimed_pages, 1);
                reclaimed += 1;
            }
        }
        reclaimed
    }

    pub(crate) fn reclaim(&self) -> usize {
        let mut state = self.state.lock().expect("page space state lock");
        self.reclaim_locked(&mut state)
    }

    /// Allocate a zeroed slot from the free list / unused prefix. Quota and
    /// WAL are handled by the store under its mutation lock.
    pub(crate) fn alloc_slot(&self) -> Result<(u32, u64), PageError> {
        let mut state = self.state.lock().expect("page space state lock");
        self.reclaim_locked(&mut state);
        loop {
            let index = if let Some(index) = state.free_list.pop_front() {
                index
            } else if state.next_unused < self.capacity {
                let index = state.next_unused;
                state.next_unused += 1;
                index
            } else {
                return Err(PageError::OutOfPages {
                    space: self.name.to_string(),
                    capacity: self.capacity,
                });
            };
            let meta = &self.metas[index as usize];
            if meta.state.load(Ordering::Acquire) != STATE_FREE {
                // Lazy skip of entries invalidated by rollback/restore.
                continue;
            }
            let old_seq = meta.generation_seq.load(Ordering::Acquire);
            let seq = old_seq
                .checked_add(1)
                .ok_or_else(|| PageError::Internal("generation counter overflow".into()))?;
            meta.generation_seq.store(seq, Ordering::Release);
            meta.generation.store(seq, Ordering::Release);
            meta.lease_count.store(0, Ordering::Release);
            meta.access.store(0, Ordering::Release);
            meta.state.store(STATE_ALLOCATED, Ordering::Release);
            // Zero the fixed page so reused slots never leak old contents.
            unsafe {
                std::ptr::write_bytes(
                    self.backing.ptr().add(self.page_offset(index)),
                    0,
                    self.page_size,
                );
            }
            self.stat_allocated.fetch_add(1, Ordering::AcqRel);
            return Ok((index, seq));
        }
    }

    /// Retire an allocated slot (requires no active data access/lease).
    pub(crate) fn free_slot(&self, page: PageId) -> Result<(), PageError> {
        let meta = self.validate_id(page)?;
        if !meta.try_lock_free() {
            let leases = meta.lease_count.load(Ordering::Acquire);
            return Err(PageError::PageLeased { page, leases });
        }
        if meta.generation.load(Ordering::Acquire) != page.generation() {
            meta.unlock_free();
            return Err(PageError::StaleGeneration {
                page,
                actual: Some(meta.generation.load(Ordering::Acquire)),
            });
        }
        if meta.state.load(Ordering::Acquire) != STATE_ALLOCATED {
            meta.unlock_free();
            return Err(PageError::PageNotAllocated(page));
        }
        meta.state.store(STATE_RETIRED, Ordering::Release);
        let retire_epoch = self.epochs.retire_epoch();
        let mut state = self.state.lock().expect("page space state lock");
        state.retired.push_back(RetiredEntry {
            index: page.index(),
            retire_epoch,
        });
        self.stat_allocated.fetch_sub(1, Ordering::AcqRel);
        self.stat_retired.fetch_add(1, Ordering::AcqRel);
        self.stat_retired_total.fetch_add(1, Ordering::Relaxed);
        // Reclaim immediately if no blocking epoch guard is active. Keep the
        // state lock until FREE_LOCK is released so alloc_slot cannot reuse the
        // slot while the old access lock bit is still set.
        self.reclaim_locked(&mut state);
        meta.unlock_free();
        drop(state);
        Ok(())
    }

    /// Undo an allocation: invalidate the slot and return it to the free list
    /// while keeping the generation high-water mark monotonic (no ABA).
    pub(crate) fn undo_alloc_slot(&self, index: u32, generation: u64) -> Result<(), PageError> {
        let meta = self.meta(index)?;
        if !meta.try_lock_free() {
            return Err(PageError::PageLeased {
                page: PageId::new(index, generation),
                leases: meta.lease_count.load(Ordering::Acquire),
            });
        }
        let state_now = meta.state.load(Ordering::Acquire);
        let gen_now = meta.generation.load(Ordering::Acquire);
        if state_now != STATE_ALLOCATED || gen_now != generation {
            meta.unlock_free();
            return Err(PageError::Internal(format!(
                "undo_alloc_slot mismatch index={index} state={state_now} gen={gen_now} expected={generation}"
            )));
        }
        meta.state.store(STATE_FREE, Ordering::Release);
        let mut state = self.state.lock().expect("page space state lock");
        state.free_list.push_back(index);
        self.stat_allocated.fetch_sub(1, Ordering::AcqRel);
        meta.unlock_free();
        Ok(())
    }

    /// Restore/install an allocated page for rollback, replay or snapshot
    /// loading. `generation` becomes the valid id generation; the per-slot
    /// monotonic high-water mark only grows.
    pub(crate) fn install_allocated(
        &self,
        index: u32,
        generation: u64,
        data: &[u8],
    ) -> Result<(), PageError> {
        if data.len() != self.page_size {
            return Err(PageError::InvalidBufferLen {
                page: PageId::new(index, generation),
                expected: self.page_size,
                actual: data.len(),
            });
        }
        let meta = self.meta(index)?;
        if !meta.try_lock_free() {
            return Err(PageError::PageLeased {
                page: PageId::new(index, generation),
                leases: meta.lease_count.load(Ordering::Acquire),
            });
        }
        let mut state = self.state.lock().expect("page space state lock");
        let prev_state = meta.state.load(Ordering::Acquire);
        if prev_state == STATE_ALLOCATED {
            meta.unlock_free();
            return Err(PageError::Internal(format!(
                "install_allocated: slot {index} already allocated"
            )));
        }
        if prev_state == STATE_RETIRED {
            let before = state.retired.len();
            state.retired.retain(|entry| entry.index != index);
            if state.retired.len() != before {
                self.stat_retired.fetch_sub(1, Ordering::AcqRel);
            }
        }
        meta.generation_seq.fetch_max(generation, Ordering::AcqRel);
        meta.generation.store(generation, Ordering::Release);
        meta.lease_count.store(0, Ordering::Release);
        // Copy bytes while the slot is still published as Free/Retired and the
        // FREE_LOCK bit blocks new readers; only then publish STATE_ALLOCATED.
        unsafe {
            let dst = self.slice_raw_mut(index);
            dst.copy_from_slice(data);
        }
        if index >= state.next_unused {
            state.next_unused = index + 1;
        }
        self.stat_allocated.fetch_add(1, Ordering::AcqRel);
        meta.state.store(STATE_ALLOCATED, Ordering::Release);
        meta.unlock_free();
        Ok(())
    }

    /// Replay-only slot install: zeroes data when no payload is present and
    /// does not check `next_unused` gaps beyond advancing it.
    pub(crate) fn replay_alloc(
        &self,
        index: u32,
        generation: u64,
        data: Option<&[u8]>,
    ) -> Result<(), PageError> {
        let zeros;
        let bytes = match data {
            Some(d) => d,
            None => {
                zeros = vec![0u8; self.page_size];
                zeros.as_slice()
            }
        };
        self.install_allocated(index, generation, bytes)
    }

    pub(crate) fn replay_free(&self, index: u32) -> Result<(), PageError> {
        let meta = self.meta(index)?;
        let mut state = self.state.lock().expect("page space state lock");
        if meta.state.load(Ordering::Acquire) != STATE_ALLOCATED {
            return Err(PageError::Corrupt(format!(
                "WAL PageFree references non-allocated slot {index} in {}/{}",
                self.namespace, self.name
            )));
        }
        meta.state.store(STATE_FREE, Ordering::Release);
        meta.lease_count.store(0, Ordering::Release);
        meta.access.store(0, Ordering::Release);
        state.free_list.push_back(index);
        self.stat_allocated.fetch_sub(1, Ordering::AcqRel);
        Ok(())
    }

    /// Used by savepoint rollback pre-checks. Returns Some(n) when the slot has
    /// an explicit lease or an in-flight page access and must not be rolled
    /// back yet.
    pub(crate) fn active_lease_count_for_rollback(&self, index: u32) -> Option<u32> {
        let meta = self.metas.get(index as usize)?;
        let leases = meta.lease_count.load(Ordering::Acquire);
        let access = meta.access.load(Ordering::Acquire);
        if leases > 0 || access != 0 {
            Some(leases.max(1))
        } else {
            None
        }
    }

    pub(crate) fn snapshot_state(&self) -> SpaceSnapshot {
        let seqs = self
            .metas
            .iter()
            .map(|m| m.generation_seq.load(Ordering::Acquire))
            .collect();
        let mut allocated = Vec::new();
        for (i, meta) in self.metas.iter().enumerate() {
            if meta.state.load(Ordering::Acquire) == STATE_ALLOCATED {
                let generation = meta.generation.load(Ordering::Acquire);
                // Store mutation lock excludes writers; reading raw bytes is safe.
                let data = unsafe { self.slice_raw(i as u32) }.to_vec();
                allocated.push((i as u32, generation, data));
            }
        }
        (seqs, allocated)
    }

    pub(crate) fn stats(&self) -> PageSpaceStats {
        let allocated = self.stat_allocated.load(Ordering::Acquire);
        let retired = self.stat_retired.load(Ordering::Acquire);
        let free = self
            .capacity
            .saturating_sub(allocated)
            .saturating_sub(retired);
        PageSpaceStats {
            class: self.class,
            page_bytes: self.page_size,
            capacity_pages: self.capacity,
            allocated_pages: allocated,
            free_pages: free,
            retired_pages: retired,
            leased_pages: self.stat_leased_pages.load(Ordering::Acquire),
            lease_count: self.stat_lease_count.load(Ordering::Acquire),
            total_leases: self.stat_total_leases.load(Ordering::Relaxed),
            allocated_bytes: u64::from(allocated) * self.page_size as u64,
            capacity_bytes: u64::from(self.capacity) * self.page_size as u64,
            reclaimed_pages: self.stat_reclaimed.load(Ordering::Relaxed),
            retired_total: self.stat_retired_total.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn pin_epoch(self: &Arc<Self>, shared: Arc<StoreShared>) -> EpochGuard {
        let (slot, epoch) = self.epochs.pin();
        EpochGuard {
            shared,
            inner: self.clone(),
            slot,
            epoch,
        }
    }

    pub(crate) fn acquire_lease(
        self: &Arc<Self>,
        shared: Arc<StoreShared>,
        page: PageId,
        mode: PageLeaseMode,
    ) -> Result<PageLease, PageError> {
        let meta = self.validate_id(page)?;
        match mode {
            PageLeaseMode::Read => loop {
                if meta.try_acquire_reader() {
                    if meta.state.load(Ordering::Acquire) != STATE_ALLOCATED
                        || meta.generation.load(Ordering::Acquire) != page.generation()
                    {
                        meta.release_reader();
                        self.validate_id(page)?;
                        unreachable!("validate_id failed after revalidation");
                    }
                    let prev = meta.lease_count.fetch_add(1, Ordering::AcqRel);
                    if prev == 0 {
                        self.stat_leased_pages.fetch_add(1, Ordering::AcqRel);
                        Metrics::inc(&self.metrics.leased_pages, 1);
                    }
                    self.stat_lease_count.fetch_add(1, Ordering::AcqRel);
                    self.stat_total_leases.fetch_add(1, Ordering::Relaxed);
                    Metrics::inc(&self.metrics.total_leases, 1);
                    return Ok(PageLease {
                        shared,
                        inner: self.clone(),
                        index: page.index(),
                        page,
                        mode,
                    });
                }
                if meta.lease_count.load(Ordering::Acquire) > 0
                    && meta.access.load(Ordering::Acquire) & ACCESS_WRITER != 0
                {
                    return Err(PageError::LeaseConflict { page, mode });
                }
                std::thread::yield_now();
            },
            PageLeaseMode::Write => loop {
                if meta.lease_count.load(Ordering::Acquire) > 0 {
                    return Err(PageError::LeaseConflict { page, mode });
                }
                if meta.try_acquire_writer() {
                    if meta.state.load(Ordering::Acquire) != STATE_ALLOCATED
                        || meta.generation.load(Ordering::Acquire) != page.generation()
                    {
                        meta.release_writer();
                        self.validate_id(page)?;
                        unreachable!("validate_id failed after revalidation");
                    }
                    let prev = meta.lease_count.fetch_add(1, Ordering::AcqRel);
                    debug_assert_eq!(prev, 0);
                    self.stat_leased_pages.fetch_add(1, Ordering::AcqRel);
                    Metrics::inc(&self.metrics.leased_pages, 1);
                    self.stat_lease_count.fetch_add(1, Ordering::AcqRel);
                    self.stat_total_leases.fetch_add(1, Ordering::Relaxed);
                    Metrics::inc(&self.metrics.total_leases, 1);
                    return Ok(PageLease {
                        shared,
                        inner: self.clone(),
                        index: page.index(),
                        page,
                        mode,
                    });
                }
                std::thread::yield_now();
            },
        }
    }
}

/// Explicit page lease. Holding a lease keeps the page allocated and its bytes
/// stable: `free` returns `PageLeased`; read leases allow shared access and
/// reject mutations; write leases are exclusive and support `with_bytes_mut`.
pub struct PageLease {
    pub(crate) shared: Arc<StoreShared>,
    pub(crate) inner: Arc<SpaceInner>,
    pub(crate) index: u32,
    pub(crate) page: PageId,
    pub(crate) mode: PageLeaseMode,
}

impl PageLease {
    pub fn id(&self) -> PageId {
        self.page
    }

    pub fn index(&self) -> u32 {
        self.index
    }

    pub fn mode(&self) -> PageLeaseMode {
        self.mode
    }

    pub fn space(&self) -> crate::page_space::PageSpace {
        crate::page_space::PageSpace {
            shared: self.shared.clone(),
            inner: self.inner.clone(),
        }
    }

    /// Zero-copy read view. Read leases are shared/immutable; write leases are
    /// exclusive so no writer can mutate concurrently with `&self`.
    pub fn as_slice(&self) -> &[u8] {
        self.inner.as_lease_slice(self.index)
    }

    /// Borrow the leased page bytes in a closure.
    pub fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        f(self.as_slice())
    }
}

impl Drop for PageLease {
    fn drop(&mut self) {
        let meta = self
            .inner
            .metas
            .get(self.index as usize)
            .expect("lease index in bounds");
        let prev = meta.lease_count.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            self.inner.stat_leased_pages.fetch_sub(1, Ordering::AcqRel);
            Metrics::dec(&self.inner.metrics.leased_pages, 1);
        }
        self.inner.stat_lease_count.fetch_sub(1, Ordering::AcqRel);
        match self.mode {
            PageLeaseMode::Read => meta.release_reader(),
            PageLeaseMode::Write => meta.release_writer(),
        }
    }
}

impl std::fmt::Debug for PageLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageLease")
            .field("page", &self.page)
            .field("mode", &self.mode)
            .finish()
    }
}
