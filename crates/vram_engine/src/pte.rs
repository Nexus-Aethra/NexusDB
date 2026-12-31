//! Double-buffered active PTE table + generation publish abstraction.
//!
//! Mirrors the device-side page-table contract of shallow-infra-memory
//! (`page_types.hpp` Pte/deviceLookup, `DevicePageTable` double-buffer
//! semantics) in model/backend-agnostic Rust so the vram-engine can manage
//! active mapping generations without embedding a GPU runtime.

use super::types::{INVALID_PAGE, PTE_DIRTY, PTE_LOADING, PTE_PINNED, PTE_VALID, VramError};

/// 16-byte device page-table entry (frozen layout).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Pte {
    pub phys_page: u32,
    pub generation: u32,
    pub flags: u32,
    pub kind: u32,
}

const _: () = assert!(std::mem::size_of::<Pte>() == 16);

impl Default for Pte {
    fn default() -> Self {
        Self {
            phys_page: INVALID_PAGE,
            generation: 0,
            flags: 0,
            kind: 0,
        }
    }
}

impl Pte {
    pub const fn new(phys_page: u32, generation: u32, kind: u32, flags: u32) -> Self {
        Self {
            phys_page,
            generation,
            flags,
            kind,
        }
    }

    pub const fn is_valid(&self) -> bool {
        (self.flags & PTE_VALID) != 0
    }
}

/// Construct a PTE with explicit flags.
pub const fn make_pte(phys_page: u32, generation: u32, kind: u32, flags: u32) -> Pte {
    Pte::new(phys_page, generation, kind, flags)
}

/// Convenience flags for a ready page copy.
pub const fn ready_flags(dirty: bool, pinned: bool) -> u32 {
    let mut f = PTE_VALID;
    if dirty {
        f |= PTE_DIRTY;
    }
    if pinned {
        f |= PTE_PINNED;
    }
    f
}

/// Pure device-side lookup (fail-closed), identical semantics to the C++
/// `deviceLookup` helper.  Returns [`INVALID_PAGE`] when the entry is missing,
/// not VALID, still LOADING, out of range, wrong kind, or stale against the
/// physical page generation array.
pub fn device_lookup(
    table: &[Pte],
    num_logical_pages: u32,
    logical_page: u32,
    page_generations: &[u32],
    num_phys_pages: u32,
    expected_kind: Option<u32>,
) -> u32 {
    if logical_page >= num_logical_pages || (logical_page as usize) >= table.len() {
        return INVALID_PAGE;
    }
    let pte = table[logical_page as usize];
    if (pte.flags & PTE_VALID) == 0 {
        return INVALID_PAGE;
    }
    if (pte.flags & PTE_LOADING) != 0 {
        return INVALID_PAGE;
    }
    if pte.phys_page >= num_phys_pages {
        return INVALID_PAGE;
    }
    if let Some(kind) = expected_kind
        && pte.kind != kind
    {
        return INVALID_PAGE;
    }
    // Empty slice (NULL in C) skips generation checking (matches the C++
    // reference fast path); a non-empty but too-short slice fails closed.
    if !page_generations.is_empty() {
        let Some(page_gen) = page_generations.get(pte.phys_page as usize) else {
            return INVALID_PAGE;
        };
        if *page_gen != pte.generation {
            return INVALID_PAGE;
        }
    }
    pte.phys_page
}

/// Rejection counters (mirror `si_page_table_stats_t`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PteTableStats {
    pub publish_count: u64,
    pub commit_count: u64,
    pub begin_update_calls: u64,
    pub rejected_update_inflight: u64,
    pub rejected_update_pending_commit: u64,
    pub rejected_commit_not_ready: u64,
    pub rejected_commit_fence_pending: u64,
    pub rejected_commit_no_pending: u64,
}

#[derive(Clone, Copy, Debug)]
struct PendingPublish {
    buffer: usize,
    published: bool,
}

/// Double-buffered PTE table with explicit publish/commit generation steps.
///
/// Flow: `begin_update()` copies the active buffer into the inactive buffer,
/// `set_pte()/clear_pte()` edit it, `publish()` marks the upload ready, and
/// `commit_generation(fence_ready)` atomically swaps the active buffer and
/// bumps the active generation once the compute fence is ready.
pub struct DoubleBufferedPteTable {
    buffers: [Vec<Pte>; 2],
    active_index: usize,
    active_generation: u32,
    pending: Option<PendingPublish>,
    stats: PteTableStats,
}

impl DoubleBufferedPteTable {
    pub fn new(num_logical_pages: u32) -> Self {
        let n = num_logical_pages as usize;
        Self {
            buffers: [vec![Pte::default(); n], vec![Pte::default(); n]],
            active_index: 0,
            active_generation: 0,
            pending: None,
            stats: PteTableStats::default(),
        }
    }

    pub fn num_logical_pages(&self) -> u32 {
        self.buffers[0].len() as u32
    }

    pub fn active_generation(&self) -> u32 {
        self.active_generation
    }

    pub fn active_buffer_index(&self) -> usize {
        self.active_index
    }

    /// Active PTE array (what a kernel would read).
    pub fn active_table(&self) -> &[Pte] {
        &self.buffers[self.active_index]
    }

    /// Either the active or inactive PTE array.
    pub fn device_buffer(&self, index: usize) -> Result<&[Pte], VramError> {
        self.buffers
            .get(index)
            .map(Vec::as_slice)
            .ok_or_else(|| VramError::InvalidArgument(format!("invalid buffer index {index}")))
    }

    /// Start editing the inactive buffer (cloned from the active one).
    pub fn begin_update(&mut self) -> Result<(), VramError> {
        self.stats.begin_update_calls += 1;
        if let Some(p) = self.pending {
            if p.published {
                self.stats.rejected_update_pending_commit += 1;
            } else {
                self.stats.rejected_update_inflight += 1;
            }
            return Err(VramError::Busy);
        }
        let inactive = 1 - self.active_index;
        self.buffers[inactive] = self.buffers[self.active_index].clone();
        self.pending = Some(PendingPublish {
            buffer: inactive,
            published: false,
        });
        Ok(())
    }

    pub fn set_pte(&mut self, logical_page: u32, pte: Pte) -> Result<(), VramError> {
        let pending = self.pending.ok_or(VramError::NotReady)?;
        if pending.published {
            return Err(VramError::Busy);
        }
        let buf = &mut self.buffers[pending.buffer];
        let slot = buf.get_mut(logical_page as usize).ok_or_else(|| {
            VramError::InvalidArgument(format!("logical page {logical_page} out of range"))
        })?;
        *slot = pte;
        Ok(())
    }

    pub fn clear_pte(&mut self, logical_page: u32) -> Result<(), VramError> {
        self.set_pte(logical_page, Pte::default())
    }

    /// Mark the inactive buffer upload/publish ready.
    pub fn publish(&mut self) -> Result<(), VramError> {
        let Some(pending) = self.pending else {
            return Err(VramError::NotReady);
        };
        if pending.published {
            return Err(VramError::Busy);
        }
        self.pending = Some(PendingPublish {
            buffer: pending.buffer,
            published: true,
        });
        self.stats.publish_count += 1;
        Ok(())
    }

    /// Atomically swap the active buffer once published and the compute fence
    /// is ready.  Returns the new active generation.
    pub fn commit_generation(&mut self, compute_fence_ready: bool) -> Result<u32, VramError> {
        let Some(pending) = self.pending else {
            self.stats.rejected_commit_no_pending += 1;
            return Err(VramError::NotReady);
        };
        if !pending.published {
            self.stats.rejected_commit_not_ready += 1;
            return Err(VramError::NotReady);
        }
        if !compute_fence_ready {
            self.stats.rejected_commit_fence_pending += 1;
            return Err(VramError::NotReady);
        }
        self.active_index = pending.buffer;
        self.active_generation = self.active_generation.wrapping_add(1);
        self.commit_count_internal();
        self.pending = None;
        Ok(self.active_generation)
    }

    fn commit_count_internal(&mut self) {
        self.stats.commit_count += 1;
    }

    /// Abort an uncommitted update and restore the inactive buffer lazily
    /// (the next `begin_update` clones the active buffer again).
    pub fn cancel_update(&mut self) -> Result<(), VramError> {
        if self.pending.is_none() {
            return Err(VramError::NotReady);
        }
        self.pending = None;
        Ok(())
    }

    pub fn stats(&self) -> PteTableStats {
        self.stats
    }
}
