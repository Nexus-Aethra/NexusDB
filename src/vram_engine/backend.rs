//! Injectable HBM / Host-RAM tier backend.
//!
//! The NexusDB vram-engine owns placement/state/generations/quotas; it never
//! talks to HIP, CUDA or any model runtime.  A device adapter (the
//! shallow-infra-memory side) implements [`TierBackend`] and injects it here.
//! Unit tests use [`MockTierBackend`], which models deferred async copies and
//! deterministic failures without any GPU.

use std::collections::HashMap;
use std::sync::Mutex;

use super::types::{MemoryTier, VramError};

/// Opaque fence/event token owned by the backend.
pub type FenceId = u64;

/// Completion state of a fence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FenceStatus {
    Pending,
    Ready,
}

/// One asynchronous copy request between two tier slots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CopyRequest {
    pub src_tier: MemoryTier,
    pub src_slot: u32,
    pub dst_tier: MemoryTier,
    pub dst_slot: u32,
    pub bytes: usize,
}

/// HBM/RAM physical tier backend.
///
/// All methods are control-plane (token boundaries / prefetch scheduling);
/// none may be called from the per-token GPU kernel path.
pub trait TierBackend: Send + Sync {
    fn name(&self) -> &str;

    /// Allocate a slot of `bytes` in `tier` (Hbm or HostRam only).
    fn allocate(&self, tier: MemoryTier, bytes: usize) -> Result<u32, VramError>;
    /// Release a slot previously returned by [`Self::allocate`].
    fn deallocate(&self, tier: MemoryTier, slot: u32) -> Result<(), VramError>;
    /// Copy slot contents into a host buffer (control-plane only).
    fn read_slot(&self, tier: MemoryTier, slot: u32, dst: &mut [u8]) -> Result<(), VramError>;
    /// Copy host bytes into a slot (control-plane only).
    fn write_slot(&self, tier: MemoryTier, slot: u32, src: &[u8]) -> Result<(), VramError>;
    /// Start an asynchronous copy; returns the fence to poll with
    /// [`Self::poll_fence`].  The copy may complete later.
    fn begin_copy(&self, req: CopyRequest) -> Result<FenceId, VramError>;
    /// Non-blocking fence poll.  `Err` means the copy failed and the engine
    /// rolls the pending transition back (fail-closed).
    fn poll_fence(&self, fence: FenceId) -> Result<FenceStatus, VramError>;
}

#[derive(Debug)]
struct PendingCopy {
    req: CopyRequest,
}

#[derive(Default)]
struct MockInner {
    slots: HashMap<(MemoryTier, u32), Vec<u8>>,
    next_slot: HashMap<MemoryTier, u32>,
    pending: HashMap<FenceId, PendingCopy>,
    completed: HashMap<FenceId, bool>,
    failed_begin: bool,
    fail_next_poll_copy: bool,
    fail_next_dealloc: Option<MemoryTier>,
    failed_polls: HashMap<FenceId, String>,
    next_fence: FenceId,
    pub allocations: u64,
    pub deallocations: u64,
    pub read_calls: u64,
    pub write_calls: u64,
    pub copy_calls: u64,
}

/// CPU mock backend used by unit/integration tests and as a reference
/// implementation for the device-adapter contract.
pub struct MockTierBackend {
    inner: Mutex<MockInner>,
    name: String,
    /// Optional deterministic auto-complete: when true `begin_copy` performs
    /// the copy immediately and returns an already-ready fence.  Default is
    /// deferred (caller drives completion).
    auto_complete: bool,
}

impl Default for MockTierBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl MockTierBackend {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(MockInner::default()),
            name: "mock-tier-backend".to_string(),
            auto_complete: false,
        }
    }

    /// Construct a backend that completes every copy immediately (still via
    /// a ready fence, so the caller must call `poll()`).
    pub fn auto_complete() -> Self {
        let mut m = Self::new();
        m.auto_complete = true;
        m
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MockInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Make the next `begin_copy` fail immediately.
    pub fn fail_next_begin_copy(&self) {
        self.lock().failed_begin = true;
    }

    /// Make the next accepted copy report a failed fence on poll.
    pub fn fail_next_copy_on_poll(&self) {
        self.lock().fail_next_poll_copy = true;
    }

    /// Make the next `deallocate` for `tier` fail once (the slot stays live
    /// so a retry can succeed).
    pub fn fail_next_deallocate(&self, tier: MemoryTier) {
        self.lock().fail_next_dealloc = Some(tier);
    }

    /// Complete one pending copy copy-back (FIFO by fence id).
    /// Returns the fence id, or `None` when nothing is pending.
    pub fn complete_next(&self) -> Option<FenceId> {
        let mut g = self.lock();
        let fence = g.pending.keys().min().copied()?;
        g.complete_fence_locked(fence);
        Some(fence)
    }

    /// Complete all currently pending copies.  Returns how many completed.
    pub fn complete_all(&self) -> usize {
        let mut g = self.lock();
        let fences: Vec<FenceId> = g.pending.keys().copied().collect();
        for f in &fences {
            g.complete_fence_locked(*f);
        }
        fences.len()
    }

    /// Mark an arbitrary fence token ready (used for external compute fences
    /// passed to `release_lease`).
    pub fn complete_external_fence(&self, fence: FenceId) {
        self.lock().completed.insert(fence, true);
    }

    /// Mark a fence failed (injected failure for external fences too).
    pub fn fail_external_fence(&self, fence: FenceId, msg: &str) {
        self.lock().failed_polls.insert(fence, msg.to_string());
    }

    /// Pending copy count.
    pub fn pending_fences(&self) -> usize {
        self.lock().pending.len()
    }

    /// Number of live slots in `tier`.
    pub fn live_slots(&self, tier: MemoryTier) -> usize {
        self.lock().slots.keys().filter(|(t, _)| *t == tier).count()
    }

    /// Live bytes in `tier`.
    pub fn live_bytes(&self, tier: MemoryTier) -> usize {
        self.lock()
            .slots
            .iter()
            .filter(|((t, _), _)| *t == tier)
            .map(|(_, v)| v.len())
            .sum()
    }

    /// Debug view of a slot's bytes.
    pub fn slot_contents(&self, tier: MemoryTier, slot: u32) -> Option<Vec<u8>> {
        self.lock().slots.get(&(tier, slot)).cloned()
    }

    /// Allocation / copy counters snapshot.
    pub fn counters(&self) -> (u64, u64, u64) {
        let g = self.lock();
        (g.allocations, g.deallocations, g.copy_calls)
    }
}

impl MockInner {
    fn complete_fence_locked(&mut self, fence: FenceId) {
        let Some(p) = self.pending.remove(&fence) else {
            self.completed.insert(fence, true);
            return;
        };
        let src = self.slots.get(&(p.req.src_tier, p.req.src_slot)).cloned();
        if let Some(src) = src
            && src.len() >= p.req.bytes
            && let Some(dst) = self.slots.get_mut(&(p.req.dst_tier, p.req.dst_slot))
            && dst.len() >= p.req.bytes
        {
            dst[..p.req.bytes].copy_from_slice(&src[..p.req.bytes]);
        }
        self.completed.insert(fence, true);
    }
}

impl TierBackend for MockTierBackend {
    fn name(&self) -> &str {
        &self.name
    }

    fn allocate(&self, tier: MemoryTier, bytes: usize) -> Result<u32, VramError> {
        if tier == MemoryTier::Store {
            return Err(VramError::InvalidArgument(
                "store tier is not a memory backend tier".into(),
            ));
        }
        if bytes == 0 {
            return Err(VramError::InvalidArgument(
                "allocation bytes must be > 0".into(),
            ));
        }
        let mut g = self.lock();
        let next = g.next_slot.entry(tier).or_insert(0);
        let slot = *next;
        *next = next
            .checked_add(1)
            .ok_or_else(|| VramError::Backend("slot id overflow".into()))?;
        g.slots.insert((tier, slot), vec![0u8; bytes]);
        g.allocations += 1;
        Ok(slot)
    }

    fn deallocate(&self, tier: MemoryTier, slot: u32) -> Result<(), VramError> {
        let mut g = self.lock();
        if g.fail_next_dealloc == Some(tier) {
            g.fail_next_dealloc = None;
            return Err(VramError::Backend("injected deallocate failure".into()));
        }
        if g.slots.remove(&(tier, slot)).is_none() {
            return Err(VramError::Backend(format!(
                "double free or unknown slot {slot} in {tier}"
            )));
        }
        g.deallocations += 1;
        Ok(())
    }

    fn read_slot(&self, tier: MemoryTier, slot: u32, dst: &mut [u8]) -> Result<(), VramError> {
        let mut g = self.lock();
        let src = g
            .slots
            .get(&(tier, slot))
            .ok_or_else(|| VramError::Backend(format!("unknown slot {slot} in {tier}")))?;
        if dst.len() != src.len() {
            return Err(VramError::InvalidArgument(format!(
                "read_slot length mismatch: slot {} bytes, dst {} bytes",
                src.len(),
                dst.len()
            )));
        }
        dst.copy_from_slice(src);
        g.read_calls += 1;
        Ok(())
    }

    fn write_slot(&self, tier: MemoryTier, slot: u32, src: &[u8]) -> Result<(), VramError> {
        let mut g = self.lock();
        let dst = g
            .slots
            .get_mut(&(tier, slot))
            .ok_or_else(|| VramError::Backend(format!("unknown slot {slot} in {tier}")))?;
        if dst.len() != src.len() {
            return Err(VramError::InvalidArgument(format!(
                "write_slot length mismatch: slot {} bytes, src {} bytes",
                dst.len(),
                src.len()
            )));
        }
        dst.copy_from_slice(src);
        g.write_calls += 1;
        Ok(())
    }

    fn begin_copy(&self, req: CopyRequest) -> Result<FenceId, VramError> {
        let mut g = self.lock();
        if g.failed_begin {
            g.failed_begin = false;
            return Err(VramError::Backend("injected begin_copy failure".into()));
        }
        if req.src_tier == MemoryTier::Store || req.dst_tier == MemoryTier::Store {
            return Err(VramError::InvalidArgument(
                "backend copies are HBM<->HostRam only".into(),
            ));
        }
        let src = g
            .slots
            .get(&(req.src_tier, req.src_slot))
            .ok_or_else(|| VramError::Backend("copy source slot missing".into()))?;
        let dst = g
            .slots
            .get(&(req.dst_tier, req.dst_slot))
            .ok_or_else(|| VramError::Backend("copy destination slot missing".into()))?;
        if req.bytes == 0 || src.len() < req.bytes || dst.len() < req.bytes {
            return Err(VramError::InvalidArgument(
                "copy request out of slot bounds".into(),
            ));
        }
        g.next_fence = g
            .next_fence
            .checked_add(1)
            .ok_or_else(|| VramError::Backend("fence overflow".into()))?;
        let fence = g.next_fence;
        g.copy_calls += 1;
        if g.fail_next_poll_copy {
            g.fail_next_poll_copy = false;
            g.failed_polls.insert(fence, "injected copy failure".into());
            return Ok(fence);
        }
        if self.auto_complete {
            let pending = PendingCopy { req };
            g.pending.insert(fence, pending);
            g.complete_fence_locked(fence);
        } else {
            g.pending.insert(fence, PendingCopy { req });
        }
        Ok(fence)
    }

    fn poll_fence(&self, fence: FenceId) -> Result<FenceStatus, VramError> {
        let mut g = self.lock();
        if let Some(msg) = g.failed_polls.get(&fence).cloned() {
            g.pending.remove(&fence);
            return Err(VramError::Backend(msg));
        }
        if g.completed.contains_key(&fence) {
            return Ok(FenceStatus::Ready);
        }
        Ok(FenceStatus::Pending)
    }
}
