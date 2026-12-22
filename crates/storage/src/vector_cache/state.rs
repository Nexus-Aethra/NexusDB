use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use crate::vector::ChunkId;

use super::types::{
    BufferDescriptor, ChunkStats, PlacementPolicy, TierError, VectorBudget, VectorObjectKind,
    VectorPressure,
};

pub(super) struct ChunkState {
    pub(super) descriptor: BufferDescriptor,
    pub(super) kind: VectorObjectKind,
    pub(super) bytes: Option<Arc<[u8]>>,
    pub(super) referenced: bool,
    pub(super) pins: usize,
    pub(super) mandatory_pin: bool,
    pub(super) hits: u64,
    pub(super) misses: u64,
}

impl ChunkState {
    pub(super) fn is_pinned(&self) -> bool {
        self.mandatory_pin || self.pins != 0
    }

    pub(super) fn placement_stats(&self) -> ChunkStats {
        ChunkStats {
            hits: self.hits,
            misses: self.misses,
            resident: self.bytes.is_some(),
            pinned: self.is_pinned(),
            mandatory_pin: self.mandatory_pin,
            kind: self.kind,
        }
    }
}

pub(super) struct CacheState {
    pub(super) chunks: HashMap<ChunkId, ChunkState>,
    /// Clock ring for Clock and least-recent-first queue for LRU.
    pub(super) order: VecDeque<ChunkId>,
    pub(super) clock_hand: usize,
    pub(super) host_vector_bytes: u64,
    pub(super) host_index_bytes: u64,
    pub(super) pinned_bytes: u64,
    pub(super) pin_limit: u64,
    pub(super) hits: u64,
    pub(super) misses: u64,
    pub(super) evictions: u64,
    pub(super) promotions: u64,
}

impl CacheState {
    pub(super) fn pressure(&self, budget: &VectorBudget) -> VectorPressure {
        let total = budget
            .host_vector_cache_bytes
            .saturating_add(budget.host_index_cache_bytes);
        if total == 0 {
            return VectorPressure::Critical;
        }
        let used = self.host_vector_bytes + self.host_index_bytes;
        if used.saturating_mul(100) >= total.saturating_mul(90) {
            VectorPressure::Critical
        } else if used.saturating_mul(100) >= total.saturating_mul(70) {
            VectorPressure::Elevated
        } else {
            VectorPressure::Normal
        }
    }

    pub(super) fn host_bytes(&self, kind: VectorObjectKind) -> u64 {
        if kind.uses_index_budget() {
            self.host_index_bytes
        } else {
            self.host_vector_bytes
        }
    }

    pub(super) fn host_bytes_mut(&mut self, kind: VectorObjectKind) -> &mut u64 {
        if kind.uses_index_budget() {
            &mut self.host_index_bytes
        } else {
            &mut self.host_vector_bytes
        }
    }

    pub(super) fn check_pin_budget(&self, requested: u64) -> Result<(), TierError> {
        if self.pinned_bytes.saturating_add(requested) > self.pin_limit {
            return Err(TierError::PinnedBudgetExceeded {
                requested,
                used: self.pinned_bytes,
                limit: self.pin_limit,
            });
        }
        Ok(())
    }

    pub(super) fn remove_resident(&mut self, chunk: ChunkId) {
        let (kind, len) = {
            let Some(entry) = self.chunks.get_mut(&chunk) else {
                return;
            };
            let Some(bytes) = entry.bytes.take() else {
                return;
            };
            (entry.kind, bytes.len() as u64)
        };
        let used = self.host_bytes(kind);
        *self.host_bytes_mut(kind) = used.saturating_sub(len);
        self.order.retain(|candidate| *candidate != chunk);
    }

    pub(super) fn evict_one<P: PlacementPolicy + ?Sized>(
        &mut self,
        policy: &P,
        budget: &VectorBudget,
    ) -> bool {
        if policy.is_clock() {
            self.evict_clock(policy, budget)
        } else {
            self.evict_lru(policy, budget)
        }
    }

    fn can_evict<P: PlacementPolicy + ?Sized>(
        &self,
        chunk: ChunkId,
        policy: &P,
        budget: &VectorBudget,
    ) -> bool {
        self.chunks.get(&chunk).is_some_and(|entry| {
            !entry.is_pinned() && policy.should_evict(chunk, self.pressure(budget))
        })
    }

    fn evict_lru<P: PlacementPolicy + ?Sized>(
        &mut self,
        policy: &P,
        budget: &VectorBudget,
    ) -> bool {
        let position = (0..self.order.len()).find(|position| {
            let chunk = self.order[*position];
            self.can_evict(chunk, policy, budget)
        });
        let Some(position) = position else {
            return false;
        };
        let chunk = self.order.remove(position).expect("victim position exists");
        self.remove_bytes(chunk);
        self.evictions += 1;
        true
    }

    fn evict_clock<P: PlacementPolicy + ?Sized>(
        &mut self,
        policy: &P,
        budget: &VectorBudget,
    ) -> bool {
        // First pass clears reference bits; the second can evict a chunk that
        // received its second chance.
        let attempts = self.order.len().saturating_mul(2);
        for _ in 0..attempts {
            let len = self.order.len();
            if len == 0 {
                return false;
            }
            let position = self.clock_hand % len;
            let chunk = self.order[position];
            let referenced = self
                .chunks
                .get(&chunk)
                .is_some_and(|entry| entry.referenced);
            if referenced {
                if let Some(entry) = self.chunks.get_mut(&chunk) {
                    entry.referenced = false;
                }
                self.clock_hand = (position + 1) % len;
                continue;
            }
            if !self.can_evict(chunk, policy, budget) {
                self.clock_hand = (position + 1) % len;
                continue;
            }
            self.order.remove(position);
            self.remove_bytes(chunk);
            self.clock_hand = if len == 1 { 0 } else { position % (len - 1) };
            self.evictions += 1;
            return true;
        }
        false
    }

    pub(super) fn remove_bytes(&mut self, chunk: ChunkId) {
        let (kind, len) = {
            let Some(entry) = self.chunks.get_mut(&chunk) else {
                return;
            };
            let Some(bytes) = entry.bytes.take() else {
                return;
            };
            (entry.kind, bytes.len() as u64)
        };
        let used = self.host_bytes(kind);
        *self.host_bytes_mut(kind) = used.saturating_sub(len);
    }
}
