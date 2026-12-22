use std::sync::Arc;

use super::handles::{PinGuard, PinnedBuffer};
use super::host::HostVectorCache;
use super::state::ChunkState;
use super::types::{BufferDescriptor, TierError, VectorObjectKind};

impl HostVectorCache {
    /// Atomically finds a RAM hit and acquires its pin, closing the race in
    /// which another thread could evict the chunk between lookup and pin.
    pub(crate) fn lookup_and_pin(
        &self,
        descriptor: BufferDescriptor,
    ) -> Result<Option<PinnedBuffer>, TierError> {
        let chunk = descriptor.chunk_id();
        let mut state = self.lock();
        let (bytes, first_pin, len) = {
            let Some(entry) = state.chunks.get_mut(&chunk) else {
                state.misses += 1;
                return Ok(None);
            };
            if entry.descriptor.generation != descriptor.generation {
                return Err(TierError::StaleGeneration {
                    chunk,
                    expected: entry.descriptor.generation,
                    actual: descriptor.generation,
                });
            }
            if entry.descriptor.epoch != descriptor.epoch {
                return Err(TierError::DescriptorConflict { chunk });
            }
            let Some(bytes) = entry.bytes.as_ref().cloned() else {
                entry.misses += 1;
                state.misses += 1;
                return Ok(None);
            };
            entry.hits += 1;
            entry.referenced = true;
            (
                bytes,
                entry.pins == 0 && !entry.mandatory_pin,
                entry.descriptor.len,
            )
        };

        state.hits += 1;
        if first_pin {
            state.check_pin_budget(len)?;
            state.pinned_bytes += len;
        }
        state.chunks.get_mut(&chunk).expect("RAM hit exists").pins += 1;
        if !self.policy.is_clock()
            && let Some(position) = state.order.iter().position(|candidate| *candidate == chunk)
        {
            state.order.remove(position);
            state.order.push_back(chunk);
        }
        drop(state);
        Ok(Some((
            bytes,
            PinGuard {
                cache: self.clone(),
                chunk,
            },
        )))
    }

    /// Inserts already-read bytes, evicting only unpinned chunks.
    pub fn insert<B: Into<Arc<[u8]>>>(
        &self,
        descriptor: BufferDescriptor,
        kind: VectorObjectKind,
        bytes: B,
    ) -> Result<Arc<[u8]>, TierError> {
        self.validate_descriptor(descriptor)?;
        let bytes = bytes.into();
        if bytes.len() != descriptor.len as usize {
            return Err(TierError::InvalidDescriptor(
                "buffer length does not match descriptor",
            ));
        }
        let chunk = descriptor.chunk_id();
        let mut state = self.lock();

        let same_entry = state
            .chunks
            .get(&chunk)
            .is_some_and(|existing| existing.descriptor == descriptor && existing.kind == kind);
        if same_entry {
            if let Some(cached) = state
                .chunks
                .get(&chunk)
                .and_then(|entry| entry.bytes.as_ref())
            {
                return Ok(cached.clone());
            }
        } else if let Some(existing) = state.chunks.get(&chunk) {
            if existing.descriptor.generation > descriptor.generation {
                return Err(TierError::StaleGeneration {
                    chunk,
                    expected: existing.descriptor.generation,
                    actual: descriptor.generation,
                });
            }
            if existing.is_pinned() {
                return Err(TierError::GenerationConflict { chunk });
            }
        }

        let limit = self.host_limit(kind);
        if descriptor.len > limit {
            return Err(TierError::BudgetExceeded {
                kind,
                requested: descriptor.len,
                used: 0,
                limit,
            });
        }

        let (pins, mandatory_pin, hits, misses) = if same_entry {
            let existing = state.chunks.get(&chunk).expect("same chunk exists");
            (
                existing.pins,
                existing.mandatory_pin,
                existing.hits,
                existing.misses,
            )
        } else {
            (0, false, 0, 0)
        };
        let add_mandatory_pin = kind.requires_pin() && !mandatory_pin;
        if add_mandatory_pin {
            state.check_pin_budget(descriptor.len)?;
        }

        if state.chunks.contains_key(&chunk) {
            state.remove_resident(chunk);
        }
        while state.host_bytes(kind).saturating_add(descriptor.len) > limit {
            if !state.evict_one(self.policy.as_ref(), &self.budget) {
                return Err(TierError::BudgetExceeded {
                    kind,
                    requested: descriptor.len,
                    used: state.host_bytes(kind),
                    limit,
                });
            }
        }

        state.chunks.insert(
            chunk,
            ChunkState {
                descriptor,
                kind,
                bytes: Some(bytes.clone()),
                referenced: false,
                pins,
                mandatory_pin: kind.requires_pin(),
                hits,
                misses,
            },
        );
        state.order.push_back(chunk);
        state.clock_hand = state.order.len().saturating_sub(1);
        *state.host_bytes_mut(kind) += descriptor.len;
        if add_mandatory_pin {
            state.pinned_bytes += descriptor.len;
        }
        state.promotions += 1;
        Ok(bytes)
    }
}
