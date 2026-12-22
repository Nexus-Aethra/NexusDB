use std::collections::{HashMap, HashSet};

use crate::types::is_supported_page_size;

use super::key::ChunkKey;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct PageCacheKey {
    pub(super) chunk: ChunkKey,
    pub(super) page_idx: u16,
    pub(super) page_size: u16,
}

pub(super) struct PageEntry {
    pub(super) bytes: Box<[u8]>,
    pub(super) prev: Option<PageCacheKey>,
    pub(super) next: Option<PageCacheKey>,
}

/// Evidence that a chunk has short-lived spatial locality.  Counting distinct
/// page slots avoids promoting a chunk merely because one hot page was briefly
/// evicted from the page tier.
pub(super) struct PromotionCandidate {
    pub(super) seen_pages: HashSet<u16>,
    pub(super) last_seen_epoch: u64,
}

/// O(1) true LRU for the runtime-sized page tier. Keeping this intrusive list here avoids
/// a second cache owner and avoids `VecDeque::retain` on every page hit.
pub(super) struct PageLru {
    pub(super) entries: HashMap<PageCacheKey, PageEntry>,
    pub(super) most_recent: Option<PageCacheKey>,
    pub(super) least_recent: Option<PageCacheKey>,
    pub(super) capacity: usize,
}

impl PageLru {
    const DEFAULT_PAGES: usize = 2048; // 32MiB per shard
    const MIN_PAGES: usize = 64;
    const MAX_PAGES: usize = 16_384;

    pub(super) fn from_env() -> Self {
        let requested = std::env::var("NEXUS_PAGE_CACHE_PAGES")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(Self::DEFAULT_PAGES);
        // Zero is a supported A/B and emergency-disable setting.  It is also
        // useful while tuning the unified cache without changing its callers.
        let capacity = if requested == 0 {
            0
        } else {
            requested.clamp(Self::MIN_PAGES, Self::MAX_PAGES)
        };
        Self::new(capacity)
    }

    pub(super) fn new(capacity: usize) -> Self {
        Self {
            entries: HashMap::with_capacity(capacity),
            most_recent: None,
            least_recent: None,
            capacity,
        }
    }

    pub(super) fn get(&mut self, key: PageCacheKey) -> Option<&[u8]> {
        if !self.entries.contains_key(&key) {
            return None;
        }
        self.promote(key);
        Some(&self.entries.get(&key).expect("page exists").bytes)
    }

    pub(super) fn insert(&mut self, key: PageCacheKey, bytes: &[u8]) {
        debug_assert!(is_supported_page_size(bytes.len()));
        debug_assert_eq!(bytes.len(), key.page_size as usize);
        if self.capacity == 0 {
            return;
        }
        if let Some(entry) = self.entries.get_mut(&key) {
            entry.bytes.copy_from_slice(bytes);
            self.promote(key);
            return;
        }
        if self.entries.len() >= self.capacity
            && let Some(victim) = self.least_recent
        {
            self.remove(victim);
        }
        let mut cached = vec![0u8; bytes.len()].into_boxed_slice();
        cached.copy_from_slice(bytes);
        let old_head = self.most_recent;
        self.entries.insert(
            key,
            PageEntry {
                bytes: cached,
                prev: None,
                next: old_head,
            },
        );
        if let Some(head) = old_head {
            self.entries.get_mut(&head).expect("head exists").prev = Some(key);
        } else {
            self.least_recent = Some(key);
        }
        self.most_recent = Some(key);
    }

    pub(super) fn remove(&mut self, key: PageCacheKey) {
        let Some(entry) = self.entries.remove(&key) else {
            return;
        };
        if let Some(prev) = entry.prev {
            self.entries.get_mut(&prev).expect("prev exists").next = entry.next;
        } else {
            self.most_recent = entry.next;
        }
        if let Some(next) = entry.next {
            self.entries.get_mut(&next).expect("next exists").prev = entry.prev;
        } else {
            self.least_recent = entry.prev;
        }
    }

    pub(super) fn promote(&mut self, key: PageCacheKey) {
        if self.most_recent == Some(key) {
            return;
        }
        let (prev, next) = {
            let entry = self.entries.get(&key).expect("page exists");
            (entry.prev, entry.next)
        };
        if let Some(prev) = prev {
            self.entries.get_mut(&prev).expect("prev exists").next = next;
        }
        if let Some(next) = next {
            self.entries.get_mut(&next).expect("next exists").prev = prev;
        } else {
            self.least_recent = prev;
        }
        let old_head = self.most_recent;
        self.entries.get_mut(&key).expect("page exists").prev = None;
        self.entries.get_mut(&key).expect("page exists").next = old_head;
        if let Some(head) = old_head {
            self.entries.get_mut(&head).expect("head exists").prev = Some(key);
        }
        self.most_recent = Some(key);
    }

    pub(super) fn remove_chunk(&mut self, chunk: ChunkKey) {
        // Runtime chunks have 32..256 slots and may be reused with another
        // page size. Remove exactly the keys that exist instead of assuming a
        // fixed 64-slot address space.
        let keys: Vec<PageCacheKey> = self
            .entries
            .keys()
            .filter(|key| key.chunk == chunk)
            .copied()
            .collect();
        for key in keys {
            self.remove(key);
        }
    }
}
