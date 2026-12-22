use std::collections::HashMap;

use crate::types::{
    DEFAULT_DB_ID, DbId, PAGE_SIZE, PidLocation, offset_to_pid_sized, pages_per_chunk_for,
};

// =====================================================================
// PidAllocator (per-db + per-page-size)
// =====================================================================

/// Physical page id allocator. Each `(db, page_size)` stream owns a
/// homogeneous chunk; when the chunk fills the caller rotates that stream to
/// a fresh/recycled chunk. The legacy 16 KiB stream keeps the old API and
/// on-disk slot semantics.
pub struct PidAllocator {
    states: HashMap<PidStateKey, PidState>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct PidStateKey {
    db: DbId,
    page_size: u16,
}

#[derive(Clone, Copy, Debug)]
struct PidState {
    file_id: u32,
    chunk_idx: u8,
    next_page_in_chunk: u16,
}

impl PidAllocator {
    /// Legacy single-db constructor: initialize the 16 KiB db=0 stream.
    pub fn new(file_id: u32, chunk_idx: u8, next_page: u8) -> Self {
        let mut alloc = Self::empty();
        alloc.set_initial_db(DEFAULT_DB_ID, file_id, chunk_idx, next_page);
        alloc
    }

    /// Create an allocator without any active stream.
    pub fn empty() -> Self {
        Self {
            states: HashMap::new(),
        }
    }

    /// Allocate from the legacy default-db 16 KiB stream.
    pub fn alloc(&mut self) -> Option<PidLocation> {
        self.alloc_db(DEFAULT_DB_ID)
    }

    /// Current legacy default-db state.
    pub fn current(&self) -> (u32, u8, u8) {
        self.current_db(DEFAULT_DB_ID)
    }

    /// Rotate the legacy default-db 16 KiB stream.
    pub fn rotate_to(&mut self, file_id: u32, chunk_idx: u8) {
        self.rotate_to_db(DEFAULT_DB_ID, file_id, chunk_idx);
    }

    /// Legacy db-aware allocation (16 KiB). The old API lazily created a
    /// db=0-style state for any db id; preserve that compatibility here.
    pub fn alloc_db(&mut self, db: DbId) -> Option<PidLocation> {
        let key = PidStateKey {
            db,
            page_size: PAGE_SIZE as u16,
        };
        if !self.states.contains_key(&key) {
            self.rotate_to_for_db_page_size(db, PAGE_SIZE, 0, 0);
        }
        self.alloc_for_db_page_size(db, PAGE_SIZE)
    }

    /// Legacy db-aware current state (16 KiB).
    pub fn current_db(&self, db: DbId) -> (u32, u8, u8) {
        let (file, chunk, next) = self.current_for_db_page_size(db, PAGE_SIZE);
        (file, chunk, next.min(u8::MAX as u16) as u8)
    }

    /// Legacy db-aware rotate (16 KiB).
    pub fn rotate_to_db(&mut self, db: DbId, file_id: u32, chunk_idx: u8) {
        self.rotate_to_for_db_page_size(db, PAGE_SIZE, file_id, chunk_idx);
    }

    /// Legacy recover setter (16 KiB).
    pub fn set_initial_db(&mut self, db: DbId, file_id: u32, chunk_idx: u8, next_page: u8) {
        self.set_initial_for_db_page_size(db, PAGE_SIZE, file_id, chunk_idx, next_page as u16);
    }

    /// Allocate from the default-db stream for a runtime page size.
    pub fn alloc_for_page_size(&mut self, page_size: usize) -> Option<PidLocation> {
        self.alloc_for_db_page_size(DEFAULT_DB_ID, page_size)
    }

    /// Current state for the default-db runtime stream.
    pub fn current_for_page_size(&self, page_size: usize) -> (u32, u8, u16) {
        self.current_for_db_page_size(DEFAULT_DB_ID, page_size)
    }

    /// Rotate the default-db runtime stream.
    pub fn rotate_to_for_page_size(&mut self, page_size: usize, file_id: u32, chunk_idx: u8) {
        self.rotate_to_for_db_page_size(DEFAULT_DB_ID, page_size, file_id, chunk_idx);
    }

    /// Recover setter for a runtime stream.
    pub fn set_initial_for_page_size(
        &mut self,
        page_size: usize,
        file_id: u32,
        chunk_idx: u8,
        next_page: u16,
    ) {
        self.set_initial_for_db_page_size(DEFAULT_DB_ID, page_size, file_id, chunk_idx, next_page);
    }

    /// Allocate from one `(db, page_size)` stream.
    pub fn alloc_for_db_page_size(&mut self, db: DbId, page_size: usize) -> Option<PidLocation> {
        let capacity = pages_per_chunk_for(page_size) as u16;
        let key = PidStateKey {
            db,
            page_size: page_size as u16,
        };
        // Non-legacy streams must be explicitly positioned by recover/rotate.
        // Returning None here prevents the first 4/8/32 KiB allocation from
        // ever landing in chunk 0, which is reserved for the MetaPage.
        let state = self.states.get_mut(&key)?;
        let page = state.next_page_in_chunk;
        if page >= capacity {
            return None;
        }
        state.next_page_in_chunk += 1;
        Some(offset_to_pid_sized(
            state.file_id,
            state.chunk_idx,
            page,
            page_size,
        ))
    }

    /// Current state for one `(db, page_size)` stream.
    pub fn current_for_db_page_size(&self, db: DbId, page_size: usize) -> (u32, u8, u16) {
        let key = PidStateKey {
            db,
            page_size: page_size as u16,
        };
        self.states
            .get(&key)
            .map(|s| (s.file_id, s.chunk_idx, s.next_page_in_chunk))
            .unwrap_or((0, 0, 0))
    }

    /// Rotate one `(db, page_size)` stream to a fresh chunk.
    pub fn rotate_to_for_db_page_size(
        &mut self,
        db: DbId,
        page_size: usize,
        file_id: u32,
        chunk_idx: u8,
    ) {
        let key = PidStateKey {
            db,
            page_size: page_size as u16,
        };
        self.states.insert(
            key,
            PidState {
                file_id,
                chunk_idx,
                next_page_in_chunk: 0,
            },
        );
    }

    /// Recover setter for one `(db, page_size)` stream.
    pub fn set_initial_for_db_page_size(
        &mut self,
        db: DbId,
        page_size: usize,
        file_id: u32,
        chunk_idx: u8,
        next_page: u16,
    ) {
        let key = PidStateKey {
            db,
            page_size: page_size as u16,
        };
        self.states.insert(
            key,
            PidState {
                file_id,
                chunk_idx,
                next_page_in_chunk: next_page,
            },
        );
    }

    /// Highest chunk mentioned by any stream. The pager uses this to seed its
    /// bump high-water mark so new chunks never overlap recovered pages.
    pub fn max_chunk(&self) -> (u32, u8) {
        self.states
            .values()
            .map(|s| (s.file_id, s.chunk_idx))
            .max()
            .unwrap_or((0, 0))
    }

    /// Chunk coordinates that can still receive the next in-place write
    /// (for compact/restart-free exclusion). `next_page=0` is a positioned but
    /// not-yet-written stream and must be included; only full streams rotate
    /// before their next allocation and stop pinning their old chunk.
    pub fn active_chunks(&self) -> Vec<(u32, u8)> {
        self.states
            .iter()
            .filter(|(key, state)| {
                state.next_page_in_chunk < pages_per_chunk_for(key.page_size as usize) as u16
            })
            .map(|(_, state)| (state.file_id, state.chunk_idx))
            .collect()
    }

    /// Ensure the legacy 16 KiB stream can never allocate over the fixed
    /// MetaPage slot without discarding any recovered runtime-size streams.
    pub fn ensure_meta_page_reserved(&mut self) {
        let key = PidStateKey {
            db: DEFAULT_DB_ID,
            page_size: PAGE_SIZE as u16,
        };
        match self.states.get_mut(&key) {
            Some(state) if state.file_id == 0 && state.chunk_idx == 0 => {
                state.next_page_in_chunk = state.next_page_in_chunk.max(1);
            }
            Some(_) => {}
            None => {
                self.states.insert(
                    key,
                    PidState {
                        file_id: 0,
                        chunk_idx: 0,
                        next_page_in_chunk: 1,
                    },
                );
            }
        }
    }

    /// Test helper: list all db ids represented by any stream.
    pub fn dbs(&self) -> Vec<DbId> {
        let mut v: Vec<DbId> = self.states.keys().map(|k| k.db).collect();
        v.sort_unstable();
        v.dedup();
        v
    }
}

// =====================================================================
// FreePageQueue (单线程使用, Vec 即可, 无 Mutex)
// =====================================================================
