use std::collections::HashMap;

use crate::types::{DEFAULT_DB_ID, DbId, PAGES_PER_CHUNK};

/// 当前 chunk 内空闲 page 索引 LIFO 栈 (per-db, T12.8).
///
/// **设计**:
/// - 当 chunk 内 page 被 COW 替换 (旧 page 不再用), 把旧 page_idx push 进 queue
/// - 新的 PidAllocator 分配时优先调 `pop()` 取, 否则正常 next_page_in_chunk
/// - chunk 切换时清空 (chunk 内的 free page 只在 chunk 内有效)
pub struct FreePageQueue {
    /// per-db 队列.
    states: HashMap<DbId, Vec<u16>>,
}

impl FreePageQueue {
    pub fn new() -> Self {
        Self {
            states: HashMap::new(),
        }
    }

    /// compat: push 到默认 db=0.
    pub fn push(&mut self, page_idx: u16) {
        self.push_db(DEFAULT_DB_ID, page_idx);
    }

    /// compat: pop 默认 db=0.
    pub fn pop(&mut self) -> Option<u16> {
        self.pop_db(DEFAULT_DB_ID)
    }

    /// compat: 默认 db is_empty.
    pub fn is_empty(&self) -> bool {
        self.is_empty_db(DEFAULT_DB_ID)
    }

    /// compat: 默认 db len.
    pub fn len(&self) -> usize {
        self.len_db(DEFAULT_DB_ID)
    }

    /// compat: 清空 (兼容旧 API, 清所有 db).
    pub fn clear(&mut self) {
        self.clear_all();
    }

    // ⭐ db-aware API

    /// ⭐ db-aware push.
    pub fn push_db(&mut self, db: DbId, page_idx: u16) {
        debug_assert!(
            page_idx < PAGES_PER_CHUNK as u16,
            "page_idx must be < 64 (within chunk)"
        );
        self.states.entry(db).or_default().push(page_idx);
    }

    /// ⭐ db-aware pop.
    pub fn pop_db(&mut self, db: DbId) -> Option<u16> {
        self.states.get_mut(&db).and_then(|v| v.pop())
    }

    /// ⭐ db-aware is_empty.
    pub fn is_empty_db(&self, db: DbId) -> bool {
        self.states.get(&db).map(|v| v.is_empty()).unwrap_or(true)
    }

    /// ⭐ db-aware len.
    pub fn len_db(&self, db: DbId) -> usize {
        self.states.get(&db).map(|v| v.len()).unwrap_or(0)
    }

    /// ⭐ 清空所有 db.
    pub fn clear_all(&mut self) {
        self.states.clear();
    }

    /// ⭐ 清空特定 db.
    pub fn clear_db(&mut self, db: DbId) {
        self.states.remove(&db);
    }
}

impl Default for FreePageQueue {
    fn default() -> Self {
        Self::new()
    }
}
