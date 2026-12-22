use std::collections::HashMap;

use crate::meta_cache::MetaCache;
use crate::types::{DEFAULT_DB_ID, DbId};

// =====================================================================
// VpidAllocator (per-db, T12.7)
// =====================================================================

/// 虚拟页 ID 分配器 (per-db).
///
/// **不变量** (per-db 独立):
/// - next_vpid 单调递增 (永不递减), free list 仅复用
/// - 同一 vpid 不会被分配两次 ("永不重用" 旧解释); free 后再次 alloc 可能命中
/// - 启动后 next_vpid 从 `initial` 开始 (recover 时传最后 max_vpid)
///
/// **多 db 隔离** (T12.7): 不同 db 的 vpid 空间独立 — db=0 的 vpid 0..N 与
/// db=1 的 vpid 0..M 互不干扰. 内部 `HashMap<DbId, VpidState>`.
pub struct VpidAllocator {
    /// per-db 状态.
    states: HashMap<DbId, VpidState>,
    /// 全局默认 initial (单 db 兼容).
    default_initial: u64,
}

/// 单 db 的 vpid 状态.
struct VpidState {
    /// 下一个待分配的 vpid.
    next_vpid: u64,
    /// LIFO free list (Vec 即可, 单线程).
    free: Vec<u64>,
}

impl VpidAllocator {
    /// 单 db 兼容: 创建默认 db=0 状态, initial 给定.
    pub fn new(initial: u64) -> Self {
        let mut states = HashMap::new();
        states.insert(
            DEFAULT_DB_ID,
            VpidState {
                next_vpid: initial,
                free: Vec::new(),
            },
        );
        Self {
            states,
            default_initial: initial,
        }
    }

    /// 创建空 allocator (无默认 db).
    pub fn empty() -> Self {
        Self {
            states: HashMap::new(),
            default_initial: 0,
        }
    }

    /// ⭐ alloc / free compat: 等价 db-aware 默认 db=0 版本.
    /// 分配 vpid (默认 db=0).
    pub fn alloc(&mut self, _meta: &mut MetaCache) -> u64 {
        self.alloc_db(DEFAULT_DB_ID)
    }

    /// 回收 vpid (默认 db=0).
    pub fn free(&mut self, vpid: u64, _meta: &mut MetaCache) {
        self.free_db(DEFAULT_DB_ID, vpid);
    }

    /// 已分配最大 vpid + 1 (默认 db).
    pub fn current(&self) -> u64 {
        self.current_db(DEFAULT_DB_ID)
    }

    /// free list 长度 (默认 db).
    pub fn free_count(&self) -> usize {
        self.free_count_db(DEFAULT_DB_ID)
    }

    // ⭐ db-aware API

    /// ⭐ db-aware alloc.
    pub fn alloc_db(&mut self, db: DbId) -> u64 {
        let state = self.states.entry(db).or_insert_with(|| VpidState {
            next_vpid: self.default_initial,
            free: Vec::new(),
        });
        if let Some(v) = state.free.pop() {
            return v;
        }
        let v = state.next_vpid;
        state.next_vpid += 1;
        v
    }

    /// ⭐ db-aware free.
    pub fn free_db(&mut self, db: DbId, vpid: u64) {
        let state = self.states.entry(db).or_insert_with(|| VpidState {
            next_vpid: self.default_initial,
            free: Vec::new(),
        });
        state.free.push(vpid);
    }

    /// ⭐ db-aware current (next_vpid).
    pub fn current_db(&self, db: DbId) -> u64 {
        self.states
            .get(&db)
            .map(|s| s.next_vpid)
            .unwrap_or(self.default_initial)
    }

    /// ⭐ db-aware free_count.
    pub fn free_count_db(&self, db: DbId) -> usize {
        self.states.get(&db).map(|s| s.free.len()).unwrap_or(0)
    }

    /// ⭐ 测试 helper: 该 db 已分配 vpid 数 (含 free list).
    pub fn total_allocated_db(&self, db: DbId) -> u64 {
        self.current_db(db) // next_vpid 即包含已分配的 + free list 头
    }

    /// ⭐ 设置某个 db 的初始 next_vpid (recover 时用).
    pub fn set_initial_db(&mut self, db: DbId, initial: u64) {
        let state = self.states.entry(db).or_insert_with(|| VpidState {
            next_vpid: initial,
            free: Vec::new(),
        });
        if initial > state.next_vpid {
            state.next_vpid = initial;
        }
    }

    /// ⭐ 测试 helper: 列出所有 db.
    pub fn dbs(&self) -> Vec<DbId> {
        let mut v: Vec<DbId> = self.states.keys().copied().collect();
        v.sort();
        v
    }
}
