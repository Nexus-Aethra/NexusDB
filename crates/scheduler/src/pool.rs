use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;

/// 任务池容量：网络层默认每 worker 最多 4096 连接（每连接 1 协程），
/// 再预留 64 个 slot 给常驻/后台协程，避免连接协程挤占常驻任务.
pub const POOL_SIZE: usize = 4096 + 64;

/// 单线程 BoxFuture — 不要求 Send, 因为调度器只在自己线程上 poll.
/// 移除 Send 约束后, Future 可以捕获 Rc / &mut 等 !Send 类型.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

pub struct Slot {
    pub future: Option<BoxFuture<'static, ()>>,
    pub cancel_requested: AtomicBool,
    /// ⭐ G0: 低优先级标记 (后台任务如 compact). wave 内排在普通协程之后
    /// 且每 wave 限额 poll, 不占前台请求名额.
    pub low_priority: bool,
}

impl Default for Slot {
    fn default() -> Self {
        Self {
            future: None,
            cancel_requested: AtomicBool::new(false),
            low_priority: false,
        }
    }
}

pub struct Pool {
    slots: Box<[Slot]>,
    free: VecDeque<usize>,
    /// 当前 in-use slot 的紧凑列表 (O(1) swap_remove), 供兜底扫描只遍历真实活跃槽位,
    /// 不再按 0..in_use.max(1024) 扫描空洞.
    active: Vec<usize>,
    /// slot_id -> active 下标; usize::MAX 表示空闲.
    active_pos: Vec<usize>,
    in_use: usize,
}

impl Pool {
    pub fn new() -> Self {
        let slots: Box<[Slot]> = (0..POOL_SIZE)
            .map(|_| Slot::default())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            slots,
            // 活跃 slot 绝不可回绕复用；所有 slot 从 free list 分配。
            free: (0..POOL_SIZE).collect(),
            active: Vec::with_capacity(POOL_SIZE),
            active_pos: vec![usize::MAX; POOL_SIZE],
            in_use: 0,
        }
    }

    /// 分配一个未被活跃 future 占用的 slot。
    ///
    /// 满载时由上层保留 task 在 admission queue 中等待，不能覆盖活跃 future。
    pub fn acquire(&mut self) -> Option<usize> {
        let idx = self.free.pop_front()?;
        debug_assert!(idx < POOL_SIZE);
        debug_assert_eq!(self.active_pos[idx], usize::MAX);
        self.active_pos[idx] = self.active.len();
        self.active.push(idx);
        self.in_use += 1;
        Some(idx)
    }

    pub fn release(&mut self, idx: usize) {
        debug_assert!(idx < POOL_SIZE);
        debug_assert!(self.in_use > 0);
        let pos = self.active_pos[idx];
        if pos != usize::MAX {
            let last = self
                .active
                .pop()
                .expect("active list must contain released slot");
            if pos < self.active.len() {
                self.active[pos] = last;
                self.active_pos[last] = pos;
            }
            self.active_pos[idx] = usize::MAX;
        }
        self.slots[idx].future = None;
        self.slots[idx].low_priority = false;
        // 优先复用刚释放的 slot；它已完成 future/IO 清理，且不影响活跃 slot 的所有权。
        self.free.push_front(idx);
        self.in_use -= 1;
    }

    pub fn slot(&mut self, idx: usize) -> &mut Slot {
        debug_assert!(idx < POOL_SIZE);
        &mut self.slots[idx]
    }

    pub fn in_use(&self) -> usize {
        self.in_use
    }

    pub fn available(&self) -> usize {
        self.free.len()
    }

    pub fn capacity(&self) -> usize {
        POOL_SIZE
    }

    /// 活跃 slot 数量 (= in_use).
    pub fn active_len(&self) -> usize {
        self.active.len()
    }

    /// 按索引访问活跃 slot_id; 越界返回 None.
    pub fn active_slot(&self, index: usize) -> Option<usize> {
        self.active.get(index).copied()
    }

    /// 当前所有活跃 slot_id (顺序不保证与分配顺序一致).
    pub fn active_slots(&self) -> &[usize] {
        &self.active
    }
}

impl Default for Pool {
    fn default() -> Self {
        Self::new()
    }
}
