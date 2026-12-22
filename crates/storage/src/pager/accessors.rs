use crate::alloc::{PidAllocator, VpidAllocator};
use crate::chunk_lock::{AcquireResult, ChunkLockMap};
use crate::chunk_lru::{ChunkKey, ChunkList};
use crate::chunk_writer::{ChunkWriter, NowChunks};
use crate::meta_cache::MetaCache;
use crate::pager_tree::TravelTreeGuard;

use super::types::{Pager, TaskId};

impl Pager {
    /// chunk_list 缓存大小 (测试 helper).
    pub fn chunk_cache_len(&self) -> usize {
        self.chunk_list.len()
    }

    /// 暴露 meta_cache (测试 / 高级用法)
    pub fn meta(&mut self) -> &mut MetaCache {
        &mut self.meta
    }

    /// 暴露 nowchunks (测试 / 高级用法)
    pub fn nowchunks(&mut self) -> &mut NowChunks {
        &mut self.nowchunks
    }

    /// 暴露 chunk_list (测试 / 高级用法)
    pub fn chunk_list(&mut self) -> &mut ChunkList {
        &mut self.chunk_list
    }

    /// 暴露 pid_alloc (测试 / 高级用法)
    pub fn pid_alloc(&mut self) -> &mut PidAllocator {
        &mut self.pid_alloc
    }

    /// 暴露 vpid_alloc (测试 / 高级用法)
    pub fn vpid_alloc(&mut self) -> &mut VpidAllocator {
        &mut self.vpid_alloc
    }

    /// 暴露 writer (测试 / 高级用法)
    pub fn writer(&mut self) -> &mut ChunkWriter {
        &mut self.writer
    }

    /// ⭐ 暴露 leaf_cache (btree.rs 读路径优化用 + 测试).
    pub fn leaf_cache(&mut self) -> &mut crate::leaf_cache::LeafCache {
        &mut self.leaf_cache
    }

    /// ⭐ 申请 chunk_lock (DESIGN §3.0). 同步版本立即返回结果.
    ///
    /// 调用场景: Pager 内部 read 流程 / 测试验证 chunk_lock 行为.
    ///
    /// **逻辑**:
    /// 1. chunk_list.contains(chunk_key) → `AlreadyLoaded` (快路径)
    /// 2. 否则调 `chunk_lock.try_acquire(...)` 拿 owner / waiter 角色
    ///
    /// **同步版本**: 不会真触发 wait queue (因为没有 await), 但接口一致, T11
    /// 接 async 时 caller 只需把 `try_acquire` 替换为 `try_acquire.await` 即可.
    pub fn acquire_chunk_lock(&mut self, chunk_key: ChunkKey, task_id: TaskId) -> AcquireResult {
        let already_loaded = self.chunk_list.contains(&chunk_key);
        self.chunk_lock
            .try_acquire(chunk_key, task_id, already_loaded)
    }

    /// ⭐ Owner 完成 IO 后释放 chunk_lock, 唤醒下一个 waiter.
    ///
    /// **调用场景**:
    /// - 同步版本: Pager 加载 chunk 到 chunk_list 后立即调
    /// - 异步版本 (T11): owner 协程在 `io_ops::read.await` 完成后调
    ///
    /// **返回**: 下一个要唤醒的 waiter task_id (如果有).
    pub fn release_chunk_lock(
        &mut self,
        chunk_key: &ChunkKey,
        current_task: TaskId,
    ) -> Option<TaskId> {
        self.chunk_lock.release_and_wake(chunk_key, current_task)
    }

    /// 暴露 chunk_lock (测试 / 高级用法)
    pub fn chunk_lock(&mut self) -> &mut ChunkLockMap {
        &mut self.chunk_lock
    }

    /// 只读访问 chunk_lock (避免多次 &mut borrow 冲突).
    pub fn chunk_lock_view(&self) -> &ChunkLockMap {
        &self.chunk_lock
    }

    /// 拿 travel_tree 的 RAII guard (caller 用 `guard.tree().record(...)`).
    pub fn travel_tree_guard(&mut self, task_id: TaskId) -> TravelTreeGuard<'_> {
        TravelTreeGuard::new(task_id, self)
    }

    /// 当前 travel_trees 中 task 数 (测试 / 调试).
    pub fn travel_tree_count(&self) -> usize {
        self.travel_trees.len()
    }

    /// 检查指定 task 是否已注册 travel_tree.
    pub fn has_travel_tree(&mut self, task_id: TaskId) -> bool {
        self.travel_trees.contains_key(&task_id)
    }
}
