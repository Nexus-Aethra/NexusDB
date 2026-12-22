use std::io;
use std::sync::Arc;

use crate::types::PageKey;

use super::key::ChunkKey;
use super::lru::ChunkList;

impl ChunkList {
    /// ⭐ 直接插一个 chunk 字节到 cache (供 WriteQueue drain_completed 后调).
    /// 也会在满了时按 LRU 淘汰最旧.
    ///
    /// **语义**:
    /// - `key` 已存在: **不替换**, 视为 LRU 访问移到 front (chunk_list 是只读缓存)
    /// - `key` 不存在: 满了时 LRU 淘汰最旧
    ///
    /// **写路径必须用 `insert_from_write_queue`**: WriteQueue 完成意味着 chunk 字节
    /// 已被落盘, 必须把最新字节载入 cache, 否则 read 拿到 stale 数据.
    pub fn insert(&mut self, key: ChunkKey, chunk: Vec<u8>) {
        debug_assert_eq!(chunk.len(), 1024 * 1024, "chunk must be 1MB");
        // capacity 0 永远不插入 (production 不会, 仅作边界)
        if self.capacity == 0 {
            return;
        }
        if self.map.contains_key(&key) {
            // 已存在: chunk_list 是只读缓存, 不替换字节, 只把 key 移到 front (LRU 访问)
            self.order.retain(|k| k != &key);
            self.order.push_front(key);
            return;
        }
        // 满了: 淘汰最旧
        if self.map.len() >= self.capacity
            && let Some(victim) = self.order.pop_back()
        {
            self.map.remove(&victim);
        }
        self.map.insert(key, Arc::new(chunk));
        self.promotion_misses.remove(&key);
        self.promotion_pending.remove(&key);
        self.order.push_front(key);
    }

    /// ⭐ chunk_list 协同: 把 WriteQueue drain_completed 出来的 chunks 一次性插入.
    ///
    /// **强制覆盖语义**: 与 `insert` 不同, WriteQueue 完成 callback **必须**把最新
    /// chunk 字节装入 cache, 即使 key 已在 cache 中.
    /// 这是 LSM 风格的必然结果: 旧 chunk 已被落盘, cache 必须反映新值, 否则后续
    /// read 拿到 stale 数据 (COW 永远指向最新 pid, chunk_list 必须是新 chunk 字节).
    pub fn insert_from_write_queue(&mut self, key: PageKey, chunk: Vec<u8>) {
        let ck: ChunkKey = key.into();
        debug_assert_eq!(chunk.len(), 1024 * 1024, "chunk must be 1MB");
        if self.capacity == 0 {
            return;
        }
        // 强制覆盖: 不论 key 是否已存在, 都替换为新 chunk 字节
        if let std::collections::hash_map::Entry::Occupied(mut e) = self.map.entry(ck) {
            e.insert(Arc::new(chunk));
            self.pages.remove_chunk(ck);
            self.order.retain(|k| k != &ck);
            self.order.push_front(ck);
            return;
        }
        // 新 key: 满了时 LRU 淘汰最旧
        if self.map.len() >= self.capacity
            && let Some(victim) = self.order.pop_back()
        {
            self.map.remove(&victim);
        }
        self.map.insert(ck, Arc::new(chunk));
        self.promotion_misses.remove(&ck);
        self.promotion_pending.remove(&ck);
        self.pages.remove_chunk(ck);
        self.order.push_front(ck);
    }

    /// ⭐ peek: 命中返回 clone Arc, miss 返回 None. 同时把 key 移到 front (LRU 访问).
    ///
    /// **关键**: 返回 Arc clone 而非 &Vec<u8>, 这样 caller 可以跨 await 持有,
    /// 不会被 ChunkList 内部 mut borrow 限制.
    pub fn peek(&mut self, key: &ChunkKey) -> Option<Arc<Vec<u8>>> {
        if let Some(arc) = self.map.get(key) {
            // LRU: 移到 front
            self.order.retain(|k| k != key);
            self.order.push_front(*key);
            Some(Arc::clone(arc))
        } else {
            None
        }
    }

    /// ⭐ get_or_load: cache 命中返回 clone Arc, miss 调 load_fn 加载后插入.
    /// load_fn 用于从 .block 文件异步读 1MB.
    pub fn get_or_load<F>(&mut self, key: ChunkKey, load_fn: F) -> io::Result<Arc<Vec<u8>>>
    where
        F: FnOnce() -> io::Result<Vec<u8>>,
    {
        if let Some(arc) = self.peek(&key) {
            return Ok(arc);
        }
        // miss: 调 load_fn 加载
        let chunk = load_fn()?;
        // 满了: 淘汰最旧
        if self.map.len() >= self.capacity
            && let Some(victim) = self.order.pop_back()
        {
            self.map.remove(&victim);
        }
        let arc = Arc::new(chunk);
        self.map.insert(key, Arc::clone(&arc));
        self.order.push_front(key);
        Ok(arc)
    }

    /// 显式驱逐一个 chunk. 不会驱逐其他 chunk.
    pub fn invalidate(&mut self, key: &ChunkKey) {
        self.map.remove(key);
        self.order.retain(|k| k != key);
        self.pages.remove_chunk(*key);
        self.promotion_misses.remove(key);
        self.promotion_pending.remove(key);
    }
}
