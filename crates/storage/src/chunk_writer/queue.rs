use std::collections::{BTreeMap, VecDeque};

use crate::types::{CHUNK_SIZE, PageKey};

// =====================================================================
// WriteQueue: 排队等待落盘的 chunk
// =====================================================================

/// 单个等待落盘的 chunk 句柄. owned 1MB bytes + PageKey.
#[derive(Clone)]
pub struct WriteHandle {
    pub key: PageKey,
    pub chunk: Vec<u8>,
}

impl WriteHandle {
    pub fn new(key: PageKey, chunk: Vec<u8>) -> Self {
        debug_assert_eq!(chunk.len(), CHUNK_SIZE);
        Self { key, chunk }
    }
}

/// WriteQueue: FIFO 队列, 跟踪每个 chunk 的落盘状态.
pub struct WriteQueue {
    /// 等待落盘的 chunks (FIFO)
    pending: VecDeque<WriteHandle>,
    /// 已完成待 drain 的 chunks (按 key 索引). 用 BTreeMap 规避 hashbrown SSE2 UB.
    completed: BTreeMap<PageKey, Vec<u8>>,
}

impl WriteQueue {
    pub fn new() -> Self {
        Self {
            pending: VecDeque::new(),
            completed: BTreeMap::new(),
        }
    }

    pub fn enqueue(&mut self, handle: WriteHandle) {
        self.pending.push_back(handle);
    }

    /// ⭐ 移除指定 key 的 pending 快照 (不入 completed).
    ///
    /// 用于 flush 路径: nowchunks 因 reinsert_clean 保留完整 chunk 视图,
    /// flush 写盘的版本永远 ⊇ write_queue 里的旧快照. 写完后必须移除
    /// 同 key pending, 否则后续 drive_write_queue 会用 stale 快照回滚覆盖新数据.
    pub fn remove_pending(&mut self, key: PageKey) -> bool {
        let before = self.pending.len();
        self.pending.retain(|h| h.key != key);
        self.pending.len() != before
    }

    /// ⭐ peek pending: Pager 用来快速判断"chunk 正在 io_uring 写".
    pub fn peek_pending(&self, key: PageKey) -> Option<&WriteHandle> {
        self.pending.iter().find(|h| h.key == key)
    }

    /// ⭐ 读路径: 从 pending 中拿 chunk 字节 (三源查找用).
    /// 返回 `Some(&[u8; CHUNK_SIZE])` 如果 chunk 在 pending 队列中.
    pub fn peek_chunk_pending(&self, key: PageKey) -> Option<&[u8]> {
        self.pending
            .iter()
            .find(|h| h.key == key)
            .map(|h| h.chunk.as_slice())
    }

    /// ⭐ 读路径: 从 completed 中拿 chunk 字节 (三源查找用).
    /// 返回 `Some(&[u8; CHUNK_SIZE])` 如果 chunk 已完成落盘但尚未插入 chunk_list.
    pub fn peek_chunk_completed(&self, key: PageKey) -> Option<&[u8]> {
        self.completed.get(&key).map(|v| v.as_slice())
    }

    /// ⭐ 异步落盘: 取走指定 key 的 pending 快照 (移出队列, 所有权交给 caller).
    /// 同 key 多个快照时取最新一个 (后入队的), 旧快照直接丢弃
    /// (新快照是完整 chunk 视图, ⊇ 旧快照).
    pub fn take_pending(&mut self, key: PageKey) -> Option<Vec<u8>> {
        let mut latest: Option<Vec<u8>> = None;
        let mut i = 0;
        while i < self.pending.len() {
            if self.pending[i].key == key {
                let h = self.pending.remove(i).expect("index checked");
                latest = Some(h.chunk);
            } else {
                i += 1;
            }
        }
        latest
    }

    /// 收集所有 pending chunk 的 keys.
    pub fn pending_keys(&self) -> Vec<PageKey> {
        self.pending.iter().map(|h| h.key).collect()
    }

    /// 标记某个 chunk 落盘完成 (落盘线程/io_uring 回调时调).
    pub fn mark_completed(&mut self, key: PageKey) {
        // 从 pending 找到 handle, 移到 completed
        let pos = self.pending.iter().position(|h| h.key == key);
        if let Some(pos) = pos {
            let handle = self.pending.remove(pos).expect("just checked");
            self.completed.insert(handle.key, handle.chunk);
        }
    }

    /// ⭐ drain completed: 返回所有已完成 chunks, 触发 chunk_list.insert_from_write_queue.
    /// 调用方负责把 drain 出的 chunks 插入 chunk_list (T5 实现).
    pub fn drain_completed(&mut self) -> Vec<WriteHandle> {
        let keys: Vec<PageKey> = self.completed.keys().copied().collect();
        keys.into_iter()
            .filter_map(|k| {
                self.completed
                    .remove(&k)
                    .map(|chunk| WriteHandle { key: k, chunk })
            })
            .collect()
    }

    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    pub fn completed_count(&self) -> usize {
        self.completed.len()
    }

    pub fn len(&self) -> usize {
        self.pending.len() + self.completed.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.completed.is_empty()
    }
}

impl Default for WriteQueue {
    fn default() -> Self {
        Self::new()
    }
}
