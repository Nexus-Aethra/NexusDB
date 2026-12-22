//! T5 ChunkList: 1MB chunk 只读 LRU 缓存 (DESIGN §3.1).
//!
//! **核心不变量 (DESIGN §3.0.5)**:
//! - chunk_list 内 chunk 字节**永不修改** (LSM: 写不修改旧数据, COW 在新位置追加)
//! - 多 reader 可同时 clone Arc 共享同一 chunk 字节, **无 Mutex**
//! - 容量: 默认 8 个 chunk = 8MB (单 shard 8MB 合理上界)
//! - LRU 替换: `order` 维护访问顺序, front=最新, back=最旧, 满时 pop back
//!
//! **数据流**:
//! - 进: WriteQueue::drain_completed → `insert_from_write_queue(key, chunk)`
//! - 出: Pager::read_page (T6) → `peek(key)` 或 `get_or_load(key, load_fn)`
//! - 淘汰: 满了时 pop back 的 key, 释放 Arc. 若外部还有 Arc 引用, 字节不被立刻 drop.
//!

mod key;
mod lru;
mod page_lru;
mod storage;

#[cfg(test)]
mod tests;

pub use key::ChunkKey;
pub use lru::ChunkList;
