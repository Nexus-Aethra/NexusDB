//! T5 ChunkList 测试: 1MB chunk 只读 LRU 缓存.
//!
//! 设计 (DESIGN §3.1 + §3.0.5 chunk_list 不可修改):
//! - **只读 cache**: chunk 字节永不修改. 多 reader 可 clone Arc 共享, 无 Mutex.
//! - LRU 替换 (front=最新, back=最旧).
//! - 通过 WriteQueue::drain_completed → chunk_list.insert_from_write_queue 注入.
//! - 通过 Pager::read_page (T6) 走 get_or_load 读, miss 时调 load_fn 加载.

use storage::chunk_lru::{ChunkKey, ChunkList};
use storage::chunk_writer::{WriteHandle, WriteQueue};
use storage::types::{DEFAULT_DB_ID, PageKey};

mod common;

use common::run_async;

#[path = "chunk_lru_tests/chunk_lru_basic.rs"]
mod chunk_lru_basic;

#[path = "chunk_lru_tests/chunk_lru_advanced.rs"]
mod chunk_lru_advanced;
