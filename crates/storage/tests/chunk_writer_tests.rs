//! T4 NowChunks + WriteQueue + ChunkWriter 测试.
//!
//! 设计 (来自 plan §3.3 / §3.2 / DESIGN §4.4):
//! - NowChunks: LSM 写缓冲. PageWriteBatch 写 page data 走 NowChunks::write_page.
//! - WriteQueue: chunk 满了后从 NowChunks 移出, 进 WriteQueue 等落盘.
//! - ChunkWriter::flush 把 WriteQueue 的 chunk 落盘 + 触发 meta_cache.write + 完成后调
//!   chunk_list.insert_from_write_queue (本 T 不实现 chunk_list, 仅回调 stub).
//!
//! 第一版 (T4): 简化为同步 std::fs IO. scheduler::io_ops::write 留给 T11 polish 接入.

use std::io::Write;
use std::os::unix::fs::FileExt;

use storage::chunk_writer::{ChunkWriter, NowChunks, WriteHandle, WriteQueue};
use storage::types::PageKey;
use storage::{
    CHUNK_SIZE, MetaCache, PAGE_SIZE, PID_ALIVE, PID_SIZE_SHIFT, pages_per_chunk_for,
    pid_page_size, pid_size_code, pid_to_offset,
};

mod common;

use common::run_async;

#[path = "chunk_writer_tests/helpers.rs"]
mod helpers;

#[path = "chunk_writer_tests/now_chunks.rs"]
mod now_chunks;

#[path = "chunk_writer_tests/write_queue.rs"]
mod write_queue;

#[path = "chunk_writer_tests/chunk_writer_flush.rs"]
mod chunk_writer_flush;

#[path = "chunk_writer_tests/chunk_writer_runtime_pages.rs"]
mod chunk_writer_runtime_pages;
