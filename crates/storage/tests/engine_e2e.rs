//! T8 StorageEngine 端到端测试 (DESIGN §4.5 + plan §3.0.1 + §3.0.5 + T8 实施).
//!
//! 设计要点:
//! - StorageEngine facade: open / put / get / flush / close
//! - 端到端 put-get-close-reopen-get 验证 recover 链路
//! - 多 page put / 多次 flush / 大数据量
//! - chunk_list cache 命中验证
//! - TravelTreeGuard + PageWriteBatch 集成验证 (e2e B+Tree 操作留 polish, 这里只验证单 page put)
//!
//! **第一版 (TDD 简化)**:
//! - 同步 API (与 Pager 一致), 不用 async/await
//! - 单一 file_id 假设, 不实现 multi-block rotate
//!
//! 详见 `docs/superpowers/plans/2026-07-18-storage-crate.md` T8.

use std::path::Path;

use storage::engine::OpenOptions;
use storage::{IoBackend, IoBackendConfig};
use storage::{PAGE_SIZE, StorageEngine};

mod common;

use common::run_async;

#[path = "engine_e2e/helpers.rs"]
mod helpers;

#[path = "engine_e2e/engine_lifecycle.rs"]
mod engine_lifecycle;

#[path = "engine_e2e/engine_read_write.rs"]
mod engine_read_write;

#[path = "engine_e2e/engine_persistence.rs"]
mod engine_persistence;

#[path = "engine_e2e/engine_integrity.rs"]
mod engine_integrity;
