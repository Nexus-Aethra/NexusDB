//! T17 Pager IO 后端抽象: 纯 async 版本, 全部走协程调度.
//!
//! **设计** (2026-07-21):
//! - `PagerIoBackend` trait 的 3 个方法全部为 `async fn`, 直接 await.
//! - `StdFsBackend` 用同步 std::fs 包 async (单 poll 完成).
//! - `IoUringBackend` 直接调 `scheduler::io_ops::read/write/fsync` (原生协程调度).
//! - 无 daemon 线程, 无 mpsc 通道, 全部在同一 Scheduler 线程上运行.
//! - Pager 持有 `PagerIo` 枚举, 通过 `read_page_chunk` / `write_page_chunk` / `fsync_block`
//!   调用, 切换 backend 不需要改 Pager 主体.
//!
//! **关键约束**: 所有 `PagerIo` 方法必须从 Scheduler 线程调用 (协程上下文).
//! `io_ops::read/write/fsync` 通过 `with_current` 访问 scheduler 的 io_uring.

mod backend;
mod dispatch;
#[cfg(not(target_os = "linux"))]
mod fallback;
#[cfg(target_os = "linux")]
mod uring_backend;
#[cfg(target_os = "linux")]
mod uring_extra;
#[cfg(target_os = "linux")]
mod uring_state;

#[cfg(test)]
mod tests;

pub use backend::{PagerIoBackend, StdFsBackend};
pub use dispatch::PagerIo;
#[cfg(not(target_os = "linux"))]
pub use fallback::IoUringBackend;
#[cfg(target_os = "linux")]
pub use uring_state::IoUringBackend;
