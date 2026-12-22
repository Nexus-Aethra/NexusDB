//! NexusDB 服务器入口.
//!
//! 用法: `nexusdb [--config <path>] [--version]`
//!
//! 流程: 读配置 → 初始化日志 → 拉起 ShardManager + NetworkServer → 信号优雅退出.

#[cfg(any(target_os = "linux", target_os = "windows"))]
use std::sync::atomic::{AtomicBool, Ordering};

/// 信号标志 (SIGINT/SIGTERM → true).
#[cfg(any(target_os = "linux", target_os = "windows"))]
pub(crate) static SHUTDOWN: AtomicBool = AtomicBool::new(false);

#[cfg(target_os = "linux")]
extern "C" fn on_signal(_sig: libc::c_int) {
    SHUTDOWN.store(true, Ordering::Release);
}

#[cfg(target_os = "windows")]
unsafe extern "system" fn console_handler(_ctrl_type: u32) -> i32 {
    SHUTDOWN.store(true, Ordering::Release);
    1
}

#[cfg(any(target_os = "linux", target_os = "windows"))]
mod cli_helpers;

#[cfg(target_os = "linux")]
mod cli_linux;

#[cfg(target_os = "windows")]
mod cli_windows;

#[cfg(target_os = "linux")]
fn main() {
    cli_linux::run();
}

#[cfg(target_os = "windows")]
fn main() {
    cli_windows::run();
}
