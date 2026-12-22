// 日志级别与全局级别过滤（从 lib.rs 拆出）。
use std::sync::atomic::{AtomicU8, Ordering};

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Error = 1,
    Warn = 2,
    Info = 3,
    Debug = 4,
    Trace = 5,
}

impl Level {
    pub fn as_str(self) -> &'static str {
        match self {
            Level::Error => "ERROR",
            Level::Warn => "WARN",
            Level::Info => "INFO",
            Level::Debug => "DEBUG",
            Level::Trace => "TRACE",
        }
    }

    /// 解析级别字符串 (大小写不敏感).
    pub fn parse(s: &str) -> Option<Level> {
        match s.to_ascii_lowercase().as_str() {
            "error" => Some(Level::Error),
            "warn" => Some(Level::Warn),
            "info" => Some(Level::Info),
            "debug" => Some(Level::Debug),
            "trace" => Some(Level::Trace),
            _ => None,
        }
    }
}

/// 全局级别开关. 0 = 未初始化 (全部过滤, Error/Warn 保底 stderr).
pub(super) static LEVEL: AtomicU8 = AtomicU8::new(0);

/// 纯函数: 给定当前全局级别值, 判断某条日志是否放行.
#[inline]
pub fn enabled_at(current: u8, level: Level) -> bool {
    current != 0 && (level as u8) <= current
}

/// 热路径过滤: 一次 atomic load.
#[inline]
pub fn enabled(level: Level) -> bool {
    enabled_at(LEVEL.load(Ordering::Relaxed), level)
}

// =====================================================================
