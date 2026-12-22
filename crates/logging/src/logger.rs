// 全局 logger 初始化、分发与格式化（从 lib.rs 拆出）。
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::backend::{Backend, BackendConfig};
use super::level::LEVEL;
use super::queue::{DEFAULT_QUEUE_CAP, LogQueue};
use super::{Level, enabled_at};

#[derive(Debug, Clone)]
pub struct LogSettings {
    pub level: Level,
    /// None = 不写文件, 全部走 stderr.
    pub dir: Option<PathBuf>,
    pub buffer_bytes: usize,
    pub flush_interval: Duration,
    /// Error/Warn 直通 stderr.
    pub stderr: bool,
}

struct GlobalLogger {
    queue: Option<Arc<LogQueue>>,
    backend: Mutex<Option<Backend>>,
    stderr: bool,
}

static GLOBAL: OnceLock<GlobalLogger> = OnceLock::new();

/// 初始化全局 logger. 重复调用返回 Err.
pub fn init(settings: &LogSettings) -> io::Result<()> {
    let (queue, backend) = match &settings.dir {
        Some(dir) => {
            let queue = Arc::new(LogQueue::with_capacity(DEFAULT_QUEUE_CAP));
            let file = dir.join(format!("nexusdb-{}.log", today_yyyymmdd()));
            let backend = Backend::start(
                BackendConfig {
                    file,
                    buffer_bytes: settings.buffer_bytes,
                    flush_interval: settings.flush_interval,
                },
                queue.clone(),
            )?;
            (Some(queue), Some(backend))
        }
        None => (None, None),
    };
    GLOBAL
        .set(GlobalLogger {
            queue,
            backend: Mutex::new(backend),
            stderr: settings.stderr,
        })
        .map_err(|_| io::Error::other("nlog already initialized"))?;
    LEVEL.store(settings.level as u8, Ordering::Release);
    Ok(())
}

/// 优雅退出: final flush + fsync + join log 线程. main 退出前调用.
pub fn shutdown() {
    LEVEL.store(0, Ordering::Release);
    if let Some(g) = GLOBAL.get()
        && let Some(backend) = g.backend.lock().unwrap().take()
    {
        backend.shutdown();
    }
}

/// 宏后端入口: 过滤 → 格式化 → 分发.
pub fn log(level: Level, module: &str, args: fmt::Arguments) {
    let cur = LEVEL.load(Ordering::Relaxed);
    if !enabled_at(cur, level) {
        // 未初始化时 Error/Warn 保底可见 (等价旧 eprintln 行为)
        if cur == 0 && (level as u8) <= Level::Warn as u8 {
            eprintln!("[{}][{module}] {args}", level.as_str());
        }
        return;
    }
    let line = format_line(level, module, args);
    let g = GLOBAL.get().expect("LEVEL != 0 implies initialized");
    let urgent = (level as u8) <= Level::Warn as u8;
    if g.stderr && urgent {
        eprint!("{line}");
    }
    match &g.queue {
        Some(q) => q.push(level, line),
        // 无文件后端: 非紧急日志也走 stderr (紧急的上面已经打过)
        None => {
            if !(g.stderr && urgent) {
                eprint!("{line}");
            }
        }
    }
}

/// 格式化: `[2026-07-24 01:23:45.678][INFO][module] msg\n`
#[cfg(target_os = "linux")]
fn format_line(level: Level, module: &str, args: fmt::Arguments) -> String {
    let (tm, millis) = now_tm();
    format!(
        "[{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03}][{}][{}] {}\n",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        millis,
        level.as_str(),
        module,
        args
    )
}

#[cfg(target_os = "linux")]
fn now_tm() -> (libc::tm, u32) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs() as libc::time_t;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    unsafe {
        libc::localtime_r(&secs, &mut tm);
    }
    (tm, now.subsec_millis())
}

#[cfg(target_os = "linux")]
fn today_yyyymmdd() -> String {
    let (tm, _) = now_tm();
    format!(
        "{:04}{:02}{:02}",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday
    )
}

#[cfg(not(target_os = "linux"))]
fn format_line(level: Level, module: &str, args: fmt::Arguments) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    format!(
        "[unix-{}.{:03}][{}][{}] {}\n",
        now.as_secs(),
        now.subsec_millis(),
        level.as_str(),
        module,
        args
    )
}

#[cfg(not(target_os = "linux"))]
fn today_yyyymmdd() -> String {
    // 保持文件名稳定且不引入平台特定时间 API；记录本身带精确 epoch 时间戳。
    "current".to_string()
}

// ===== 宏 =====
