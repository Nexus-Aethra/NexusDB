//! nlog: NexusDB 日志模块 — io_uring + 协程融合的累积批量写入 logger.
//!
//! ## 架构 (与数据路径同构, 复用 inbox/eventfd 成熟模式)
//!
//! ```text
//! 任意线程 (shard/worker/acceptor/main)      Log 线程 (自建 Scheduler + io_uring)
//!   nlog::info!(...)                           loop {
//!     → level 过滤 (AtomicU8, 被过滤=零开销)       poll(eventfd, timeout=flush_interval)
//!     → 格式化一条记录                             drain 无锁队列 → 追加累积缓冲
//!     → 无锁 MPSC ring push                       量 >= buffer_bytes 或时间到 →
//!     → coalesced eventfd 通知 (首条才写)            协程 io_ops::write + fsync (io_uring)
//!                                              }
//! ```
//!
//! - 前端热路径: 1 次 atomic load + 无锁 push, 最多 1 次 eventfd write (搭车 0 次)
//! - 落盘全走 `scheduler::io_ops` (io_uring), 写盘期间双缓冲继续 drain
//! - 背压策略: 队列满时 Debug/Trace 丢弃计数, Error/Warn 自旋重试 — 绝不阻塞数据路径
//! - Error/Warn 额外直通 stderr (低频, 保障故障可见)

mod backend;
mod level;
mod logger;
mod queue;

pub use backend::{Backend, BackendConfig};
pub use level::{Level, enabled, enabled_at};
pub use logger::{LogSettings, init, log, shutdown};
pub use queue::LogQueue;

#[macro_export]
macro_rules! error {
    ($module:expr, $($arg:tt)*) => { $crate::log($crate::Level::Error, $module, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! warn {
    ($module:expr, $($arg:tt)*) => { $crate::log($crate::Level::Warn, $module, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! info {
    ($module:expr, $($arg:tt)*) => { $crate::log($crate::Level::Info, $module, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! debug {
    ($module:expr, $($arg:tt)*) => { $crate::log($crate::Level::Debug, $module, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! trace {
    ($module:expr, $($arg:tt)*) => { $crate::log($crate::Level::Trace, $module, format_args!($($arg)*)) };
}

// =====================================================================
// 测试 (实例级, 不碰全局单例避免测试间干扰)
// =====================================================================

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use super::backend::flush_uring;
    use super::*;

    #[test]
    fn level_parse_and_filter() {
        assert_eq!(Level::parse("INFO"), Some(Level::Info));
        assert_eq!(Level::parse("bogus"), None);
        // enabled_at 纯函数
        assert!(!enabled_at(0, Level::Error)); // 未初始化全过滤
        assert!(enabled_at(Level::Info as u8, Level::Warn));
        assert!(!enabled_at(Level::Info as u8, Level::Debug));
    }

    #[test]
    fn queue_backpressure_drops_low_levels_keeps_urgent() {
        let q = LogQueue::with_capacity(4);
        for i in 0..10 {
            q.push(Level::Info, format!("line {i}\n"));
        }
        // 容量 4, 后 6 条 Info 被丢弃
        assert_eq!(q.dropped(), 6);
        // 腾出空间后 Warn 必须成功 (自旋重试路径)
        let mut acc = Vec::new();
        q.drain_into(&mut acc);
        q.push(Level::Warn, "urgent\n".to_string());
        let mut acc2 = Vec::new();
        assert_eq!(q.drain_into(&mut acc2), 1);
    }

    fn start_test_backend(
        buffer_bytes: usize,
        interval_ms: u64,
    ) -> (tempfile::TempDir, PathBuf, Arc<LogQueue>, Backend) {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("test.log");
        let queue = Arc::new(LogQueue::with_capacity(1024));
        let backend = Backend::start(
            BackendConfig {
                file: file.clone(),
                buffer_bytes,
                flush_interval: Duration::from_millis(interval_ms),
            },
            queue.clone(),
        )
        .unwrap();
        (tmp, file, queue, backend)
    }

    #[test]
    fn size_threshold_triggers_flush_before_interval() {
        // interval 拉到 10s, 只可能靠量阈值触发
        let (_tmp, file, queue, backend) = start_test_backend(64, 10_000);
        for i in 0..20 {
            queue.push(Level::Info, format!("size-trigger line {i}\n"));
        }
        // 等 log 线程完成量触发落盘 (远小于 10s interval)
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let len = std::fs::metadata(&file).map(|m| m.len()).unwrap_or(0);
            if len > 0 || Instant::now() > deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let content = std::fs::read_to_string(&file).unwrap();
        assert!(content.contains("size-trigger line 0"), "got: {content:?}");
        backend.shutdown();
    }

    #[test]
    fn time_threshold_triggers_flush() {
        // buffer 拉到 1MB, 只可能靠时间阈值触发
        let (_tmp, file, queue, backend) = start_test_backend(1 << 20, 100);
        queue.push(Level::Info, "time-trigger\n".to_string());
        std::thread::sleep(Duration::from_millis(500));
        let content = std::fs::read_to_string(&file).unwrap();
        assert!(content.contains("time-trigger"), "got: {content:?}");
        backend.shutdown();
    }

    /// ⭐ 审计新 P1-17: 队列满时 Error/Warn 必须有界 (stderr 兜底) —
    /// 旧实现无限自旋, 后端卡住即拖死所有调用方.
    #[test]
    fn urgent_log_overflow_is_bounded_not_infinite_spin() {
        let q = LogQueue::with_capacity(2);
        q.push(Level::Info, "a".into());
        q.push(Level::Info, "b".into());
        assert_eq!(q.dropped(), 0);
        // 队列已满且无人 drain: Error push 必须快速返回 (stderr 兜底)
        let start = std::time::Instant::now();
        q.push(Level::Error, "urgent-line".into());
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "Error/Warn 满队不得无界自旋 (旧实现全局死锁)"
        );
        assert!(q.overflowed() >= 1, "应计数 stderr 兜底");
        // Debug 仍然直接丢弃 (既有语义)
        q.push(Level::Debug, "noise".into());
        assert_eq!(q.dropped(), 1);
    }

    #[test]
    fn shutdown_flushes_everything() {
        let (_tmp, file, queue, backend) = start_test_backend(1 << 20, 10_000);
        for i in 0..100 {
            queue.push(Level::Info, format!("final {i}\n"));
        }
        // 量/时间都不会触发 — 只有 shutdown 落盘
        backend.shutdown();
        let content = std::fs::read_to_string(&file).unwrap();
        let count = content.lines().filter(|l| l.starts_with("final ")).count();
        assert_eq!(count, 100);
    }

    #[test]
    fn append_across_backend_restarts() {
        let (_tmp, file, queue, backend) = start_test_backend(1 << 20, 10_000);
        queue.push(Level::Info, "first-run\n".to_string());
        backend.shutdown();
        // 重启 backend, offset 应接在文件尾
        let queue2 = Arc::new(LogQueue::with_capacity(64));
        let backend2 = Backend::start(
            BackendConfig {
                file: file.clone(),
                buffer_bytes: 1 << 20,
                flush_interval: Duration::from_millis(10_000),
            },
            queue2.clone(),
        )
        .unwrap();
        queue2.push(Level::Info, "second-run\n".to_string());
        backend2.shutdown();
        let content = std::fs::read_to_string(&file).unwrap();
        assert!(content.contains("first-run"));
        assert!(content.contains("second-run"));
    }

    /// 当前线程 CPU 时钟 tick 数 (utime+stime, /proc/self/task/<tid>/stat).
    #[cfg(target_os = "linux")]
    fn thread_cpu_ticks() -> u64 {
        let tid = unsafe { libc::gettid() };
        let stat = std::fs::read_to_string(format!("/proc/self/task/{tid}/stat")).unwrap();
        let rparen = stat.rfind(')').expect("stat 格式: comm 以 ) 结尾");
        // ) 之后第 1 个字段是 state (field 3); utime=field14 → 索引 11, stime=field15 → 12
        let fields: Vec<&str> = stat[rparen + 2..].split_whitespace().collect();
        let utime: u64 = fields[11].parse().unwrap();
        let stime: u64 = fields[12].parse().unwrap();
        utime + stime
    }

    /// ⭐ 审计 P2 (flush_uring 忙轮询) 必败回归: 等 io_uring 写盘完成期间,
    /// 驱动循环必须阻塞在内核 (submit_and_wait 等 CQE), 不得空转烧 CPU.
    ///
    /// 构造: 写满的管道 = 必然阻塞的慢 IO — io_uring write 要等读端缓慢
    /// 排空才能推进. 旧实现 `drive_until_idle` 在 registry 非空时只做非阻塞
    /// CQE 扫描, 外层 loop 立即重入 → 自旋, CPU ≈ 整个等待墙钟;
    /// 阻塞实现 CPU ≈ 0.
    #[cfg(target_os = "linux")]
    #[test]
    fn flush_uring_waits_for_write_without_spinning() {
        let mut fds = [0 as libc::c_int; 2];
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0, "pipe");
        let (rfd, wfd) = (fds[0], fds[1]);

        // 读端慢速排空: 4KB / 10ms. flush 写 128KB: 前 64KB 立即进管道,
        // 其余 64KB 必须等读端排空 → 墙钟 ~160ms 的慢 IO (不预填:
        // 阻塞模式管道预填会先把测试线程自己挂死).
        let stop = Arc::new(AtomicBool::new(false));
        let stop2 = stop.clone();
        let reader = std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while !stop2.load(Ordering::Acquire) {
                let n =
                    unsafe { libc::read(rfd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
                if n <= 0 {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });

        let rt = scheduler::SchedHandle::new(scheduler::Scheduler::new());
        rt.set_current();
        let queue = LogQueue::with_capacity(16);
        let mut next_acc = Vec::new();
        let buf = vec![b'y'; 128 * 1024];

        let cpu0 = thread_cpu_ticks();
        let wall0 = Instant::now();
        let off = flush_uring(&rt, wfd, 0, buf, &queue, &mut next_acc);
        let wall = wall0.elapsed();
        let cpu_ticks = thread_cpu_ticks().saturating_sub(cpu0);

        stop.store(true, Ordering::Release);
        let _ = reader.join();
        unsafe {
            libc::close(wfd);
        }

        assert_eq!(off, 128 * 1024, "io_uring write 应写完全部 128KB");
        assert!(
            wall >= Duration::from_millis(80),
            "慢 IO 场景未构造成功 (墙钟 {wall:?}), 回归无鉴别力"
        );
        // _SC_CLK_TCK 通常 100 → 1 tick = 10ms. 自旋实现 ≈ 160 ticks, 阻塞实现 ≈ 0.
        assert!(
            cpu_ticks < 8,
            "flush_uring 等待写盘期间空转烧 CPU: {cpu_ticks} ticks \
             (墙钟 {wall:?}) — 应阻塞等 CQE"
        );
    }
}
