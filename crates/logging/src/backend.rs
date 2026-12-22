// 日志后台线程与 io_uring 落盘（从 lib.rs 拆出）。
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use super::LogQueue;

#[cfg(target_os = "linux")]
use std::cell::RefCell;
#[cfg(target_os = "linux")]
use std::os::unix::io::{IntoRawFd, RawFd};
#[cfg(target_os = "linux")]
use std::rc::Rc;

/// 后端配置.
pub struct BackendConfig {
    /// 日志文件路径.
    pub file: PathBuf,
    /// 累积量阈值 (bytes).
    pub buffer_bytes: usize,
    /// 时间阈值.
    pub flush_interval: Duration,
}

/// log 后端: 持有 stop 标志 + join handle.
pub struct Backend {
    queue: Arc<LogQueue>,
    stop: Arc<AtomicBool>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl Backend {
    /// 启动 log 线程. 打开 (append 语义, 自管 offset) 日志文件.
    pub fn start(cfg: BackendConfig, queue: Arc<LogQueue>) -> io::Result<Self> {
        if let Some(parent) = cfg.file.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false) // append 语义: 自管 offset 续写, 不截断历史日志
            .write(true)
            .open(&cfg.file)?;
        #[cfg(target_os = "linux")]
        let start_offset = file.metadata()?.len();
        #[cfg(target_os = "linux")]
        let fd = file.into_raw_fd();

        let stop = Arc::new(AtomicBool::new(false));
        let stop2 = stop.clone();
        let queue2 = queue.clone();
        let join = std::thread::Builder::new()
            .name("nlog-flusher".to_string())
            .spawn(move || {
                #[cfg(target_os = "linux")]
                backend_main(fd, start_offset, cfg, queue2, stop2);
                #[cfg(not(target_os = "linux"))]
                backend_main_portable(file, cfg, queue2, stop2);
            })
            .map_err(|e| io::Error::other(format!("spawn nlog-flusher: {e}")))?;

        Ok(Self {
            queue,
            stop,
            join: Some(join),
        })
    }

    /// 优雅退出: 置停止标志 + 唤醒 → log 线程 final flush + fsync → join.
    pub fn shutdown(mut self) {
        self.stop.store(true, Ordering::Release);
        self.queue.notify();
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
    }
}

/// log 线程主函数: 自建 Scheduler (独立 io_uring ring), 遵守
/// "spawn/drive 全在本线程" 的多线程契约 (同 shard_thread_main).
#[cfg(target_os = "linux")]
fn backend_main(
    fd: RawFd,
    start_offset: u64,
    cfg: BackendConfig,
    queue: Arc<LogQueue>,
    stop: Arc<AtomicBool>,
) {
    let rt = scheduler::SchedHandle::new(scheduler::Scheduler::new());
    // io_ops 通过 thread-local current scheduler 提交 SQE, 必须先注册
    rt.set_current();
    let mut offset = start_offset;
    let mut acc: Vec<u8> = Vec::with_capacity(cfg.buffer_bytes * 2);
    let mut last_flush = Instant::now();
    let timeout_ms = cfg.flush_interval.as_millis().max(1) as i32;

    loop {
        let stopping = stop.load(Ordering::Acquire);
        if !stopping && acc.len() < cfg.buffer_bytes {
            // 慢路径: poll 真阻塞等 eventfd (零 CPU), 时间阈值由 timeout 兜底
            let mut fds = [libc::pollfd {
                fd: queue.eventfd(),
                events: libc::POLLIN,
                revents: 0,
            }];
            unsafe {
                libc::poll(fds.as_mut_ptr(), 1, timeout_ms);
            }
            if fds[0].revents & libc::POLLIN != 0 {
                let mut v: u64 = 0;
                unsafe {
                    libc::read(queue.eventfd(), &mut v as *mut u64 as *mut libc::c_void, 8);
                }
            }
        }

        queue.drain_into(&mut acc);

        let timed_out = last_flush.elapsed() >= cfg.flush_interval;
        if !acc.is_empty() && (stopping || acc.len() >= cfg.buffer_bytes || timed_out) {
            let buf = std::mem::take(&mut acc);
            offset = flush_uring(&rt, fd, offset, buf, &queue, &mut acc);
            last_flush = Instant::now();
        }

        if stopping && queue.is_empty() && acc.is_empty() {
            break;
        }
    }
    unsafe {
        libc::close(fd);
    }
}

/// 用 io_uring 协程把 buf 写入 fd (write_all + fsync).
/// 写盘期间双缓冲: 继续 drain 新日志进 next_acc.
///
/// ⭐ 审计 P2 修复: 等待写盘用 `drive_blocking` — in-flight IO 期间在内核
/// `submit_and_wait(1)` 等 CQE. 旧实现 `drive_until_idle` 在该场景只做非阻塞
/// CQE 扫描, 外层 loop 立即重入 = 写盘延迟期间 100% CPU 自旋.
#[cfg(target_os = "linux")]
pub(super) fn flush_uring(
    rt: &scheduler::SchedHandle,
    fd: RawFd,
    offset: u64,
    buf: Vec<u8>,
    queue: &LogQueue,
    next_acc: &mut Vec<u8>,
) -> u64 {
    let done: Rc<RefCell<Option<u64>>> = Rc::new(RefCell::new(None));
    let done2 = done.clone();
    scheduler::spawn_on(
        rt,
        Box::pin(async move {
            let mut off = offset;
            let mut written = 0usize;
            while written < buf.len() {
                match scheduler::io_ops::write(fd, &buf[written..], off).await {
                    Ok(n) if n > 0 => {
                        written += n;
                        off += n as u64;
                    }
                    // 写失败: 放弃本批 (日志不可反压业务), 保留已写偏移
                    _ => break,
                }
            }
            let _ = scheduler::io_ops::fsync(fd).await;
            *done2.borrow_mut() = Some(off);
        }),
    );
    loop {
        if let Some(off) = *done.borrow() {
            return off;
        }
        rt.clone().drive_blocking(256);
        // 双缓冲: 写盘等待期间继续吸收新日志
        queue.drain_into(next_acc);
    }
}

/// 非 Linux 后端：保持同一无锁队列和批量语义，以短轮询替代 eventfd/io_uring。
/// 这条路径优先保证 Windows 原生可运行和退出时落盘；Linux 仍使用原有零空转路径。
#[cfg(not(target_os = "linux"))]
fn backend_main_portable(
    mut file: std::fs::File,
    cfg: BackendConfig,
    queue: Arc<LogQueue>,
    stop: Arc<AtomicBool>,
) {
    use std::io::{Seek, SeekFrom, Write};

    let _ = file.seek(SeekFrom::End(0));
    let mut acc = Vec::with_capacity(cfg.buffer_bytes.saturating_mul(2));
    let mut last_flush = Instant::now();
    // 保持唤醒上界小而固定；Windows MVP 不让日志后台线程忙等。
    let wait = cfg.flush_interval.min(Duration::from_millis(10));
    loop {
        let stopping = stop.load(Ordering::Acquire);
        queue.drain_into(&mut acc);
        let timed_out = last_flush.elapsed() >= cfg.flush_interval;
        if !acc.is_empty() && (stopping || acc.len() >= cfg.buffer_bytes || timed_out) {
            if file.write_all(&acc).is_ok() {
                let _ = file.sync_data();
            }
            acc.clear();
            last_flush = Instant::now();
        }
        if stopping && queue.is_empty() && acc.is_empty() {
            break;
        }
        if !stopping {
            std::thread::sleep(wait);
        }
    }
}

// =====================================================================
// 全局 Logger + 宏
// =====================================================================
