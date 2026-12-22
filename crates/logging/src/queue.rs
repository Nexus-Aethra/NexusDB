// 无锁日志队列与 eventfd 通知（从 lib.rs 拆出）。
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_queue::ArrayQueue;

use super::Level;

#[cfg(target_os = "linux")]
use std::os::unix::io::RawFd;

// =====================================================================

pub(super) const DEFAULT_QUEUE_CAP: usize = 16384;

/// 多生产者无锁日志队列. 前端 push, log 线程 drain.
pub struct LogQueue {
    ring: ArrayQueue<String>,
    #[cfg(target_os = "linux")]
    eventfd: RawFd,
    /// coalesced 通知计数: 首条 push (0→1) 才写 eventfd, 后续搭车.
    pending: AtomicU64,
    /// 背压丢弃计数 (Debug/Trace 队列满时丢弃).
    dropped: AtomicU64,
    /// ⭐ 2026-10-17 (审计新 P1-17): Error/Warn 满队兜底计数 (stderr 直写,
    /// 替代旧实现的无限自旋).
    overflowed: AtomicU64,
}

impl LogQueue {
    pub fn with_capacity(cap: usize) -> Self {
        #[cfg(target_os = "linux")]
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        #[cfg(target_os = "linux")]
        assert!(fd >= 0, "eventfd creation failed");
        Self {
            ring: ArrayQueue::new(cap),
            #[cfg(target_os = "linux")]
            eventfd: fd,
            pending: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            overflowed: AtomicU64::new(0),
        }
    }

    /// 前端 push. 队列满时: Error/Warn 短自旋后 **stderr 兜底** (不丢但
    /// 不挂死), 其余丢弃计数.
    ///
    /// ⭐ 2026-10-17 (审计新 P1-17): 旧实现对 Error/Warn **无限自旋** —
    /// 后端 log 线程死亡/卡住 (fsync 挂死/panic) 时队列持续满, 每条
    /// Error/Warn 都自旋, 拖死所有调用线程 (全局日志死锁连锁). 现在: 64 次
    /// yield 后直写 stderr (不依赖后端, 日志不丢) 并计数.
    pub fn push(&self, level: Level, line: String) {
        let mut item = line;
        let mut spins = 0u32;
        loop {
            match self.ring.push(item) {
                Ok(()) => break,
                Err(rejected) => {
                    if (level as u8) <= Level::Warn as u8 {
                        spins += 1;
                        if spins <= 64 {
                            item = rejected;
                            std::thread::yield_now();
                        } else {
                            self.overflowed.fetch_add(1, Ordering::Relaxed);
                            eprint!("{rejected}"); // stderr 兜底: 不丢, 不挂死
                            return;
                        }
                    } else {
                        self.dropped.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                }
            }
        }
        // coalesced 通知: 首条才写 eventfd
        if self.pending.fetch_add(1, Ordering::AcqRel) == 0 {
            self.notify();
        }
    }

    /// 无条件写 eventfd (shutdown 唤醒用).
    pub fn notify(&self) {
        #[cfg(target_os = "linux")]
        {
            let val: u64 = 1;
            unsafe {
                libc::write(self.eventfd, &val as *const u64 as *const libc::c_void, 8);
            }
        }
    }

    /// log 线程 drain. **先重置 pending 再 pop** (防丢唤醒, 同 inbox 修复).
    pub fn drain_into(&self, acc: &mut Vec<u8>) -> usize {
        self.pending.store(0, Ordering::Release);
        let mut n = 0;
        while let Some(line) = self.ring.pop() {
            acc.extend_from_slice(line.as_bytes());
            n += 1;
        }
        n
    }

    pub fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    /// 累计丢弃条数 (背压).
    /// ⭐ Error/Warn 满队 stderr 兜底的累计次数 (审计新 P1-17 观测).
    pub fn overflowed(&self) -> u64 {
        self.overflowed.load(Ordering::Relaxed)
    }

    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    #[cfg(target_os = "linux")]
    pub fn eventfd(&self) -> RawFd {
        self.eventfd
    }
}

impl Drop for LogQueue {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        unsafe {
            libc::close(self.eventfd);
        }
    }
}

unsafe impl Send for LogQueue {}
unsafe impl Sync for LogQueue {}
