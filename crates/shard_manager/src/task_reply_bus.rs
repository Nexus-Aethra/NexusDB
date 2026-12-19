//! TaskReplyBus: per-worker 无锁回复队列.
//!
//! Shard 执行完 ShardTask 后, 把 TaskResult push 到对应 worker 的 bus.
//! Worker 的 epoll 循环 drain bus 并发送回客户端.
//!
//! 架构: N 个 worker, 每个 worker 一个 bus. Shard → bus[worker_id] → Worker.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_queue::ArrayQueue;

use crate::request::TaskResult;

/// 单个 worker 的回复队列容量.
const REPLY_BUS_CAPACITY: usize = 8192;

struct QueuedResult {
    result: TaskResult,
    enqueued_at: Option<std::time::Instant>,
}

/// 单个 worker 的回复 bus (shard push, worker drain).
pub struct TaskReplyBus {
    ring: ArrayQueue<QueuedResult>,
    /// eventfd: shard push 后通知 worker 有回复可发.
    #[cfg(target_os = "linux")]
    eventfd: std::os::unix::io::RawFd,
    /// ⭐ 通知合并: 自上次 drain 以来的 pending 计数.
    /// 首条 push (0→1) 才写 eventfd, 后续搭车 —— shard 一轮回 N 条
    /// 从 N 次 write syscall 降到 ~1 次.
    pending: AtomicU64,
    /// ⭐ 2026-10-17 (审计新 P1-12): bus 满导致 push 等待的累计次数
    /// (消费端阻塞/过慢的可观测信号).
    full_waits: AtomicU64,
    /// `drain_for_conn` 取走本连接回包时, 其他连接的回包按 conn_id 暂存在这里,
    /// 等下一次 `drain_into`/`try_drain` 按原顺序交付, 不再被丢弃。
    /// 仅在消费端访问; Mutex 保护极端并发 drain 调用。
    stash: Mutex<HashMap<u64, VecDeque<QueuedResult>>>,
    /// 串行化所有消费者 (drain_into/try_drain/drain_for_conn): 避免
    /// drain_into 清空 stash 后、pop ring 前被 drain_for_conn 插入 stash
    /// 造成回包滞留且无 eventfd 唤醒; 也避免并发消费者之间的顺序竞态。
    drain_lock: Mutex<()>,
}

impl TaskReplyBus {
    pub fn new() -> Self {
        Self::with_capacity(REPLY_BUS_CAPACITY)
    }

    /// 自定义容量 (测试用小 ring 验证背压路径).
    pub fn with_capacity(capacity: usize) -> Self {
        #[cfg(target_os = "linux")]
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        #[cfg(target_os = "linux")]
        assert!(fd >= 0, "eventfd creation failed");
        Self {
            ring: ArrayQueue::new(capacity.max(1)),
            #[cfg(target_os = "linux")]
            eventfd: fd,
            pending: AtomicU64::new(0),
            full_waits: AtomicU64::new(0),
            stash: Mutex::new(HashMap::new()),
            drain_lock: Mutex::new(()),
        }
    }

    /// shard 端: push 一个 result + 合并通知 worker.
    pub fn push(&self, result: TaskResult) {
        let mut queued = QueuedResult {
            result,
            enqueued_at: crate::PROBE.is_enabled().then(std::time::Instant::now),
        };
        // ⭐ 2026-10-17 (审计新 P1-12): bus 满时**有界自旋后退避 sleep**.
        // 旧实现无限 yield_now 自旋: 消费端 (worker) 阻塞时 shard 线程
        // 100% CPU 空转, 且整个 shard 数据面停摆. 退避后 CPU 归零, worker
        // drain 出空间后自然恢复 (轮询语义, 无丢唤醒风险); 累计等待次数
        // 计入 full_waits 供观测.
        let mut spins = 0u32;
        loop {
            match self.ring.push(queued) {
                Ok(()) => break,
                Err(rejected) => {
                    queued = rejected;
                    spins += 1;
                    if spins <= 64 {
                        std::thread::yield_now();
                    } else {
                        self.full_waits.fetch_add(1, Ordering::Relaxed);
                        std::thread::sleep(std::time::Duration::from_micros(100));
                    }
                }
            }
        }
        // ⭐ 合并通知: 首条才写 eventfd, 后续搭车
        if self.pending.fetch_add(1, Ordering::AcqRel) == 0 {
            #[cfg(target_os = "linux")]
            {
                let val: u64 = 1;
                unsafe {
                    libc::write(self.eventfd, &val as *const u64 as *const libc::c_void, 8);
                }
            }
        }
    }

    /// worker 端: drain 所有待发送的 results.
    ///
    /// ⭐ 防丢唤醒: 先重置 pending 再 pop —— store 之前的 push 必被本轮
    /// pop 到; store 之后的 push 看到 0 会重新写 eventfd.
    pub fn drain(&self) -> Vec<TaskResult> {
        let mut results = Vec::with_capacity(64);
        self.drain_into(&mut results);
        results
    }

    /// ⭐ 修复 drain_replies 丢回包: 只取指定连接的回包, 其他连接的回包
    /// 暂存在 stash 中, 由后续 `drain_into`/`try_drain` 按原 FIFO 顺序交付.
    ///
    /// 不读取/重置 eventfd 与 pending: 原始 push 写入的唤醒信号保持有效,
    /// 即使本次把其他连接的回包移入 stash, worker 也会再次被唤醒并取走它们;
    /// 同时避免与并发 shard push 的 pending 合并通知产生丢唤醒.
    pub fn drain_for_conn(&self, conn_id: u64) -> Vec<TaskResult> {
        let _drain = self.drain_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut stash = self.stash.lock().expect("reply stash lock");
        // 先处理早先暂存的本连接回包 (更老), 保持同一连接 FIFO.
        let mut matched = Vec::new();
        if let Some(old) = stash.remove(&conn_id) {
            for queued in old {
                record_queue_ns(&queued);
                matched.push(queued.result);
            }
        }
        while let Some(queued) = self.ring.pop() {
            if queued.result.conn_id == conn_id {
                record_queue_ns(&queued);
                matched.push(queued.result);
            } else {
                stash
                    .entry(queued.result.conn_id)
                    .or_default()
                    .push_back(queued);
            }
        }
        matched
    }

    /// Worker 端: drain 到调用方复用的缓冲，避免每次 eventfd 唤醒分配 Vec。
    pub fn drain_into(&self, results: &mut Vec<TaskResult>) {
        let _drain = self.drain_lock.lock().unwrap_or_else(|e| e.into_inner());
        // 先 read eventfd (消耗通知计数)
        #[cfg(target_os = "linux")]
        {
            let mut val: u64 = 0;
            unsafe {
                libc::read(self.eventfd, &mut val as *mut u64 as *mut libc::c_void, 8);
            }
        }
        self.pending.store(0, Ordering::Release);
        results.clear();
        {
            let mut stash = self.stash.lock().expect("reply stash lock");
            for (_, mut queued_list) in stash.drain() {
                while let Some(queued) = queued_list.pop_front() {
                    record_queue_ns(&queued);
                    results.push(queued.result);
                }
            }
        }
        while let Some(queued) = self.ring.pop() {
            record_queue_ns(&queued);
            results.push(queued.result);
        }
    }

    /// 非阻塞 drain (不 read eventfd, 用于 poll 模式).
    pub fn try_drain(&self) -> Vec<TaskResult> {
        let _drain = self.drain_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut results = Vec::with_capacity(64);
        {
            let mut stash = self.stash.lock().expect("reply stash lock");
            for (_, mut queued_list) in stash.drain() {
                while let Some(queued) = queued_list.pop_front() {
                    record_queue_ns(&queued);
                    results.push(queued.result);
                }
            }
        }
        while let Some(queued) = self.ring.pop() {
            record_queue_ns(&queued);
            results.push(queued.result);
        }
        results
    }

    /// 获取 eventfd fd (供 epoll 注册).
    #[cfg(target_os = "linux")]
    pub fn eventfd(&self) -> std::os::unix::io::RawFd {
        self.eventfd
    }

    /// 队列中待处理的 result 数 (含 drain_for_conn 暂存的其他连接回包).
    pub fn len(&self) -> usize {
        let stashed: usize = self
            .stash
            .lock()
            .expect("reply stash lock")
            .values()
            .map(VecDeque::len)
            .sum();
        self.ring.len() + stashed
    }

    /// ⭐ bus 满导致 push 退避等待的累计次数 (审计新 P1-12 观测).
    pub fn full_waits(&self) -> u64 {
        self.full_waits.load(Ordering::Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn record_queue_ns(queued: &QueuedResult) {
    if let Some(enqueued_at) = queued.enqueued_at {
        crate::PROBE
            .reply_bus_queue_ns
            .record(enqueued_at.elapsed().as_nanos() as u64);
    }
}

impl Default for TaskReplyBus {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TaskReplyBus {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        unsafe {
            libc::close(self.eventfd);
        }
    }
}

unsafe impl Send for TaskReplyBus {}
unsafe impl Sync for TaskReplyBus {}

/// 共享引用.
pub type SharedTaskReplyBus = Arc<TaskReplyBus>;

/// 所有 worker 的 reply bus 集合.
/// shard 按 task.worker_id 索引选择目标 bus.
pub struct ReplyBusSet {
    buses: Vec<SharedTaskReplyBus>,
}

impl ReplyBusSet {
    pub fn new(worker_count: usize) -> Self {
        let worker_count = worker_count.max(1);
        let buses: Vec<_> = (0..worker_count)
            .map(|_| Arc::new(TaskReplyBus::new()))
            .collect();
        Self { buses }
    }

    /// 获取指定 worker 的 bus.
    pub fn get(&self, worker_id: u32) -> &SharedTaskReplyBus {
        &self.buses[worker_id as usize % self.buses.len()]
    }

    /// 获取指定 worker 的 bus Arc (用于 worker 持有).
    pub fn get_arc(&self, worker_id: u32) -> SharedTaskReplyBus {
        self.buses[worker_id as usize % self.buses.len()].clone()
    }

    /// worker 数量.
    pub fn worker_count(&self) -> usize {
        self.buses.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request::BatchResult;

    fn res(i: u64) -> TaskResult {
        TaskResult {
            conn_id: i,
            req_id: i,
            group: 0,
            result: BatchResult::PutOk,
        }
    }

    #[test]
    fn push_non_full_no_wait() {
        let bus = TaskReplyBus::with_capacity(4);
        for i in 0..4 {
            bus.push(res(i));
        }
        assert_eq!(bus.full_waits(), 0, "未满时不得计入等待");
        assert_eq!(bus.len(), 4);
    }

    #[test]
    fn push_full_backs_off_instead_of_spinning() {
        // ⭐ 审计新 P1-12: bus 满时 push 必须退避 (旧实现无限自旋烧 CPU).
        let bus = Arc::new(TaskReplyBus::with_capacity(2));
        bus.push(res(0));
        bus.push(res(1));
        assert_eq!(bus.len(), 2);
        let bus2 = bus.clone();
        let h = std::thread::spawn(move || {
            bus2.push(res(2)); // 满 → 退避等待
        });
        // 给退避路径足够的触发时间 (100µs sleep 粒度)
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(bus.full_waits() > 0, "bus 满必须记录退避等待");
        assert!(!h.is_finished(), "未 drain 前 push 不应完成");
        // drain 出空间 → push 恢复
        let drained = bus.drain();
        assert_eq!(drained.len(), 2);
        h.join().unwrap();
        assert_eq!(bus.len(), 1, "drain 后 push 应成功入队");
    }
}
