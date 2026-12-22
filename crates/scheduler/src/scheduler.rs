//! Scheduler: 单线程协程调度器 + io_uring 桥.
//!
//! **设计**:
//! - 调度器 `!Send`, 所有方法 `&mut self`, 强制调度线程唯一.
//! - 跨线程入口仅 `task_queue` 一个 Mutex (真正必要的同步).
//! - 跨线程 stop 信号通过 `StopHandle` (克隆出 `Arc<AtomicBool>`, 直接 store).
//! - 其他内部状态全部 owned, 无 Mutex:
//!   - pool: Pool
//!   - ready: Arc<Mutex<VecDeque>> (让 SlotWaker 与 IO 线程共享)
//!   - registry: IoRegistry
//!   - ring: IoUring
//!
//! ## 调度循环 (drive_once)
//!
//! ```text
//! Phase 1: drain task_queue (最多 BATCH_SIZE=200)
//! Phase 2: pool.acquire → push to ready
//! Phase 3: drain ready → poll 每个 future → Ready 则 release slot
//! Phase 4: drain CQE → submit_and_wait(1) — 让内核完成至少 1 个 IO
//! ```
//!
//! ## hang 修复
//!
//! 旧版 Phase 4 仅 `ring.completion()` 不阻塞等. 当所有 future 都 Pending 且
//! 尚无 CQE 就绪时, `has_work() == false`, `run_until_idle` 提前退出 → 测试 hang.
//! 新版在 Phase 4: 有 in-flight IO 时调用 `submit_and_wait(1)` (内核必然完成, 不真阻塞),
//! 否则让出 CPU 100us 避免 spin.

use std::cell::Cell;
use std::collections::{HashSet, VecDeque};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::thread::ThreadId;
use std::time::Duration;

use crate::io_registry::IoRegistry;
use crate::pool::{BoxFuture, POOL_SIZE, Pool};
use crate::ready::{self, ReadyQueueHandle};
use crate::task::{InternalMessage, TaskRequest};
use crate::waker::make_waker;

const BATCH_SIZE: usize = 200;
const PARK_TIMEOUT: Duration = Duration::from_micros(100);
/// ⭐ G0: 每个调度 wave 至多 poll 的低优先级协程数 (后台任务限额).
const LOW_PRIO_BUDGET: usize = 1;
const IO_URING_ENTRIES: u32 = 1024;
/// Read/Write 等借出调用方 buffer 的 Future 被 drop 时, 等待其取消后 CQE 到达
/// 的上界 (保证内核 DMA 结束; 超时后尽力而为返回, 迟到 CQE 仍由 tombstone 吸收).
const CANCEL_WAIT_TIMEOUT: Duration = Duration::from_millis(50);
/// Cancel SQE 的 CQE 不属于任何 task；IoRegistry user_data 从 1 开始分配。
pub(crate) const CANCEL_CQE_USER_DATA: u64 = 0;
/// 内部 wake eventfd PollAdd 的保留 user_data (IoRegistry 从 1 单调分配).
pub(crate) const WAKE_CQE_USER_DATA: u64 = u64::MAX;
/// 任务队列容量上限 (待准入 task + Stop 控制消息). 超限时 `submit` 快速失败,
/// 调用方可用 `try_submit` / `available_slots` 做准入控制; 有界避免队列无界增长.
pub const TASK_QUEUE_CAPACITY: usize = POOL_SIZE * 2;

/// 提交时捕获的调度器身份 + user_data, 用于 drop 时即使 CURRENT 不可用也能
/// 把取消请求延迟到正确 scheduler 的下一次驱动入口.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SubmittedOp {
    pub(crate) user_data: u64,
    pub(crate) scheduler_id: u64,
}

static NEXT_SCHEDULER_ID: AtomicU64 = AtomicU64::new(1);
static HAS_DEFERRED_CANCELS: AtomicBool = AtomicBool::new(false);

struct DeferredCancelState {
    live_schedulers: HashSet<u64>,
    /// (scheduler_id, user_data, wait_for_cqe). wait_for_cqe=true 表示
    /// Read/Write/Fsync/Close 等借出 buffer 的请求, 执行时仍须有界同步等待.
    pending: Vec<(u64, u64, bool)>,
}

fn deferred_cancel_state() -> &'static Mutex<DeferredCancelState> {
    static STATE: OnceLock<Mutex<DeferredCancelState>> = OnceLock::new();
    STATE.get_or_init(|| {
        Mutex::new(DeferredCancelState {
            live_schedulers: HashSet::new(),
            pending: Vec::new(),
        })
    })
}

fn register_live_scheduler(id: u64) {
    let mut state = deferred_cancel_state()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    state.live_schedulers.insert(id);
}

fn unregister_live_scheduler(id: u64) {
    let mut state = deferred_cancel_state()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    state.live_schedulers.remove(&id);
    state.pending.retain(|(sid, _, _)| *sid != id);
    if state.pending.is_empty() {
        HAS_DEFERRED_CANCELS.store(false, Ordering::Release);
    }
}

/// Drop 时 scheduler 不可借用 (borrow 冲突 / 尚未安装 CURRENT) 的取消请求,
/// 由对应 scheduler 的驱动入口统一消费; scheduler 已销毁则直接丢弃.
pub(crate) fn defer_cancel(scheduler_id: u64, user_data: u64, wait_for_cqe: bool) {
    let mut state = deferred_cancel_state()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if state.live_schedulers.contains(&scheduler_id) {
        state.pending.push((scheduler_id, user_data, wait_for_cqe));
        HAS_DEFERRED_CANCELS.store(true, Ordering::Release);
    }
}

fn write_wake_eventfd(fd: RawFd) {
    let v: u64 = 1;
    loop {
        let n = unsafe { libc::write(fd, &v as *const u64 as *const libc::c_void, 8) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
        }
        break;
    }
}

pub struct Scheduler {
    pool: Pool,
    /// ReadyQueue 由 Rc 持有, SlotWaker 也持有 Rc clone, 共享同一对象.
    ready: ReadyQueueHandle,
    task_queue: Mutex<VecDeque<InternalMessage>>,
    /// 调度线程读取 (驱动循环里), 其他线程也可写 (通过 StopHandle).
    stop_flag: Arc<AtomicBool>,
    pub(crate) registry: IoRegistry,
    pub(crate) ring: io_uring::IoUring,
    /// ⭐ 批量提交: SQ ring 里是否有 push 了但还没 submit 的 SQE.
    /// `submit_sqe!` push 后置 true; 所有 CQ 扫描路径 (poll_cqe / drain) 前
    /// 调 `flush_sq()` 一次 submit 提交全部 — 驱动循环攒批 (少 enter), 同步
    /// 忙等路径 (block_on_io) 也能保证 SQE 不被滞留 (正确性).
    pub(crate) sq_pending: bool,
    /// 首次驱动时绑定；后续从另一线程驱动会立即失败，而非无声破坏 Rc/RefCell 契约。
    driver_thread: Option<ThreadId>,
    /// 调度器唯一身份 (用于 deferred cancel 路由).
    id: u64,
    /// 跨线程 stop 唤醒源 (eventfd), StopHandle::stop 写入后经 io_uring PollAdd
    /// 产生 CQE, 打断内核 submit_and_wait(1).
    wake_fd: Arc<OwnedFd>,
    wake_poll_armed: bool,
    wake_notified: bool,
}

/// 跨线程 stop 句柄 (Send). 克隆后任意线程可调 `stop()` 设置 flag 并写 wake eventfd,
/// 调度线程下一帧检测到后退出; 阻塞在 `drive_blocking` 内核等待中也会被唤醒.
#[derive(Clone)]
pub struct StopHandle {
    flag: Arc<AtomicBool>,
    wake_fd: Arc<OwnedFd>,
}

impl StopHandle {
    pub fn stop(&self) {
        self.flag.store(true, Ordering::Release);
        write_wake_eventfd(self.wake_fd.as_raw_fd());
    }
}

mod core;
mod handle;
mod io;
mod run;

impl Default for Scheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        unregister_live_scheduler(self.id);
    }
}

// ---- thread-local: 当前 scheduler (Rc-based, 让 spawn 找得到) ----

thread_local! {
    /// 当前线程的 scheduler Rc clone. 由 SchedHandle::set_current 设置.
    /// io_ops 通过 with_current 拿 Rc, 然后 borrow_mut 拿到 &mut Scheduler.
    static CURRENT: std::cell::RefCell<Option<std::rc::Rc<std::cell::RefCell<Scheduler>>>> =
        const { std::cell::RefCell::new(None) };
}

/// SchedHandle::set_current 用: 设当前 thread 的 CURRENT.
pub(crate) fn set_current_scheduler_via_rc(s: std::rc::Rc<std::cell::RefCell<Scheduler>>) {
    CURRENT.with(|c| *c.borrow_mut() = Some(s));
}

pub(crate) fn clear_current_scheduler() {
    CURRENT.with(|c| *c.borrow_mut() = None);
}

/// io_ops / spawn 用: 通过 thread-local 拿 &mut Scheduler.
/// 闭包返回后 borrow 立即释放, 不会跨 await 持有.
///
/// **关键**: 用 try_borrow_mut 而非 borrow_mut — drive_until_idle 持有 borrow_mut 时,
/// io_ops.poll 触发的 with_current 应该返回 None 或等待; 不应该 panic.
/// 当前选择: try_borrow_mut 失败时 panic (driver 线程上不该有竞争).
pub fn with_current<R>(f: impl FnOnce(&mut Scheduler) -> R) -> Option<R> {
    // TLS 析构阶段 drop future 仍可能尝试清理已提交 IO；此时 scheduler/ring 已在
    // 同一析构链中释放，不能因访问已销毁的 CURRENT 再次 panic/abort。
    CURRENT
        .try_with(|c| {
            let rc = c.borrow();
            let cell = rc.as_ref()?;
            let mut s = cell.try_borrow_mut().ok()?;
            Some(f(&mut s))
        })
        .ok()
        .flatten()
}

// SAFETY: handle 只能以唯一所有权 move 到 driver 线程；运行时会在首次 drive 后绑定
// thread id。它不是 Sync，不能借用共享给多个线程并发驱动。
/// ⭐ 审计 P2 (2026-10-17): **单线程所有权** — 内层 Rc 私有 + **不实现 Send**.
///
/// 旧实现 `pub struct SchedHandle(pub Rc<RefCell<Scheduler>>)` + `unsafe impl
/// Send` + 手写 `Clone`: 调用方可以把 handle clone 后丢到另一个线程 drive —
/// 两个线程同时持有同一 `Rc` (非原子引用计数) 且可能同时 `borrow_mut` 同一个
/// `RefCell`, 这是**真正的 UB** (数据竞争 + 双重 borrow panic), 而 `unsafe
/// impl Send` 让编译器不再拦它. scheduler 的设计前提就是"一个 driver 线程
/// 独占", 现在把这个前提变成类型约束:
/// - 字段私有 → 外部无法直接碰 Rc;
/// - 无 `Send` → 跨线程移动/克隆在编译期即报错 (同线程 clone 仍允许:
///   worker/shard 线程内 spawn 协程需要共享 handle).
pub struct SchedHandle(std::rc::Rc<std::cell::RefCell<Scheduler>>);

// ⭐ Manual Clone (仅同线程共享 scheduler; 跨线程使用已被"无 Send"挡在编译期).

// ---- thread-local: 当前正在 poll 的 slot_id (供 io_ops 注册时拿到) ----

thread_local! {
    static CURRENT_SLOT: Cell<Option<usize>> = const { Cell::new(None) };
}

pub(crate) fn set_current_slot(id: usize) {
    CURRENT_SLOT.with(|c| c.set(Some(id)));
}

pub(crate) fn clear_current_slot() {
    CURRENT_SLOT.with(|c| c.set(None));
}

pub(crate) fn with_current_slot<R>(f: impl FnOnce(usize) -> R) -> Option<R> {
    CURRENT_SLOT.with(|c| c.get().map(f))
}

/// 当前协程的 slot_id (= task_id). 用于 `unpark` 唤醒本协程 (park 机制).
/// 必须在调度线程上被 poll 的协程内调用 (即 spawn 出来的 task).
pub fn current_task_id() -> usize {
    with_current_slot(|id| id).expect("current_task_id() called outside scheduler poll context")
}

#[cfg(test)]
mod p1_15_tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::Context;
    use std::time::Duration;

    /// ⭐ 审计新 P1-15: `poll_cqe!` 的批量 CQ 扫描会消费**其他** task 的 CQE
    /// (drive_once 先 poll 后 drain), 必须把 owner slot 入 ready — 否则 owner
    /// 永远 park 且 CQE 已被消费, 后续 drain 看到空 CQ (永久死锁).
    ///
    /// 白盒构造: 只 poll B 的 future (A 不被 poll), 让 B 的扫描消费 A 的
    /// CQE, 然后断言 A 的 slot 已入 ready.
    #[test]
    fn cross_task_cqe_mark_enqueues_ready() {
        let mkpipe = || {
            let mut fds = [0i32; 2];
            assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
            (fds[0], fds[1])
        };
        let (r1, w1) = mkpipe();
        let (r2, w2) = mkpipe();

        let a_done = Arc::new(AtomicBool::new(false));
        let a2 = a_done.clone();

        let sched = SchedHandle::new(Scheduler::new());
        sched.set_current();

        // A (slot 0): poll(pipe1) — 提交 SQE 后 park
        crate::spawn_on(&sched, async move {
            let _ = crate::io_ops::poll(r1, libc::POLLIN).await;
            a2.store(true, Ordering::Release);
        });
        sched.clone().drive_until_idle(4096);
        assert!(!a_done.load(Ordering::Acquire), "pipe1 未写, A 不应完成");

        // A 的 io 完成 → CQE 到达 (未被 drain)
        let v: u64 = 1;
        unsafe { libc::write(w1, &v as *const u64 as *mut libc::c_void, 8) };
        std::thread::sleep(Duration::from_millis(100));

        // B (slot 1): poll(pipe2) — 永不完成
        crate::spawn_on(&sched, async move {
            let _ = crate::io_ops::poll(r2, libc::POLLIN).await;
        });

        // 白盒第一步 (持 borrow): B 入 pool+ready, 取出 B 的 future
        let (b_slot, mut b_fut, ready_rc) = {
            let rc = CURRENT.with(|c| c.borrow().clone().expect("current"));
            let mut s = rc.borrow_mut();
            s.drain_task_queue_phase();
            let mut work = s.extract_pending();
            assert_eq!(work.len(), 1, "ready 里应只有 B (A 已 park)");
            let (slot, fut) = work.remove(0);
            (slot, fut, Arc::clone(&s.ready))
        };
        // 白盒第二步 (释放 borrow): 只 poll B — 其 CQ 扫描会消费 A 的 CQE
        let waker = make_waker(b_slot, &ready_rc);
        let mut cx = Context::from_waker(&waker);
        set_current_slot(b_slot);
        // 第一次 poll: 注册 + 提交 SQE (不扫 CQ); 第二次: poll_cqe! 扫 CQ —
        // 此时会消费 A 的 CQE.
        let p1 = b_fut.as_mut().poll(&mut cx);
        let p2 = b_fut.as_mut().poll(&mut cx);
        clear_current_slot();
        assert!(
            p1.is_pending() && p2.is_pending(),
            "pipe2 无数据, B 应 Pending"
        );

        // 白盒第三步: B 放回 slot, 检查 ready (修复后 A 已被 B 的扫描入队)
        let rc2 = CURRENT.with(|c| c.borrow().clone().expect("current"));
        let mut s = rc2.borrow_mut();
        s.pool.slot(b_slot).future = Some(b_fut);
        let ready_len = crate::ready::len(&s.ready);
        drop(s);

        assert!(
            ready_len >= 1,
            "P1-15: B 的扫描消费了 A 的 CQE 但未把 A 入队 ready (修复前 A 永久挂起)"
        );

        // 端到端确认: 继续驱动, A 必须完成
        let t0 = std::time::Instant::now();
        while !a_done.load(Ordering::Acquire) {
            sched.clone().drive_until_idle(4096);
            assert!(
                t0.elapsed() < Duration::from_secs(5),
                "A 未被唤醒 — P1-15 死锁"
            );
        }
        unsafe {
            libc::close(r1);
            libc::close(w1);
            libc::close(r2);
            libc::close(w2);
        }
    }

    /// ⭐ 审计新 P1-16: Read future 在 IO 在途时被 drop, 必须**有界**等待
    /// CQE (内核 DMA 可能仍在写 buffer) 后交还 buffer — 旧实现只发异步
    /// cancel 就返回, 调用方立即可复用 buffer → 数据竞争 (UB).
    #[test]
    fn dropped_inflight_read_waits_bounded_and_drains_registry() {
        let mut fds = [0i32; 2];
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        let (r, w) = (fds[0], fds[1]);

        let sched = SchedHandle::new(Scheduler::new());
        sched.set_current();

        let mut buf = [0u8; 64];
        let mut fut = Box::pin(crate::io_ops::read(r, &mut buf, 0));
        // 首次 poll: 提交 SQE (pipe 无数据 → 在途)
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(fut.as_mut().poll(&mut cx).is_pending());

        let before = CURRENT
            .with(|c| c.borrow().clone().expect("current"))
            .borrow()
            .io_registry_stats();
        // drop 在途 future: 必须快速返回 (有界等待), 不得挂死
        let t0 = std::time::Instant::now();
        drop(fut);
        let drop_elapsed = t0.elapsed();
        assert!(
            drop_elapsed < Duration::from_secs(2),
            "drop 在途 read future 耗时 {drop_elapsed:?} — 疑似无界等待"
        );

        // drop 必须已同步等待原请求迟到 CQE 并被 tombstone 吸收 (无残留).
        let (after, pending) = {
            let rc = CURRENT.with(|c| c.borrow().clone().expect("current"));
            let s = rc.borrow();
            (s.io_registry_stats(), s.pending_cancel_count())
        };
        assert_eq!(after.registered, before.registered, "drop 不应留新注册");
        assert_eq!(
            after.cancelled,
            before.cancelled + 1,
            "在途 read 的一次取消应被记录"
        );
        assert_eq!(
            pending, 0,
            "Read drop 必须等待原请求 CQE 并消费 tombstone (DMA 已结束)"
        );
        assert_eq!(after.unknown_cqe, before.unknown_cqe);

        // buffer 交还后可安全复用 (无 sanitizer 报告即通过)
        buf = [0xABu8; 64];
        assert_eq!(buf[0], 0xAB);
        unsafe {
            libc::close(r);
            libc::close(w);
        }
    }
}
