// Scheduler impl 子模块：core.
use super::*;

impl Scheduler {
    pub fn new() -> Self {
        let ring = io_uring::IoUring::new(IO_URING_ENTRIES).expect("io_uring setup failed");
        Self::from_ring(ring)
    }

    /// 创建带 SQPOLL 的 Scheduler (T18c).
    ///
    /// `sqpoll_ms`: 内核 SQPOLL 线程空闲超时 (ms). 0 = 禁用 SQPOLL.
    /// 当 `sqpoll_ms > 0` 时, 内核线程自旋轮询 SQ 队列, 减少 submit syscall.
    ///
    /// ## 要求
    /// - Linux kernel ≥ 5.11 (非特权用户也支持)
    /// - 多消耗 1 个 CPU 核心 (内核线程)
    pub fn new_with_sqpoll(sqpoll_ms: u32) -> Self {
        let ring = if sqpoll_ms > 0 {
            let mut builder = io_uring::IoUring::builder();
            builder.setup_sqpoll(sqpoll_ms);
            builder
                .build(IO_URING_ENTRIES)
                .expect("io_uring setup with SQPOLL failed")
        } else {
            io_uring::IoUring::new(IO_URING_ENTRIES).expect("io_uring setup failed")
        };
        Self::from_ring(ring)
    }

    pub(super) fn from_ring(ring: io_uring::IoUring) -> Self {
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        assert!(
            fd >= 0,
            "scheduler wake eventfd failed: {}",
            std::io::Error::last_os_error()
        );
        let wake_fd = Arc::new(unsafe { OwnedFd::from_raw_fd(fd) });
        let id = NEXT_SCHEDULER_ID.fetch_add(1, Ordering::Relaxed);
        register_live_scheduler(id);
        let stop_flag = Arc::new(AtomicBool::new(false));
        Self {
            pool: Pool::new(),
            ready: ready::new_handle(),
            task_queue: Mutex::new(VecDeque::new()),
            stop_flag,
            registry: IoRegistry::new(),
            ring,
            sq_pending: false,
            driver_thread: None,
            id,
            wake_fd,
            wake_poll_armed: false,
            wake_notified: false,
        }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    /// 任务队列容量上限 (有界准入).
    pub fn task_queue_capacity(&self) -> usize {
        TASK_QUEUE_CAPACITY
    }

    /// 当前排队等待准入的 task/控制消息数.
    pub fn queued_tasks(&self) -> usize {
        self.task_queue.lock().unwrap().len()
    }

    /// 任务池容量 (= 最大并发活跃 task 数).
    pub fn task_capacity(&self) -> usize {
        POOL_SIZE
    }

    /// 当前空闲 slot 数.
    pub fn available_slots(&self) -> usize {
        self.pool.available()
    }

    /// 当前活跃 (in-use) slot 数.
    pub fn in_use_slots(&self) -> usize {
        self.pool.in_use()
    }

    pub fn submit(&self, future: BoxFuture<'static, ()>) {
        self.submit_with_priority(future, false);
    }

    /// 非阻塞有界准入: 队列满时返回 Err(future), 不丢失 future 也不阻塞.
    /// 供网络 worker 等调用方在连接/请求入口做背压控制.
    pub fn try_submit(&self, future: BoxFuture<'static, ()>) -> Result<(), BoxFuture<'static, ()>> {
        self.try_submit_with_priority(future, false)
    }

    /// 带优先级的非阻塞有界准入.
    pub fn try_submit_with_priority(
        &self,
        future: BoxFuture<'static, ()>,
        low_priority: bool,
    ) -> Result<(), BoxFuture<'static, ()>> {
        let mut q = self.task_queue.lock().unwrap();
        if q.len() >= TASK_QUEUE_CAPACITY {
            return Err(future);
        }
        q.push_back(InternalMessage::Task(TaskRequest {
            future,
            low_priority,
        }));
        Ok(())
    }

    /// ⭐ G0: 带优先级提交. low_priority=true 的协程在每个 wave 内
    /// 排在普通协程之后, 且每 wave 至多 poll `LOW_PRIO_BUDGET` 个.
    ///
    /// 队列满时 fail-fast (panic): 调度器是单线程的, submit 可能在协程 poll
    /// 内被调用, 阻塞等待会死锁; 需要背压/降级的调用方请用 `try_submit` +
    /// `available_slots` / `queued_tasks` 在入口做准入控制.
    pub fn submit_with_priority(&self, future: BoxFuture<'static, ()>, low_priority: bool) {
        if self.try_submit_with_priority(future, low_priority).is_err() {
            panic!(
                "scheduler task queue full (capacity {TASK_QUEUE_CAPACITY}); use try_submit/available_slots for admission control"
            );
        }
    }

    pub fn stop(&self) {
        let mut q = self.task_queue.lock().unwrap();
        if q.len() < TASK_QUEUE_CAPACITY {
            q.push_back(InternalMessage::Stop);
            drop(q);
        } else {
            drop(q);
            // 队列已满时 Stop 是控制信号, 不占用队列容量, 直接置位.
            self.stop_flag.store(true, Ordering::Release);
        }
        self.wake_driver();
    }

    /// 唤醒可能阻塞在内核等待中的 driver (stop/外部唤醒用).
    pub(super) fn wake_driver(&self) {
        write_wake_eventfd(self.wake_fd.as_raw_fd());
    }

    /// 获取 Send 句柄, 可被任意线程 clone 并调 stop().
    pub fn stop_handle(&self) -> StopHandle {
        StopHandle {
            flag: self.stop_flag.clone(),
            wake_fd: self.wake_fd.clone(),
        }
    }

    /// 获取 &mut IoUring, 供 `FdPool::acquire` 等跨 crate 调用.
    pub fn ring_mut(&mut self) -> &mut io_uring::IoUring {
        &mut self.ring
    }

    pub fn has_work(&self) -> bool {
        if !self.task_queue.lock().unwrap().is_empty() {
            return true;
        }
        if ready::has_any(&self.ready) {
            return true;
        }
        if self.pool.in_use() > 0 {
            return true;
        }
        // 有 in-flight io_uring SQE (还没 CQE) 也要算 work, 否则 driver 会误判空闲退出.
        if !self.registry.is_empty() {
            return true;
        }
        false
    }

    pub fn drive_once(&mut self) {
        // 设置 CURRENT Rc, 让 io_ops 通过 with_current 拿 &mut self.
        // SAFETY: self 在整个 drive_once 调用期间活着, borrow 在函数结束时释放.
        // drive_until_idle 已经在外部 borrow_mut 持有, 此时 CURRENT 已设置.
        self.drive_once_inner();
    }

    pub(super) fn drive_once_inner(&mut self) {
        self.bind_driver_thread();
        self.drain_deferred_cancels();
        // === Phase 1/2: admission queue → 空闲 slot ===
        // 满载时保留队首 task，绝不能回绕覆盖仍在运行的 future。
        {
            let mut q = self.task_queue.lock().unwrap();
            let mut admitted = 0;
            while admitted < BATCH_SIZE {
                match q.pop_front() {
                    Some(InternalMessage::Task(req)) => {
                        let Some(slot_id) = self.pool.acquire() else {
                            q.push_front(InternalMessage::Task(req));
                            break;
                        };
                        let slot = self.pool.slot(slot_id);
                        slot.future = Some(req.future);
                        slot.low_priority = req.low_priority;
                        ready::push(&self.ready, slot_id);
                        admitted += 1;
                    }
                    Some(InternalMessage::Stop) => {
                        self.stop_flag.store(true, Ordering::Release);
                    }
                    None => break,
                }
            }
        }

        // === Phase 3: 把 ready 里的 future 全部 poll ===
        // 关键: poll 期间释放 self 的 &mut borrow, 让 io_ops.poll 能 borrow_mut.
        // 我们 clone Arc<ReadyQueue> 用于构造 waker, 把 future take 出 slot
        // (用 mem::replace), poll 期间 slot borrow 已释放.
        let ready_rc = Arc::clone(&self.ready);
        // ⭐ G0: 本次 drive 内被限额推迟的低优先级 slot (循环结束后才回 ready,
        // 避免同一次 drive 内 drain→回填→drain 死循环).
        let mut deferred_low: Vec<usize> = Vec::new();
        loop {
            let wave = ready::drain(&self.ready);
            if wave.is_empty() {
                break;
            }
            let run = self.partition_wave(wave, &mut deferred_low);
            for slot_id in run {
                set_current_slot(slot_id);
                // take 出 future (slot borrow 在 take 后立即释放).
                let fut = self.pool.slot(slot_id).future.take();
                let Some(mut fut) = fut else {
                    clear_current_slot();
                    continue;
                };
                let waker = make_waker(slot_id, &ready_rc);
                let mut cx = Context::from_waker(&waker);
                let r = fut.as_mut().poll(&mut cx);
                match r {
                    Poll::Ready(()) => {
                        self.cancel_slot_io(slot_id);
                        self.pool.release(slot_id);
                        clear_current_slot();
                    }
                    Poll::Pending => {
                        // 把 future 放回 slot
                        self.pool.slot(slot_id).future = Some(fut);
                        clear_current_slot();
                    }
                }
            }
        }
        // 推迟的低优先级 slot 回 ready, 下次 drive 再跑
        for slot_id in deferred_low {
            ready::push(&self.ready, slot_id);
        }

        // === Phase 4: drain CQE + submit_and_wait (修复 hang) ===
        self.drain_deferred_cancels();
        self.drain_completions_and_wait();
    }

    /// ⭐ G0: wave 分区 — 普通协程在前; 低优先级排后且至多取
    /// `LOW_PRIO_BUDGET` 个, 超额的进 `deferred` (caller 负责回 ready).
    /// 无低优先级协程时行为与分区前完全一致 (no-op).
    pub(super) fn partition_wave(
        &mut self,
        wave: VecDeque<usize>,
        deferred: &mut Vec<usize>,
    ) -> Vec<usize> {
        let mut run: Vec<usize> = Vec::with_capacity(wave.len());
        let mut lows: Vec<usize> = Vec::new();
        for slot_id in wave {
            if self.pool.slot(slot_id).low_priority {
                lows.push(slot_id);
            } else {
                run.push(slot_id);
            }
        }
        let mut budget = LOW_PRIO_BUDGET;
        for slot_id in lows {
            if budget > 0 {
                budget -= 1;
                run.push(slot_id);
            } else {
                deferred.push(slot_id);
            }
        }
        run
    }
}
