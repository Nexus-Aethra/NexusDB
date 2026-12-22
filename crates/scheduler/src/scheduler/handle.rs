// SchedHandle 方法实现（从 scheduler.rs 拆出）。
use super::*;

impl Clone for SchedHandle {
    fn clone(&self) -> Self {
        Self(std::rc::Rc::clone(&self.0))
    }
}

impl SchedHandle {
    pub fn new(s: Scheduler) -> Self {
        let rc = std::rc::Rc::new(std::cell::RefCell::new(s));
        Self(rc)
    }

    /// crate 内部访问底层 Rc (字段私有, 外部无法绕过所有权约束直接拿 Rc).
    pub(crate) fn rc(&self) -> &std::rc::Rc<std::cell::RefCell<Scheduler>> {
        &self.0
    }
    /// 设当前 scheduler Rc 到 thread-local. 必须在 driver 线程调.
    /// SAFETY: 需保证 self 不会被 drop, 直到 clear.
    pub fn set_current(&self) {
        set_current_scheduler_via_rc(self.0.clone());
    }
    pub fn into_inner(self) -> std::cell::RefCell<Scheduler> {
        std::rc::Rc::try_unwrap(self.0)
            .ok()
            .expect("SchedHandle has multiple owners")
    }

    /// ⭐ 协程 worker 用: 获取 StopHandle, 可被任意线程调 stop() 停止调度.
    pub fn stop_handle(&self) -> StopHandle {
        self.0.borrow().stop_handle()
    }

    /// 非阻塞有界准入 (队列满时返回 Err(future)).
    pub fn try_submit(&self, future: BoxFuture<'static, ()>) -> Result<(), BoxFuture<'static, ()>> {
        self.0.borrow().try_submit(future)
    }

    /// 带优先级的非阻塞有界准入.
    pub fn try_submit_with_priority(
        &self,
        future: BoxFuture<'static, ()>,
        low_priority: bool,
    ) -> Result<(), BoxFuture<'static, ()>> {
        self.0
            .borrow()
            .try_submit_with_priority(future, low_priority)
    }

    /// 任务池容量 (= 最大并发活跃 task 数).
    pub fn task_capacity(&self) -> usize {
        self.0.borrow().task_capacity()
    }

    /// 当前空闲 slot 数 (供入口背压控制).
    pub fn available_slots(&self) -> usize {
        self.0.borrow().available_slots()
    }

    /// 当前排队等待准入的任务数.
    pub fn queued_tasks(&self) -> usize {
        self.0.borrow().queued_tasks()
    }

    /// 已取消但迟到 CQE 尚未回收的请求数 (诊断/测试用).
    pub fn pending_cancel_count(&self) -> usize {
        self.0.borrow().pending_cancel_count()
    }

    /// 非阻塞驱动: 每轮临时 borrow_mut, drive 完成后释放 borrow, 让 wrapper poll 时无冲突.
    ///
    /// ready 空但有 in-flight IO 时只做**非阻塞** CQE 扫描 — 调用方循环重入
    /// 时这是自旋 (CPU ≈ IO 延迟). 需要"等 IO 不烧 CPU"的场景用 `drive_blocking`.
    pub fn drive_until_idle(self, max_iters: usize) -> bool {
        self.drive_inner(max_iters, false)
    }

    /// ⭐ 审计 P2 (logging flush_uring 忙轮询) 修复: 阻塞驱动.
    ///
    /// 与 `drive_until_idle` 同一循环, 唯一区别: ready 空但有 in-flight IO
    /// (registry 非空) 时, 用 `submit_and_wait(1)` 在**内核里**等 CQE 到达,
    /// 不空转烧 CPU. 无 in-flight IO 时行为与 drive_until_idle 一致 (立即返回).
    ///
    /// 用途: log flusher 等 io_uring 写盘/fsync 完成 (`flush_uring`).
    /// 仅限 driver 线程 (bind_driver_thread 强制).
    pub fn drive_blocking(self, max_iters: usize) -> bool {
        self.drive_inner(max_iters, true)
    }

    fn drive_inner(self, max_iters: usize, block_on_inflight: bool) -> bool {
        self.0.borrow_mut().bind_driver_thread();
        let mut total_iters = 0usize;
        for _ in 0..max_iters {
            total_iters += 1;
            // Phase A: 临时 borrow_mut, 提取待 poll 的 future + ready Rc, release borrow.
            // **关键**: 必须在 extract_pending 之前调 drain_task_queue_phase, 否则
            // task_queue 里的新任务永远进不了 pool + ready, 调度卡死.
            let (work, ready_rc): (Vec<(usize, BoxFuture<'static, ()>)>, ReadyQueueHandle) = {
                let mut s = self.0.borrow_mut();
                s.drain_deferred_cancels();
                s.drain_task_queue_phase();
                let hw = s.has_work();
                crate::trace!(
                    "iter={total_iters} phase=A has_work={hw} ready_len={} registry={} in_use={}",
                    crate::ready::len(&s.ready),
                    s.registry.len(),
                    s.pool.in_use()
                );
                if !hw {
                    (Vec::new(), Arc::clone(&s.ready))
                } else {
                    let work = s.extract_pending();
                    let rc = Arc::clone(&s.ready);
                    crate::trace!(
                        "iter={total_iters} extract_pending got={} futures",
                        work.len()
                    );
                    (work, rc)
                }
            };
            if work.is_empty() {
                // work 为空: 先 flush SQ + 非阻塞 drain 已完成 CQE. 不能因为
                // pool 里还有 ParkCurrent 挂起 task 就继续循环/重 poll (会忙循环).
                let mut s = self.0.borrow_mut();
                s.drain_deferred_cancels();
                crate::trace!(
                    "iter={total_iters} phase=A work_empty in_use={} registry={}",
                    s.pool.in_use(),
                    s.registry.len()
                );
                // 保留原有语义: 有未消费 SQE 时 submit_and_wait(1) 等一个 CQE,
                // 否则仅非阻塞 drain; 不能纯自旋耗尽 max_iters 提前返回.
                s.drain_completions_with_submit();
                if s.take_wake_notified() {
                    // wake/stop 事件: 回 Phase A 处理 task_queue 里的 Stop 消息或新 ready.
                    continue;
                }
                if s.has_runnable_work() {
                    continue;
                }
                if block_on_inflight {
                    let stop_requested = s.stop_flag.load(Ordering::Acquire);
                    if !stop_requested && s.registry.has_awaiting_cqe() {
                        // arm wake poll, 让外部 StopHandle::stop() 能打断内核等待.
                        if s.arm_wake_poll() && !s.stop_flag.load(Ordering::Acquire) {
                            s.flush_sq();
                            if s.registry.has_awaiting_cqe() {
                                // 内核里阻塞等至少 1 个 CQE, 不空转.
                                let _ = s.ring.submit_and_wait(1);
                                s.drain_completions();
                            }
                        }
                        if s.take_wake_notified()
                            || s.has_runnable_work()
                            || (!s.stop_flag.load(Ordering::Acquire)
                                && s.registry.has_awaiting_cqe())
                        {
                            continue;
                        }
                    }
                } else if s.registry.has_awaiting_cqe() {
                    // 非阻塞模式保持原有语义: 有 in-flight IO 时由 max_iters
                    // 限制的非阻塞 CQE 扫描循环.
                    continue;
                }
                crate::trace!("iter={total_iters} drive complete after {total_iters} iters");
                break;
            }

            // Phase B: poll 每个 future. 这一步**不持有** self.0 borrow_mut,
            // 允许 io_ops 通过 with_current borrow_mut.
            let mut requeue = Vec::new();
            let mut completed = Vec::new();
            crate::trace!("iter={total_iters} phase=B polling {} futures", work.len());
            for (slot_id, mut fut) in work {
                set_current_slot(slot_id);
                let waker = make_waker(slot_id, &ready_rc);
                let mut cx = Context::from_waker(&waker);
                let r = fut.as_mut().poll(&mut cx);
                crate::trace!(
                    "iter={total_iters} phase=B slot={} → {}",
                    slot_id,
                    match r {
                        Poll::Ready(()) => "Ready",
                        Poll::Pending => "Pending",
                    }
                );
                match r {
                    Poll::Ready(()) => {
                        completed.push(slot_id);
                        clear_current_slot();
                    }
                    Poll::Pending => {
                        requeue.push((slot_id, fut));
                        clear_current_slot();
                    }
                }
            }

            // Phase C: 重新 borrow_mut, 提交完成的 slot + 重新挂起 pending 的 future.
            let mut s = self.0.borrow_mut();
            s.drain_deferred_cancels();
            for slot_id in completed {
                s.cancel_slot_io(slot_id);
                s.pool.release(slot_id);
            }
            for (slot_id, fut) in requeue {
                s.pool.slot(slot_id).future = Some(fut);
            }
            // 同样处理 task_queue 中的新 task + drain CQE (non-blocking).
            s.drain_task_queue_phase();
            s.drain_completions_with_submit(); // non-blocking: ring.submit() + poll
        }
        true
    }
}
