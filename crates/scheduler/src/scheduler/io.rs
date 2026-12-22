// Scheduler impl 子模块：io.
use super::*;

impl Scheduler {
    /// 生产路径: 阻塞等待内核完成至少 1 个 IO. 调用于 `drive_once`.
    /// 安全的前提: 有"已提交但 CQE 未到"的注册项 (内核必然完成它).
    ///
    /// ⭐ 审计 P2 修复: 判据从 `!registry.is_empty()` 收紧为
    /// `has_awaiting_cqe()` — CQE 已到但还没被 future take 的项也占着
    /// registry, 那时内核已无 in-flight 工作, `submit_and_wait(1)` 会永远
    /// 等不到下一个 CQE (单协程场景必现死锁; 多协程时被其他 IO 的 CQE
    /// 掩盖). 没有真 in-flight 项时退回 ready 检查 + 短睡眠.
    pub(super) fn drain_completions_and_wait(&mut self) {
        // ⭐ 批量提交: 先提交本轮攒下的 SQE, 否则内核不会执行 → CQE 永不出现.
        self.flush_sq();
        self.drain_completions();
        if self.registry.has_awaiting_cqe() {
            if self.stop_flag.load(Ordering::Acquire) {
                // 已请求停止: 不再阻塞在内核, 避免 shutdown 卡死.
                std::thread::sleep(PARK_TIMEOUT);
                return;
            }
            // 先 arm wake poll, 让外部 StopHandle::stop() 能通过 CQE 打断等待.
            if self.arm_wake_poll() {
                self.flush_sq();
                if self.registry.has_awaiting_cqe() {
                    // submit_and_wait(1) 阻塞直到 1 个 CQE 到达 (真 in-flight 项
                    // 或 wake_fd PollAdd), 不空转烧 CPU.
                    let _ = self.ring.submit_and_wait(1);
                    self.drain_completions();
                }
            }
        } else if !ready::has_any(&self.ready) && !self.take_wake_notified() {
            std::thread::sleep(PARK_TIMEOUT);
        }
    }

    /// 非阻塞 poll + submit 版本 (SchedHandle 驱动用). 不挂起线程, 适合测试.
    pub(super) fn drain_completions_with_submit(&mut self) {
        // ⭐ 批量提交: 把本轮攒下的 SQE 一次性 submit (少 io_uring_enter).
        self.flush_sq();
        self.drain_completions();

        // 检查 SQ ring 是否还有未消费的 SQE.
        // 用 submission() 拿 SQ (调用 .len()), drop 时会 sync head.
        let inflight_sqe = {
            let sq = self.ring.submission();
            sq.len()
        };
        if inflight_sqe > 0 {
            let _ = self.ring.submit_and_wait(1);
            self.drain_completions();
        }
    }

    /// ⭐ 批量提交: 有 pending SQE (push 了没 submit) 时一次性提交.
    /// 由 `submit_sqe!` push 后置位; 所有 CQ 扫描路径 (poll_cqe / drain)
    /// 扫描前调用, 保证 SQE 不被滞留 (block_on_io 同步忙等路径正确性关键).
    pub(crate) fn flush_sq(&mut self) {
        if self.sq_pending {
            let _ = self.ring.submit();
            self.sq_pending = false;
        }
    }

    /// ⭐ 批量提交: 标记有 pending SQE 待提交 (submit_sqe! push 后调用).
    pub(crate) fn mark_sq_pending(&mut self) {
        self.sq_pending = true;
    }

    /// 把一条 SQE 放入 SQ; SQ 满时 sync + submit 腾空间重试, 成功后标记 sq_pending.
    pub(crate) fn push_sqe_entry(&mut self, entry: &io_uring::squeue::Entry) {
        let mut pushed = false;
        while !pushed {
            let mut sq = self.ring.submission();
            match unsafe { sq.push(entry) } {
                Ok(()) => {
                    drop(sq);
                    pushed = true;
                }
                Err(_) => {
                    // SQ 满: sync tail + submit 腾空间后重试 (io_uring 0.6:
                    // push 失败不会更新 tail, 需显式 sync).
                    sq.sync();
                    drop(sq);
                    let _ = self.ring.submit();
                }
            }
        }
        self.mark_sq_pending();
    }

    /// 取消一个已提交但其 future 已被 drop 的 io_uring 请求 (异步非阻塞).
    ///
    /// 用于不借出调用方 buffer 的请求 (PollFd/SelectRead): begin_cancel 移除
    /// live entry 并登记迟到 CQE 的 tombstone; 这里只 push IORING_OP_ASYNC_CANCEL
    /// SQE 并立即返回, 不等待 CQE. AsyncCancel 自身的 CQE 使用保留 user_data=0,
    /// 在 CQ 扫描路径被自然忽略.
    pub(crate) fn cancel_submitted_io(&mut self, target_user_data: u64) {
        if !self.registry.begin_cancel(target_user_data) {
            return;
        }
        self.push_async_cancel(target_user_data);
    }

    /// 取消一个在途 IO 并**有界等待**原请求 CQE 到达 (审计 P1-16).
    ///
    /// 用于 Read/Write/Fsync/Close 及 Fixed 变体: 这些 Future 借出调用方
    /// buffer 或 fd, drop 返回后调用方可能立即复用/释放, 必须确认内核已不再
    /// 访问 (DMA 结束) 才能安全返回. 最多等待 `CANCEL_WAIT_TIMEOUT`; 期间
    /// 扫描到的其他 CQE 仍按正常路径 mark + 唤醒 owner slot, 不丢唤醒.
    pub(crate) fn cancel_submitted_io_sync(&mut self, target_user_data: u64) {
        if !self.registry.begin_cancel(target_user_data) {
            return;
        }
        self.push_async_cancel(target_user_data);
        self.wait_for_cancelled_cqe(target_user_data, CANCEL_WAIT_TIMEOUT);
    }

    /// 有界扫描 CQ, 直到 target 的迟到 CQE (正常结果或 -ECANCELED) 被
    /// tombstone 吸收或超时. 同时消费 wake/cancel 自身 CQE 并唤醒其他 slot.
    pub(super) fn wait_for_cancelled_cqe(&mut self, target_user_data: u64, timeout: Duration) {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            self.flush_sq();
            let mut cross_woke: Vec<usize> = Vec::new();
            let mut wake_seen = false;
            {
                let mut cq = self.ring.completion();
                cq.sync();
                for cqe in cq {
                    let ud = cqe.user_data();
                    let result = cqe.result();
                    if ud == WAKE_CQE_USER_DATA {
                        wake_seen = true;
                        continue;
                    }
                    if ud == CANCEL_CQE_USER_DATA {
                        continue;
                    }
                    if self.registry.mark_completed(ud, result) {
                        if let Some(st) = self.registry.inner_peek(ud) {
                            cross_woke.push(st.slot_id);
                        }
                    } else if !self.registry.consume_cancelled_cqe(ud) {
                        self.registry.record_unknown_cqe();
                    }
                }
            }
            if wake_seen {
                self.on_wake_cqe();
            }
            for slot_id in cross_woke {
                self.wake_slot(slot_id);
            }
            if !self.registry.is_cancelling(target_user_data) {
                return;
            }
            if std::time::Instant::now() >= deadline {
                return;
            }
            std::thread::sleep(Duration::from_micros(100));
        }
    }

    pub(super) fn push_async_cancel(&mut self, target_user_data: u64) {
        let entry = io_uring::opcode::AsyncCancel::new(target_user_data)
            .build()
            .user_data(CANCEL_CQE_USER_DATA);
        self.push_sqe_entry(&entry);
    }

    /// 清理一个已完成 task slot 可能残留的内核 IO 注册 (正常路径为空).
    pub(super) fn cancel_slot_io(&mut self, slot_id: usize) {
        let pending = self.registry.cancel_slot_pending(slot_id);
        for ud in pending {
            self.push_async_cancel(ud);
        }
    }

    pub(super) fn drain_deferred_cancels(&mut self) {
        if !HAS_DEFERRED_CANCELS.load(Ordering::Acquire) {
            return;
        }
        let mut taken = Vec::new();
        {
            let mut state = deferred_cancel_state()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let id = self.id;
            let mut remaining = Vec::with_capacity(state.pending.len());
            for (sid, ud, wait) in state.pending.drain(..) {
                if sid == id {
                    taken.push((ud, wait));
                } else {
                    remaining.push((sid, ud, wait));
                }
            }
            state.pending = remaining;
            if state.pending.is_empty() {
                HAS_DEFERRED_CANCELS.store(false, Ordering::Release);
            }
        }
        for (ud, wait_for_cqe) in taken {
            if wait_for_cqe {
                self.cancel_submitted_io_sync(ud);
            } else {
                self.cancel_submitted_io(ud);
            }
        }
    }

    pub(super) fn drain_wake_eventfd(&self) -> bool {
        let mut v: u64 = 0;
        loop {
            let n = unsafe {
                libc::read(
                    self.wake_fd.as_raw_fd(),
                    &mut v as *mut u64 as *mut libc::c_void,
                    8,
                )
            };
            if n < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return false;
            }
            return n > 0;
        }
    }

    pub(crate) fn on_wake_cqe(&mut self) {
        self.wake_poll_armed = false;
        let _ = self.drain_wake_eventfd();
        self.wake_notified = true;
    }

    pub(super) fn take_wake_notified(&mut self) -> bool {
        std::mem::replace(&mut self.wake_notified, false)
    }

    /// 确保有一个针对 wake_fd 的 PollAdd 在途; 返回 false 表示发现已有 wake
    /// 信号 (已消费并置 wake_notified, 调用方应回到循环顶部检查 stop/任务).
    pub(super) fn arm_wake_poll(&mut self) -> bool {
        if self.wake_poll_armed {
            return true;
        }
        if self.drain_wake_eventfd() {
            self.wake_notified = true;
            return false;
        }
        let entry = io_uring::opcode::PollAdd::new(
            io_uring::types::Fd(self.wake_fd.as_raw_fd()),
            libc::POLLIN as u32,
        )
        .build()
        .user_data(WAKE_CQE_USER_DATA);
        self.push_sqe_entry(&entry);
        self.wake_poll_armed = true;
        true
    }

    pub(super) fn drain_completions(&mut self) {
        let mut to_wake: Vec<usize> = Vec::new();
        let mut wake_seen = false;
        {
            let mut cq = self.ring.completion();
            cq.sync();
            for cqe in cq {
                let ud = cqe.user_data();
                let result = cqe.result();
                if ud == WAKE_CQE_USER_DATA {
                    wake_seen = true;
                    continue;
                }
                if ud == CANCEL_CQE_USER_DATA {
                    continue;
                }
                // mark_completed 不移除, 让 io_ops.poll_cqe 自己取结果 (take_result).
                if self.registry.mark_completed(ud, result) {
                    if let Some(st) = self.registry.inner_peek(ud) {
                        to_wake.push(st.slot_id);
                    }
                } else if !self.registry.consume_cancelled_cqe(ud) {
                    self.registry.record_unknown_cqe();
                }
            }
        }
        if wake_seen {
            self.on_wake_cqe();
        }
        for slot_id in to_wake {
            ready::push(&self.ready, slot_id);
        }
    }

    /// 提取 ready queue 中所有 slot 及其 future (owned). 让外部 poll future 时
    /// 不持有 self borrow, 允许 io_ops 通过 with_current borrow_mut.
    ///
    /// **关键**: ready queue 可能为空 (CQE 已经走另一条路径), 但 pool 里仍有
    /// 挂起的 future. 这里只遍历 Pool 维护的 in-use 活跃 slot 列表做兜底,
    /// 不再扫描 `0..in_use.max(1024)` 的空洞; 等待内核 CQE 或 ParkCurrent 挂起
    /// 的 slot 会被跳过 (不重 poll), 低优先级候选仍遵守每 wave budget.
    pub fn extract_pending(&mut self) -> Vec<(usize, BoxFuture<'static, ()>)> {
        let mut result = Vec::new();
        let wave: VecDeque<usize> = ready::drain(&self.ready);
        // ⭐ G0: 分区 + 低优先级限额; 超额的直接回 ready (下轮 iter 再取,
        // budget 重置). budget >= 1 保证 wave 非空时 run 非空, 兜底扫描不会
        // 被 deferred 误触发.
        let mut deferred: Vec<usize> = Vec::new();
        let run = self.partition_wave(wave, &mut deferred);
        for slot_id in deferred {
            ready::push(&self.ready, slot_id);
        }
        for slot_id in run {
            if let Some(fut) = self.pool.slot(slot_id).future.take() {
                result.push((slot_id, fut));
            }
        }
        if result.is_empty() {
            self.fallback_scan_pending(&mut result);
        }
        result
    }

    /// ready 为空时的兜底扫描: 只遍历真实 in-use slot (O(in_use), 不再 O(1024) 空洞).
    ///
    /// - 跳过正在等待内核 CQE 的 slot (O(1) 查 registry 索引): 重 poll 只会在
    ///   poll_cqe! 空扫 CQ, 纯用户态自旋, 且会让阻塞等待分支永远走不到.
    /// - 跳过 ParkCurrent/AwaitPredicate 挂起的 slot: 它们由 unpark/waker 唤醒,
    ///   不应在无事件时被反复 poll (drive_blocking 忙循环根因).
    /// - 兜底候选仍按低优先级 budget 限额; 超额低优先级 slot 放回 ready.
    pub(super) fn fallback_scan_pending(
        &mut self,
        result: &mut Vec<(usize, BoxFuture<'static, ()>)>,
    ) {
        if self.pool.in_use() == 0 {
            return;
        }
        let active_len = self.pool.active_len();
        let mut low_candidates: Vec<usize> = Vec::new();
        for i in 0..active_len {
            let Some(slot_id) = self.pool.active_slot(i) else {
                break;
            };
            if self.registry.is_slot_awaiting_cqe(slot_id) {
                continue; // 在等内核 IO, 重 poll 无意义
            }
            if crate::park::is_parked(slot_id) {
                continue; // 显式 park 等待外部 unpark, 不应忙轮询
            }
            let low_priority = self.pool.slot(slot_id).low_priority;
            let has_future = self.pool.slot(slot_id).future.is_some();
            if !has_future {
                continue;
            }
            if low_priority {
                low_candidates.push(slot_id);
            } else if let Some(fut) = self.pool.slot(slot_id).future.take() {
                result.push((slot_id, fut));
            }
        }
        let mut budget = LOW_PRIO_BUDGET;
        for slot_id in low_candidates {
            if budget > 0 {
                budget -= 1;
                if let Some(fut) = self.pool.slot(slot_id).future.take() {
                    result.push((slot_id, fut));
                }
            } else {
                ready::push(&self.ready, slot_id);
            }
        }
    }
}
