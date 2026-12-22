// Scheduler impl 子模块：run.
use super::*;

impl Scheduler {
    /// 把 task_queue 中的新 task 装入 pool + push 到 ready (供 SchedHandle 三阶段驱动).
    pub fn drain_task_queue_phase(&mut self) {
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
    }

    pub fn run_until_idle(&mut self, max_iters: usize) -> bool {
        let mut iters = 0;
        while !self.stop_flag.load(Ordering::Acquire) && self.has_work() && iters < max_iters {
            self.drive_once();
            iters += 1;
        }
        !self.has_work()
    }

    /// ⭐ T19: 带 predicate 的 run_until_idle.
    ///
    /// 每 iter 后检查 `predicate()`. true 立即返回 (不跑完 max_iters).
    /// 用法: caller 线程上 run 一个 scheduler 跑 `ReplyFuture` 等 shard 完成
    /// 通过 reply_bus (跨线程 mpmc) 让 caller 的 waker 唤醒, 触发 polling.
    pub fn run_until<F: FnMut() -> bool>(&mut self, predicate: F, max_iters: usize) -> bool {
        let mut pred = predicate;
        let mut iters = 0;
        while !self.stop_flag.load(Ordering::Acquire)
            && !pred()
            && iters < max_iters
            && self.has_work()
        {
            self.drive_once();
            iters += 1;
        }
        pred()
    }

    pub fn run(&mut self) {
        loop {
            self.drive_once();
            if self.stop_flag.load(Ordering::Acquire) && !self.has_work() {
                break;
            }
        }
    }

    pub(super) fn bind_driver_thread(&mut self) {
        let current = std::thread::current().id();
        match self.driver_thread {
            Some(owner) => assert_eq!(
                owner, current,
                "a Scheduler may only be driven from its original thread"
            ),
            None => self.driver_thread = Some(current),
        }
    }

    /// ⭐ 把 slot  push 进 ready queue (审计新 P1-15: 供 io_ops 的 poll_cqe!
    /// 在 mark **其他** task 的 CQE 后唤醒 owner — 与 drain_completions 的
    /// 入队路径一致).
    pub(crate) fn wake_slot(&mut self, slot_id: usize) {
        crate::ready::push(&self.ready, slot_id);
    }

    /// 是否存在立即可执行的 work (队列有新 task 或 ready 有唤醒的 slot).
    /// 注意: 仅剩 ParkCurrent/AwaitPredicate 挂起 task 时返回 false, 驱动循环
    /// 应退出等待外部事件, 而不是把挂起 future 反复拉出来 poll.
    pub(super) fn has_runnable_work(&self) -> bool {
        if !self.task_queue.lock().unwrap().is_empty() {
            return true;
        }
        ready::has_any(&self.ready)
    }

    pub fn io_registry_stats(&self) -> crate::io_registry::IoRegistryStats {
        self.registry.stats()
    }

    /// 已取消但迟到 CQE 尚未回收的请求数 (诊断/测试用).
    pub fn pending_cancel_count(&self) -> usize {
        self.registry.pending_cancel_count()
    }
}
