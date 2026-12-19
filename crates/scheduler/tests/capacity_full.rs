//! 容量与有界任务队列回归.

use std::cell::Cell;
use std::rc::Rc;

use scheduler::{SchedHandle, Scheduler, TASK_QUEUE_CAPACITY};

// 网络层默认 max_connections_per_worker = 4096, 每连接 1 协程 + 常驻协程.
const _: () = assert!(scheduler::POOL_SIZE >= 4096 + 64);
const _: () = assert!(TASK_QUEUE_CAPACITY >= scheduler::POOL_SIZE);

#[test]
fn pool_capacity_covers_network_connection_default() {
    let sched = SchedHandle::new(Scheduler::new());
    assert_eq!(sched.task_capacity(), scheduler::POOL_SIZE);
    assert_eq!(sched.available_slots(), scheduler::POOL_SIZE);
    assert_eq!(sched.queued_tasks(), 0);
}

/// 池满时新 task 留在 admission queue; 释放 slot 后按序准入并全部完成.
#[test]
fn full_pool_queues_extra_tasks_until_slots_release() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();

    // 占满全部 slot: 每个 task park 住 (无 IO, 无 CQE).
    for _ in 0..scheduler::POOL_SIZE {
        scheduler::spawn_on(&sched, async {
            scheduler::park_current_coroutine().await;
        });
    }
    let admit_iters = scheduler::POOL_SIZE.div_ceil(200) + 16;
    assert!(sched.clone().drive_until_idle(admit_iters));
    assert_eq!(scheduler::parked_count(), scheduler::POOL_SIZE);
    assert_eq!(sched.available_slots(), 0);

    let ran = Rc::new(Cell::new(0usize));
    for _ in 0..16 {
        let ran = ran.clone();
        scheduler::spawn_on(&sched, async move {
            ran.set(ran.get() + 1);
        });
    }
    assert_eq!(sched.queued_tasks(), 16);

    // 无空闲 slot: 驱动不能覆盖活跃 future, 额外 task 仍排队.
    sched.clone().drive_until_idle(4);
    assert_eq!(ran.get(), 0);
    assert_eq!(sched.queued_tasks(), 16);
    assert_eq!(scheduler::parked_count(), scheduler::POOL_SIZE);

    // 唤醒全部 parked task: 完成并释放 slot, 队列中的额外 task 随后运行.
    for slot_id in 0..scheduler::POOL_SIZE {
        assert!(
            scheduler::unpark(slot_id),
            "slot {slot_id} should be parked"
        );
    }
    assert!(sched.clone().drive_until_idle(16));
    assert_eq!(ran.get(), 16);
    assert_eq!(scheduler::parked_count(), 0);
    assert_eq!(sched.queued_tasks(), 0);
    assert_eq!(sched.available_slots(), scheduler::POOL_SIZE);
}

/// task_queue 有界: 满后 try_submit 返回 Err(future), 不丢任务也不阻塞;
/// 驱动后可全部排空, 被拒绝的 future 完整返回且可重新提交执行.
#[test]
fn task_queue_is_bounded_and_try_submit_reports_full() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();

    let done = Rc::new(Cell::new(0usize));
    for _ in 0..TASK_QUEUE_CAPACITY {
        let done = done.clone();
        let r = sched.try_submit(Box::pin(async move {
            done.set(done.get() + 1);
        }));
        assert!(r.is_ok(), "queue should accept up to capacity");
    }
    assert_eq!(sched.queued_tasks(), TASK_QUEUE_CAPACITY);

    let rejected_ran = Rc::new(Cell::new(false));
    let rejected_ran_c = rejected_ran.clone();
    let rejected = sched.try_submit(Box::pin(async move {
        rejected_ran_c.set(true);
    }));
    assert!(rejected.is_err(), "queue must reject beyond capacity");
    assert_eq!(sched.queued_tasks(), TASK_QUEUE_CAPACITY);

    let max_iters = TASK_QUEUE_CAPACITY.div_ceil(200) * 2 + 16;
    assert!(sched.clone().drive_until_idle(max_iters));
    assert_eq!(done.get(), TASK_QUEUE_CAPACITY);
    assert_eq!(sched.queued_tasks(), 0);
    assert_eq!(sched.available_slots(), scheduler::POOL_SIZE);
    assert!(
        !rejected_ran.get(),
        "rejected future must not be executed silently"
    );

    // 被拒绝的 future 必须完整返还, 排空后重新提交可正常执行.
    let rejected_fut = rejected.expect_err("queue full must return the future");
    assert!(sched.try_submit(rejected_fut).is_ok());
    assert!(sched.clone().drive_until_idle(8));
    assert!(
        rejected_ran.get(),
        "returned future should run after re-submit"
    );
    assert_eq!(sched.queued_tasks(), 0);
    assert_eq!(sched.available_slots(), scheduler::POOL_SIZE);
}

/// 队列满时普通 submit / spawn_on 必须 fail-fast (panic), 不能静默丢任务.
#[test]
#[should_panic(expected = "scheduler task queue full")]
fn spawn_on_fails_fast_when_task_queue_full() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();
    for _ in 0..TASK_QUEUE_CAPACITY {
        assert!(sched.try_submit(Box::pin(async {})).is_ok());
    }
    drop(scheduler::spawn_on(&sched, async {}));
}
