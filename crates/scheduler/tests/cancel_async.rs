//! 异步取消回归：drop 不阻塞、迟到 CQE 不串扰、slot 可安全复用.

use std::cell::Cell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use scheduler::{SchedHandle, Scheduler};

fn eventfd(init: u32) -> i32 {
    let fd = unsafe { libc::eventfd(init, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    assert!(fd >= 0, "eventfd creation failed");
    fd
}

fn write_u64(fd: i32) {
    let v: u64 = 1;
    let n = unsafe { libc::write(fd, &v as *const u64 as *const libc::c_void, 8) };
    assert_eq!(n, 8, "eventfd write failed");
}

/// 旧实现: future 的 CQE 已到但未被 future 消费时 drop, cancel_submitted
/// 会同步等待一个永远不会再来的目标 CQE, 固定阻塞 50ms. 新实现必须立即返回.
#[test]
fn dropping_future_after_cqe_arrived_returns_immediately() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();
    let efd = eventfd(0);

    let mut fut = Box::pin(scheduler::io_ops::poll(efd, libc::POLLIN));
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    assert!(fut.as_mut().poll(&mut cx).is_pending());

    // 让 PollAdd 完成并由 drive 标记到 registry (future 本身不再 poll).
    write_u64(efd);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        sched.clone().drive_until_idle(1);
        let completed = scheduler::with_current(|s| s.io_registry_stats().completed).unwrap_or(0);
        if completed >= 1 {
            break;
        }
        assert!(Instant::now() < deadline, "PollAdd CQE was not drained");
        std::thread::sleep(Duration::from_micros(100));
    }

    let before = scheduler::with_current(|s| s.io_registry_stats()).unwrap();
    let t0 = Instant::now();
    drop(fut);
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(10),
        "drop of already-completed op blocked for {elapsed:?}"
    );
    let after = scheduler::with_current(|s| s.io_registry_stats()).unwrap();
    assert_eq!(after.registered, before.registered);
    assert_eq!(after.cancelled, before.cancelled + 1);
    assert_eq!(after.unknown_cqe, before.unknown_cqe);
    assert_eq!(
        scheduler::with_current(|s| s.pending_cancel_count()).unwrap(),
        0,
        "completed op needs no AsyncCancel tombstone"
    );
    unsafe { libc::close(efd) };
}

/// drop 在途 PollAdd 只提交 AsyncCancel 并立即返回; 迟到 CQE 与 cancel CQE
/// (user_data=0) 被吸收, 不记 unknown.
#[test]
fn dropping_inflight_poll_is_non_blocking_and_late_cqe_is_absorbed() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();
    let efd = eventfd(0);

    let mut fut = Box::pin(scheduler::io_ops::poll(efd, libc::POLLIN));
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    assert!(fut.as_mut().poll(&mut cx).is_pending());

    let t0 = Instant::now();
    drop(fut);
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(10),
        "drop of in-flight poll blocked for {elapsed:?}"
    );
    let stats = scheduler::with_current(|s| s.io_registry_stats()).unwrap();
    assert_eq!(stats.cancelled, 1);
    assert_eq!(stats.unknown_cqe, 0);
    assert_eq!(
        scheduler::with_current(|s| s.pending_cancel_count()).unwrap(),
        1
    );

    // 触发迟到 CQE (正常结果或 -ECANCELED) 并驱动到 tombstone 被消费.
    write_u64(efd);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        sched.clone().drive_until_idle(2);
        let pending = scheduler::with_current(|s| s.pending_cancel_count()).unwrap();
        if pending == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "late/cancel CQE not drained");
        std::thread::sleep(Duration::from_micros(100));
    }
    let stats = scheduler::with_current(|s| s.io_registry_stats()).unwrap();
    assert_eq!(
        stats.unknown_cqe, 0,
        "late cancelled CQE / cancel CQE must not count as unknown"
    );
    assert_eq!(stats.cancelled, 1);
    unsafe { libc::close(efd) };
}

/// select_read 胜出后落选 PollAdd 被异步取消; 旧 slot 复用给新 task 后,
/// 旧请求的迟到 CQE 不得唤醒/完成新 task, 也不得污染 registry.
#[test]
fn late_cqe_after_slot_reuse_does_not_affect_new_task() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();
    let winner = eventfd(1);
    let loser = eventfd(0);
    let b_fd = eventfd(0);

    let a_id = Rc::new(Cell::new(usize::MAX));
    let a_which = Rc::new(Cell::new(0u8));
    let a_done = Rc::new(Cell::new(false));
    {
        let a_id = a_id.clone();
        let a_which = a_which.clone();
        let a_done = a_done.clone();
        scheduler::spawn_on(&sched, async move {
            a_id.set(scheduler::current_task_id());
            let w = scheduler::io_ops::select_read(winner, loser).await.unwrap();
            a_which.set(w);
            a_done.set(true);
        });
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while !a_done.get() {
        sched.clone().drive_until_idle(64);
        assert!(Instant::now() < deadline, "task A did not finish");
        std::thread::sleep(Duration::from_micros(100));
    }
    assert_eq!(a_which.get(), 1, "winner fd must win select_read");

    // 立即触发旧 loser 事件, 然后让新 task 复用刚释放的 slot.
    write_u64(loser);

    let b_id = Rc::new(Cell::new(usize::MAX));
    let b_mask = Rc::new(Cell::new(0u32));
    let b_done = Rc::new(Cell::new(false));
    {
        let b_id = b_id.clone();
        let b_mask = b_mask.clone();
        let b_done = b_done.clone();
        scheduler::spawn_on(&sched, async move {
            b_id.set(scheduler::current_task_id());
            let mask = scheduler::io_ops::poll(b_fd, libc::POLLIN).await.unwrap();
            b_mask.set(mask);
            b_done.set(true);
        });
    }
    for _ in 0..8 {
        sched.clone().drive_until_idle(16);
        std::thread::sleep(Duration::from_micros(100));
    }
    assert_eq!(
        b_id.get(),
        a_id.get(),
        "released slot should be reused by task B"
    );
    assert!(
        !b_done.get(),
        "late CQE from task A must not complete reused slot B"
    );

    // B 自己的 fd 可读后才应完成.
    write_u64(b_fd);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !b_done.get() {
        sched.clone().drive_until_idle(64);
        assert!(Instant::now() < deadline, "task B did not finish");
        std::thread::sleep(Duration::from_micros(100));
    }
    assert_ne!(b_mask.get() & libc::POLLIN as u32, 0);

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        sched.clone().drive_until_idle(4);
        if sched.pending_cancel_count() == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "pending cancels not drained");
        std::thread::sleep(Duration::from_micros(100));
    }
    assert_eq!(
        scheduler::with_current(|s| s.io_registry_stats().unknown_cqe).unwrap(),
        0
    );

    unsafe {
        libc::close(winner);
        libc::close(loser);
        libc::close(b_fd);
    }
}

/// drop 发生时 scheduler 正被借用 (with_current 内部): 取消进入 deferred 队列,
/// 释放 borrow 并由下一次驱动入口消费 — 必须登记 tombstone、提交 AsyncCancel,
/// 且迟到/取消 CQE 被吸收, 不残留 unknown CQE.
#[test]
fn drop_during_scheduler_borrow_defers_cancel_and_drains_tombstone() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();
    let efd = eventfd(0);

    let mut fut = Box::pin(scheduler::io_ops::poll(efd, libc::POLLIN));
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    // 提交 PollAdd 并保持 pending, 确保后续 AsyncCancel 针对已注册的内核请求.
    sched.clone().drive_until_idle(1);

    let before =
        scheduler::with_current(|s| (s.io_registry_stats(), s.pending_cancel_count())).unwrap();
    assert_eq!(before.0.registered, 1);
    assert_eq!(before.0.cancelled, 0);

    // 持 &mut Scheduler 期间 drop: 内部 with_current 拿不到 borrow_mut → defer.
    scheduler::with_current(|_s| drop(fut)).expect("current scheduler");
    let deferred =
        scheduler::with_current(|s| (s.io_registry_stats(), s.pending_cancel_count())).unwrap();
    assert_eq!(
        deferred.0.cancelled, before.0.cancelled,
        "borrow 冲突时不应该在 drop 内直接执行取消"
    );
    assert_eq!(
        deferred.0.registered, before.0.registered,
        "deferred 入口前 registry 尚未变化"
    );

    // 下一次驱动入口消费 deferred cancel: 注销 live entry + tombstone + AsyncCancel,
    // 随后原请求 CQE 到达并被 tombstone 吸收.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        sched.clone().drive_until_idle(8);
        let (stats, pending) =
            scheduler::with_current(|s| (s.io_registry_stats(), s.pending_cancel_count())).unwrap();
        if stats.cancelled == before.0.cancelled + 1 && pending == 0 {
            assert_eq!(
                stats.unknown_cqe, before.0.unknown_cqe,
                "deferred cancel 的取消/迟到 CQE 不得记 unknown"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "deferred cancel 未完成: stats={stats:?} pending={pending}"
        );
        std::thread::sleep(Duration::from_micros(100));
    }
    unsafe { libc::close(efd) };
}
