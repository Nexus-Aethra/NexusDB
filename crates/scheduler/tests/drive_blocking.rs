//! `SchedHandle::drive_blocking` 事件化阻塞等待回归.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use scheduler::{SchedHandle, Scheduler};

struct PollCounter<F> {
    inner: Pin<Box<F>>,
    count: Rc<Cell<usize>>,
}

impl<F: Future> Future for PollCounter<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        this.count.set(this.count.get() + 1);
        this.inner.as_mut().poll(cx)
    }
}

#[cfg(target_os = "linux")]
fn thread_cpu_ticks() -> u64 {
    let tid = unsafe { libc::gettid() };
    let stat = std::fs::read_to_string(format!("/proc/self/task/{tid}/stat")).unwrap();
    let rparen = stat.rfind(')').expect("stat format: comm ends with )");
    let fields: Vec<&str> = stat[rparen + 2..].split_whitespace().collect();
    let utime: u64 = fields[11].parse().unwrap();
    let stime: u64 = fields[12].parse().unwrap();
    utime + stime
}

/// 所有 task 都在等 io_uring CQE 时, drive_blocking 应阻塞在内核而非自旋.
#[test]
fn drive_blocking_waits_in_kernel_for_cqe_without_spinning() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();
    let efd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    assert!(efd >= 0);

    let done = Rc::new(Cell::new(false));
    let done_c = done.clone();
    scheduler::spawn_on(&sched, async move {
        let _ = scheduler::io_ops::poll(efd, libc::POLLIN).await;
        done_c.set(true);
    });
    // 第一轮提交 PollAdd, 然后进入阻塞等待.
    sched.clone().drive_blocking(1);
    assert!(!done.get());

    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        let v: u64 = 1;
        unsafe {
            libc::write(efd, &v as *const u64 as *const libc::c_void, 8);
        }
    });

    let cpu0 = thread_cpu_ticks();
    let t0 = Instant::now();
    sched.clone().drive_blocking(64);
    let wall = t0.elapsed();
    let cpu_ticks = thread_cpu_ticks().saturating_sub(cpu0);

    assert!(done.get(), "poll task should complete after eventfd write");
    assert!(
        wall >= Duration::from_millis(150),
        "should wait for background event (~200ms), got {wall:?}"
    );
    assert!(
        cpu_ticks < 8,
        "drive_blocking spun in userspace: {cpu_ticks} ticks over {wall:?}"
    );
    unsafe { libc::close(efd) };
}

/// 仅 ParkCurrent 挂起 (无 CQE) 时不得把 parked future 反复拉出来 poll;
/// drive_blocking 应立即返回, unpark 后才再次 poll 并完成.
#[test]
fn drive_blocking_does_not_repoll_parked_task() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();

    let polls = Rc::new(Cell::new(0usize));
    let done = Rc::new(Cell::new(false));
    let task_id = Rc::new(Cell::new(usize::MAX));
    {
        let polls = polls.clone();
        let done = done.clone();
        let task_id = task_id.clone();
        scheduler::spawn_on(&sched, async move {
            task_id.set(scheduler::current_task_id());
            let park = scheduler::park_current_coroutine();
            PollCounter {
                inner: Box::pin(park),
                count: polls,
            }
            .await;
            done.set(true);
        });
    }

    sched.clone().drive_until_idle(16);
    assert_eq!(scheduler::parked_count(), 1);
    assert_eq!(polls.get(), 1, "task polled once before parking");
    assert!(!done.get());

    let t0 = Instant::now();
    sched.clone().drive_blocking(256);
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(100),
        "drive_blocking with only parked tasks should return promptly, took {elapsed:?}"
    );
    assert_eq!(polls.get(), 1, "parked task must not be re-polled");
    assert!(!done.get());

    assert!(scheduler::unpark(task_id.get()));
    sched.clone().drive_blocking(16);
    assert!(done.get(), "unparked task should complete");
    assert_eq!(polls.get(), 2);
}

/// 外部 StopHandle::stop() 写入 wake eventfd, 必须能打断阻塞在内核中的
/// drive_blocking, 使其及时返回.
#[test]
fn stop_handle_wakes_blocked_drive_blocking() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();
    let efd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    assert!(efd >= 0);

    let done = Rc::new(Cell::new(false));
    let done_c = done.clone();
    scheduler::spawn_on(&sched, async move {
        let _ = scheduler::io_ops::poll(efd, libc::POLLIN).await;
        done_c.set(true);
    });
    sched.clone().drive_blocking(1);
    assert!(!done.get());

    let stop = sched.stop_handle();
    let stopper = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(150));
        stop.stop();
    });

    let t0 = Instant::now();
    sched.clone().drive_blocking(64);
    let elapsed = t0.elapsed();
    stopper.join().unwrap();

    assert!(
        elapsed >= Duration::from_millis(100),
        "should have been blocked before stop, got {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "StopHandle::stop did not wake blocked drive_blocking: {elapsed:?}"
    );
    assert!(!done.get(), "eventfd was never written");
    unsafe { libc::close(efd) };
}

/// 仅剩等待内核 CQE 的 slot 时, 兜底扫描不得把它反复拉出来 poll (用户态自旋);
/// CQE 到达后才由 wake 路径重新 poll 并完成.
#[test]
fn drive_extract_does_not_repoll_awaiting_cqe_slot() {
    let sched = SchedHandle::new(Scheduler::new());
    sched.set_current();
    let efd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    assert!(efd >= 0);

    let polls = Rc::new(Cell::new(0usize));
    let done = Rc::new(Cell::new(false));
    {
        let polls = polls.clone();
        let done = done.clone();
        scheduler::spawn_on(&sched, async move {
            let fut = scheduler::io_ops::poll(efd, libc::POLLIN);
            PollCounter {
                inner: Box::pin(fut),
                count: polls,
            }
            .await
            .unwrap();
            done.set(true);
        });
    }

    sched.clone().drive_until_idle(4);
    assert_eq!(polls.get(), 1, "首次 poll 提交 PollAdd 后返回 Pending");
    assert!(!done.get());

    // 非阻塞驱动的后续迭代不得重 poll 等 CQE 的 slot.
    sched.clone().drive_until_idle(32);
    assert_eq!(polls.get(), 1, "等待内核 CQE 的 slot 不应被兜底扫描重 poll");

    let v: u64 = 1;
    unsafe {
        libc::write(efd, &v as *const u64 as *const libc::c_void, 8);
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while !done.get() {
        sched.clone().drive_until_idle(64);
        assert!(Instant::now() < deadline, "CQE 到达后任务应被唤醒并完成");
        std::thread::sleep(Duration::from_micros(100));
    }
    assert_eq!(polls.get(), 2);
    unsafe { libc::close(efd) };
}
