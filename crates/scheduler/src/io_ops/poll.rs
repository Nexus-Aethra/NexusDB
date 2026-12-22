// PollFd / SelectRead / poll future（从 io_ops.rs 拆出）。
use super::cancel::cancel_submitted;
use crate::scheduler::SubmittedOp;
use crate::scheduler::with_current;
use crate::scheduler::with_current_slot;
use std::cell::Cell;
use std::future::Future;
use std::io;
use std::os::unix::io::RawFd;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

// ---------- PollFd (协程 worker: 监听 socket / eventfd 可读) ----------

struct PollFd {
    fd: RawFd,
    events: libc::c_short,
    user_data: Cell<Option<SubmittedOp>>,
}

impl PollFd {
    fn new(fd: RawFd, events: libc::c_short) -> Self {
        Self {
            fd,
            events,
            user_data: Cell::new(None),
        }
    }
}

/// 把 io_uring CQE result (mask) 转成 io::Result<u32>.
fn map_result_poll(r: i32) -> io::Result<u32> {
    if r < 0 {
        Err(io::Error::from_raw_os_error(-r))
    } else {
        Ok(r as u32)
    }
}

impl Future for PollFd {
    type Output = io::Result<u32>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if let Some(op) = this.user_data.get() {
            let ud = op.user_data;
            if let Some(code) = poll_cqe!(ud, cx, map_result_poll) {
                this.user_data.set(None);
                return Poll::Ready(code);
            }
            return Poll::Pending;
        }

        let slot_id = with_current_slot(|id| id).unwrap_or(0);
        // IORING_OP_POLL_ADD: 注册对 fd 的事件监听, 返回触发的事件 mask.
        let entry =
            io_uring::opcode::PollAdd::new(io_uring::types::Fd(this.fd), this.events as u32)
                .build();
        let op = submit_sqe!(entry, slot_id, cx);
        this.user_data.set(Some(op));
        Poll::Pending
    }
}

impl Drop for PollFd {
    fn drop(&mut self) {
        // PollFd 不借出调用方 buffer, 可异步取消立即返回 (SelectRead/ConnWait 热路径).
        cancel_submitted(&self.user_data, false);
    }
}

/// 公开 API: 等待 fd 上指定的 poll 事件 (如 libc::POLLIN).
/// ⭐ 协程 worker 用: 监听 socket 可读 / reply eventfd 可读, 替代 epoll 的等待.
/// 返回触发的事件 mask. 若 fd 已关闭则返回 error.
pub async fn poll(fd: RawFd, events: libc::c_short) -> io::Result<u32> {
    PollFd {
        fd,
        events,
        user_data: Cell::new(None),
    }
    .await
}

/// ⭐ 组合等待 (协程 worker 多连接优化): socket 可读 (io_uring) 或 被 `unpark` 唤醒.
///
/// 返回: `1` = socket 可读 (POLLIN), `2` = 被 unpark (本协程的 reply 队列有新数据).
///
/// 实现: 同时驱动 `PollFd` (io_uring poll socket) 与 `ParkCurrent` (park 注册
/// waker). 两者任一就绪即返回 — 免 per-conn eventfd 的 syscall (多连接场景瓶颈).
pub async fn select_fd_or_unpark(fd: RawFd) -> io::Result<u8> {
    struct FdOrUnpark {
        fd_poll: PollFd,
        park: crate::park::ParkCurrent,
    }
    impl Future for FdOrUnpark {
        type Output = io::Result<u8>;
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.get_mut();
            // 1. 先注册 unpark waker。这样 reply 在 socket poll 提交前到达也不会丢失。
            if let Poll::Ready(()) = Pin::new(&mut this.park).poll(cx) {
                return Poll::Ready(Ok(2));
            }
            // 2. socket 可读?
            match Pin::new(&mut this.fd_poll).poll(cx) {
                Poll::Ready(Ok(mask)) if mask & libc::POLLIN as u32 != 0 => {
                    return Poll::Ready(Ok(1));
                }
                Poll::Ready(Ok(_)) => {}
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => {}
            }
            Poll::Pending
        }
    }
    FdOrUnpark {
        fd_poll: PollFd::new(fd, libc::POLLIN),
        park: crate::park::ParkCurrent::new(),
    }
    .await
}

// ---------- SelectRead (协程 worker: 同时等待两个 fd 可读) ----------

/// 组合 future: 同时监听 fd1 / fd2 的可读 (POLLIN), 返回哪个先就绪 (1 or 2).
///
/// 内部常驻两个 PollFd (不重建): 每次 poll 重新驱动两者 — 已完成的自动重新 submit,
/// pending 的保持注册. 任一触发时, 其余 PollFd 的残留 CQE 会被 registry 忽略
/// (cancel_slot), 下次 select 重新注册, 无 SQE 累积.
pub struct SelectRead {
    f1: Pin<Box<PollFd>>,
    f2: Pin<Box<PollFd>>,
    done1: bool,
    done2: bool,
}

impl SelectRead {
    pub(crate) fn new(fd1: RawFd, fd2: RawFd) -> Self {
        Self {
            f1: Box::pin(PollFd {
                fd: fd1,
                events: libc::POLLIN,
                user_data: Cell::new(None),
            }),
            f2: Box::pin(PollFd {
                fd: fd2,
                events: libc::POLLIN,
                user_data: Cell::new(None),
            }),
            done1: false,
            done2: false,
        }
    }
}

impl Future for SelectRead {
    type Output = io::Result<u8>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        // 驱动 fd1
        if !this.done1 {
            match this.f1.as_mut().poll(cx) {
                Poll::Ready(Ok(mask)) if mask & libc::POLLIN as u32 != 0 => {
                    this.done1 = true;
                    return Poll::Ready(Ok(1));
                }
                Poll::Ready(Ok(_)) => {} // POLLIN 未置位 (如 HUP), 继续等
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => {}
            }
        }
        // 驱动 fd2
        if !this.done2 {
            match this.f2.as_mut().poll(cx) {
                Poll::Ready(Ok(mask)) if mask & libc::POLLIN as u32 != 0 => {
                    this.done2 = true;
                    return Poll::Ready(Ok(2));
                }
                Poll::Ready(Ok(_)) => {}
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => {}
            }
        }
        Poll::Pending
    }
}

/// 公开 API: 同时等待 fd1 / fd2 可读, 返回哪个先就绪 (1 or 2).
/// ⭐ 协程 worker 用: 连接协程同时监听 socket (fd1) 与 reply eventfd (fd2).
pub async fn select_read(fd1: RawFd, fd2: RawFd) -> io::Result<u8> {
    SelectRead::new(fd1, fd2).await
}
