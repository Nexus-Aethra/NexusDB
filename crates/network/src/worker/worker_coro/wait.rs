//! 协程 worker 的等待 future.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use super::super::*;
use scheduler::io_ops as sio;

/// 连接协程等待结果.
pub(super) enum ConnWake {
    /// socket 上有可读/可写/挂断事件 (mask 为 libc::POLL* 位).
    Fd(u32),
    /// 本连接 reply 队列被 unpark 唤醒.
    Reply,
    /// worker shutdown 唤醒.
    Stop,
    /// fd/poll 错误.
    Error,
}

/// 同时等待: socket 事件 (可选) + reply unpark + worker shutdown eventfd.
///
/// 所有等待都注册 ParkCurrent, 因此 new_conn_loop 的 unpark 一定能把
/// 连接协程从任意等待点唤醒并检查 stop; stop_efd 提供第二重唤醒保证.
pub(super) struct ConnWait {
    fd_poll: Option<Pin<Box<dyn Future<Output = std::io::Result<u32>>>>>,
    stop_poll: Pin<Box<dyn Future<Output = std::io::Result<u32>>>>,
    park: Pin<Box<dyn Future<Output = ()>>>,
}

impl ConnWait {
    pub(super) fn new(fd: RawFd, events: libc::c_short, stop_efd: RawFd) -> Self {
        let fd_poll: Option<Pin<Box<dyn Future<Output = std::io::Result<u32>>>>> = if events != 0 {
            Some(Box::pin(sio::poll(fd, events)))
        } else {
            None
        };
        let stop_poll: Pin<Box<dyn Future<Output = std::io::Result<u32>>>> =
            Box::pin(sio::poll(stop_efd, libc::POLLIN));
        let park: Pin<Box<dyn Future<Output = ()>>> = Box::pin(scheduler::park_current_coroutine());
        Self {
            fd_poll,
            stop_poll,
            park,
        }
    }
}

impl Future for ConnWait {
    type Output = ConnWake;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        // 先注册 unpark waker, 避免 poll 注册前 reply 到达丢唤醒.
        if let Poll::Ready(()) = this.park.as_mut().poll(cx) {
            return Poll::Ready(ConnWake::Reply);
        }
        // shutdown 优先于 socket 事件: stop_efd 已就绪时不得再消费新 fd 事件.
        match this.stop_poll.as_mut().poll(cx) {
            Poll::Ready(Ok(_)) => return Poll::Ready(ConnWake::Stop),
            Poll::Ready(Err(_)) => return Poll::Ready(ConnWake::Error),
            Poll::Pending => {}
        }
        if let Some(fd_poll) = this.fd_poll.as_mut() {
            match fd_poll.as_mut().poll(cx) {
                Poll::Ready(Ok(mask)) => return Poll::Ready(ConnWake::Fd(mask)),
                Poll::Ready(Err(_)) => return Poll::Ready(ConnWake::Error),
                Poll::Pending => {}
            }
        }
        Poll::Pending
    }
}

/// 协程读 socket 的结果: 读完成/出错 或 worker shutdown.
pub(super) enum RecvWake {
    Read(std::io::Result<bool>),
    Stop,
}

/// 同时等待 socket io_uring read 与 worker shutdown eventfd.
///
/// 防止 shutdown 时连接协程卡在未完成的 read SQE 上无法退出; read 完成时
/// 丢弃 stop_poll 会取消其残留 SQE (tombstone 吸收迟到 CQE).
pub(super) struct RecvOrStop<'a> {
    read: Pin<Box<dyn Future<Output = std::io::Result<bool>> + 'a>>,
    stop_poll: Pin<Box<dyn Future<Output = std::io::Result<u32>>>>,
}

impl<'a> RecvOrStop<'a> {
    pub(super) fn new(conn: &'a mut ConnState, stop_efd: RawFd) -> Self {
        Self {
            read: Box::pin(conn.recv_async()),
            stop_poll: Box::pin(sio::poll(stop_efd, libc::POLLIN)),
        }
    }
}

impl Future for RecvOrStop<'_> {
    type Output = RecvWake;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        // shutdown 优先: 即使 read 同时可完成也立即返回 Stop, 由 drop 取消读 SQE.
        match this.stop_poll.as_mut().poll(cx) {
            Poll::Ready(Ok(_)) | Poll::Ready(Err(_)) => return Poll::Ready(RecvWake::Stop),
            Poll::Pending => {}
        }
        match this.read.as_mut().poll(cx) {
            Poll::Ready(r) => Poll::Ready(RecvWake::Read(r)),
            Poll::Pending => Poll::Pending,
        }
    }
}
