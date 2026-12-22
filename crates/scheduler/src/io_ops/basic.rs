// 基础 read/write/fsync/close future（从 io_ops.rs 拆出）。
use super::cancel::cancel_submitted;
use super::fixed::{map_result_unit, map_result_usize};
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

/// 公开 API: 读 `fd[offset..offset+buf.len()]` 进 `buf`.
pub async fn read(fd: RawFd, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    Read {
        fd,
        buf,
        offset,
        user_data: Cell::new(None),
    }
    .await
}

/// 公开 API: 写 `buf` 到 `fd[offset..]`.
pub async fn write(fd: RawFd, buf: &[u8], offset: u64) -> io::Result<usize> {
    Write {
        fd,
        buf,
        offset,
        user_data: Cell::new(None),
    }
    .await
}

/// 公开 API: fsync(fd).
pub async fn fsync(fd: RawFd) -> io::Result<()> {
    Fsync {
        fd,
        user_data: Cell::new(None),
    }
    .await
}

/// 公开 API: close(fd).
pub async fn close(fd: RawFd) -> io::Result<()> {
    Close {
        fd,
        user_data: Cell::new(None),
    }
    .await
}

// ---------- Read ----------

struct Read<'a> {
    fd: RawFd,
    buf: &'a mut [u8],
    offset: u64,
    user_data: Cell<Option<SubmittedOp>>,
}

impl<'a> Future for Read<'a> {
    type Output = io::Result<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if let Some(op) = this.user_data.get() {
            let ud = op.user_data;
            if let Some(code) = poll_cqe!(ud, cx, map_result_usize) {
                this.user_data.set(None);
                return Poll::Ready(code);
            }
            return Poll::Pending;
        }

        let slot_id = with_current_slot(|id| id).unwrap_or(0);
        let entry = io_uring::opcode::Read::new(
            io_uring::types::Fd(this.fd),
            this.buf.as_mut_ptr(),
            this.buf.len() as u32,
        )
        .offset(this.offset)
        .build();
        let op = submit_sqe!(entry, slot_id, cx);
        this.user_data.set(Some(op));
        Poll::Pending
    }
}

impl Drop for Read<'_> {
    fn drop(&mut self) {
        cancel_submitted(&self.user_data, true);
    }
}

// ---------- Write ----------

struct Write<'a> {
    fd: RawFd,
    buf: &'a [u8],
    offset: u64,
    user_data: Cell<Option<SubmittedOp>>,
}

impl<'a> Future for Write<'a> {
    type Output = io::Result<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if let Some(op) = this.user_data.get() {
            let ud = op.user_data;
            if let Some(code) = poll_cqe!(ud, cx, map_result_usize) {
                this.user_data.set(None);
                return Poll::Ready(code);
            }
            return Poll::Pending;
        }

        let slot_id = with_current_slot(|id| id).unwrap_or(0);
        let entry = io_uring::opcode::Write::new(
            io_uring::types::Fd(this.fd),
            this.buf.as_ptr(),
            this.buf.len() as u32,
        )
        .offset(this.offset)
        .build();
        let op = submit_sqe!(entry, slot_id, cx);
        this.user_data.set(Some(op));
        Poll::Pending
    }
}

impl Drop for Write<'_> {
    fn drop(&mut self) {
        cancel_submitted(&self.user_data, true);
    }
}

// ---------- Fsync ----------

struct Fsync {
    fd: RawFd,
    user_data: Cell<Option<SubmittedOp>>,
}

impl Future for Fsync {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if let Some(op) = this.user_data.get() {
            let ud = op.user_data;
            if let Some(code) = poll_cqe!(ud, cx, map_result_unit) {
                this.user_data.set(None);
                return Poll::Ready(code);
            }
            return Poll::Pending;
        }

        let slot_id = with_current_slot(|id| id).unwrap_or(0);
        let entry = io_uring::opcode::Fsync::new(io_uring::types::Fd(this.fd)).build();
        let op = submit_sqe!(entry, slot_id, cx);
        this.user_data.set(Some(op));
        Poll::Pending
    }
}

impl Drop for Fsync {
    fn drop(&mut self) {
        cancel_submitted(&self.user_data, true);
    }
}

// ---------- Close ----------

struct Close {
    fd: RawFd,
    user_data: Cell<Option<SubmittedOp>>,
}

impl Future for Close {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if let Some(op) = this.user_data.get() {
            let ud = op.user_data;
            if let Some(code) = poll_cqe!(ud, cx, map_result_unit) {
                this.user_data.set(None);
                return Poll::Ready(code);
            }
            return Poll::Pending;
        }

        let slot_id = with_current_slot(|id| id).unwrap_or(0);
        let entry = io_uring::opcode::Close::new(io_uring::types::Fd(this.fd)).build();
        let op = submit_sqe!(entry, slot_id, cx);
        this.user_data.set(Some(op));
        Poll::Pending
    }
}

impl Drop for Close {
    fn drop(&mut self) {
        cancel_submitted(&self.user_data, true);
    }
}
