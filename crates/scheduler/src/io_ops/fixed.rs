// Fixed file / fixed buffer IO future（从 io_ops.rs 拆出）。
use super::cancel::cancel_submitted;
use crate::scheduler::SubmittedOp;
use crate::scheduler::with_current;
use crate::scheduler::with_current_slot;
use std::cell::Cell;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

// ---------- Fixed file 变体 (T18a) ----------

/// 使用 `IOSQE_FIXED_FILE` 读 `slot[offset..offset+buf.len()]` 进 `buf`.
///
/// `slot` 来自 `FdPool::acquire`. 调用方需确保 slot 已注册到当前 ring.
#[allow(dead_code)]
pub async fn read_fixed(slot: u16, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    ReadFixed {
        slot,
        buf,
        offset,
        user_data: Cell::new(None),
    }
    .await
}

/// 使用 `IOSQE_FIXED_FILE` 写 `buf` 到 `slot[offset..]`.
#[allow(dead_code)]
pub async fn write_fixed(slot: u16, buf: &[u8], offset: u64) -> io::Result<usize> {
    WriteFixed {
        slot,
        buf,
        offset,
        user_data: Cell::new(None),
    }
    .await
}

/// 使用 `IOSQE_FIXED_FILE` fsync(slot).
#[allow(dead_code)]
pub async fn fsync_fixed(slot: u16) -> io::Result<()> {
    FsyncFixed {
        slot,
        user_data: Cell::new(None),
    }
    .await
}

// ---------- Fixed file + Fixed buffer 变体 (T18b) ----------

/// 使用 `ReadFixed` opcode: 固定文件 slot + 固定缓冲区 slot.
///
/// `file_slot`: FdPool slot (from `FdPool::acquire`).
/// `buf_slot`: RegisteredBufPool slot (from `RegisteredBufPool::alloc`).
/// `buf_ptr`: 缓冲区指针 (必须与 buf_slot 指向同一内存).
/// `len`: 读取长度.
/// `offset`: 文件偏移.
#[allow(dead_code)]
pub async fn read_fixed_buf(
    file_slot: u16,
    buf_slot: u16,
    buf_ptr: *mut u8,
    len: u32,
    offset: u64,
) -> io::Result<usize> {
    ReadFixedBuf {
        file_slot,
        buf_slot,
        buf_ptr,
        len,
        offset,
        user_data: Cell::new(None),
    }
    .await
}

/// 使用 `WriteFixed` opcode: 固定文件 slot + 固定缓冲区 slot.
#[allow(dead_code)]
pub async fn write_fixed_buf(
    file_slot: u16,
    buf_slot: u16,
    buf_ptr: *const u8,
    len: u32,
    offset: u64,
) -> io::Result<usize> {
    WriteFixedBuf {
        file_slot,
        buf_slot,
        buf_ptr,
        len,
        offset,
        user_data: Cell::new(None),
    }
    .await
}

// ---------- ReadFixed (T18a) ----------

struct ReadFixed<'a> {
    slot: u16,
    buf: &'a mut [u8],
    offset: u64,
    user_data: Cell<Option<SubmittedOp>>,
}

impl<'a> Future for ReadFixed<'a> {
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
            io_uring::types::Fixed(this.slot as u32),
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

impl Drop for ReadFixed<'_> {
    fn drop(&mut self) {
        cancel_submitted(&self.user_data, true);
    }
}

// ---------- WriteFixed (T18a) ----------

struct WriteFixed<'a> {
    slot: u16,
    buf: &'a [u8],
    offset: u64,
    user_data: Cell<Option<SubmittedOp>>,
}

impl<'a> Future for WriteFixed<'a> {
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
            io_uring::types::Fixed(this.slot as u32),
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

impl Drop for WriteFixed<'_> {
    fn drop(&mut self) {
        cancel_submitted(&self.user_data, true);
    }
}

// ---------- FsyncFixed (T18a) ----------

struct FsyncFixed {
    slot: u16,
    user_data: Cell<Option<SubmittedOp>>,
}

impl Future for FsyncFixed {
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
        let entry = io_uring::opcode::Fsync::new(io_uring::types::Fixed(this.slot as u32)).build();
        let op = submit_sqe!(entry, slot_id, cx);
        this.user_data.set(Some(op));
        Poll::Pending
    }
}

impl Drop for FsyncFixed {
    fn drop(&mut self) {
        cancel_submitted(&self.user_data, true);
    }
}

// ---------- ReadFixedBuf (T18b) ----------

struct ReadFixedBuf {
    file_slot: u16,
    buf_slot: u16,
    buf_ptr: *mut u8,
    len: u32,
    offset: u64,
    user_data: Cell<Option<SubmittedOp>>,
}

impl Future for ReadFixedBuf {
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
        let entry = io_uring::opcode::ReadFixed::new(
            io_uring::types::Fixed(this.file_slot as u32),
            this.buf_ptr,
            this.len,
            this.buf_slot,
        )
        .offset(this.offset)
        .build();
        let op = submit_sqe!(entry, slot_id, cx);
        this.user_data.set(Some(op));
        Poll::Pending
    }
}

impl Drop for ReadFixedBuf {
    fn drop(&mut self) {
        cancel_submitted(&self.user_data, true);
    }
}

// ---------- WriteFixedBuf (T18b) ----------

struct WriteFixedBuf {
    file_slot: u16,
    buf_slot: u16,
    buf_ptr: *const u8,
    len: u32,
    offset: u64,
    user_data: Cell<Option<SubmittedOp>>,
}

impl Future for WriteFixedBuf {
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
        let entry = io_uring::opcode::WriteFixed::new(
            io_uring::types::Fixed(this.file_slot as u32),
            this.buf_ptr,
            this.len,
            this.buf_slot,
        )
        .offset(this.offset)
        .build();
        let op = submit_sqe!(entry, slot_id, cx);
        this.user_data.set(Some(op));
        Poll::Pending
    }
}

impl Drop for WriteFixedBuf {
    fn drop(&mut self) {
        cancel_submitted(&self.user_data, true);
    }
}

// ---------- helpers ----------

pub(super) fn map_result_usize(code: i32) -> io::Result<usize> {
    if code >= 0 {
        Ok(code as usize)
    } else {
        Err(io::Error::from_raw_os_error(-code))
    }
}

pub(super) fn map_result_unit(code: i32) -> io::Result<()> {
    if code == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(-code))
    }
}
