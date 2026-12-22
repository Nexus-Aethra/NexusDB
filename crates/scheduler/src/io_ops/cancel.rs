// io_ops 取消辅助（从 io_ops.rs 拆出）。
use std::cell::Cell;

use crate::scheduler::{SubmittedOp, with_current};

/// 取消被 future drop 遗留的内核请求.
///
/// - **异步路径** (`wait_for_cqe = false`, 仅 PollFd / SelectRead): 从 registry
///   注销并把 `IORING_OP_ASYNC_CANCEL` 放入 SQ 后立即返回, 不等待 CQE.
///   PollFd 不持有调用方 buffer, 迟到 CQE 通过 tombstone 静默吸收, 不会唤醒
///   或污染复用后的 slot; AsyncCancel 自身的 CQE (user_data=0) 同样被忽略.
/// - **有界等待路径** (`wait_for_cqe = true`, Read/Write/Fsync/Close 及 Fixed
///   变体): 提交 AsyncCancel 后最多等待 `CANCEL_WAIT_TIMEOUT` 让原请求 CQE
///   到达, 确保内核 DMA 已结束, 调用方才可安全复用/释放借出的 buffer
///   (审计 P1-16). 超时则尽力而为返回, 迟到 CQE 仍由 tombstone 吸收.
///
/// 若 drop 发生时 scheduler 不可借用 (borrow 冲突/尚未安装 CURRENT), 把
/// (scheduler_id, user_data, wait_for_cqe) 放入全局 deferred cancel 队列,
/// 由调度器下一次驱动入口按原 wait 语义执行 (Read/Write 仍做有界同步等待,
/// 不降级为异步); scheduler 销毁后对应条目会被丢弃.
pub(super) fn cancel_submitted(user_data: &Cell<Option<SubmittedOp>>, wait_for_cqe: bool) {
    let Some(op) = user_data.take() else {
        return;
    };
    let handled = with_current(|s| {
        if s.id() != op.scheduler_id {
            return false;
        }
        if wait_for_cqe {
            s.cancel_submitted_io_sync(op.user_data);
        } else {
            s.cancel_submitted_io(op.user_data);
        }
        true
    })
    .unwrap_or(false);
    if !handled {
        crate::scheduler::defer_cancel(op.scheduler_id, op.user_data, wait_for_cqe);
    }
}
