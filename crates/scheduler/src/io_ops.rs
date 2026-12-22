//! 公开 IO async Future: read / write / fsync / close + fixed file 变体.
//!
//! **设计**: 通过 `crate::scheduler::with_current(|s| ...)` 拿 &mut Scheduler,
//! 访问 registry 和 ring. 闭包返回 poll 结果, 不持有 borrow 跨 await.
//!
//! 闭包模式避免直接 `borrow_mut()` 双重借用问题.
//!
//! ## Fixed file 变体 (T18a)
//!
//! `read_fixed` / `write_fixed` / `fsync_fixed` 使用 `io_uring::types::Fixed(slot)`,
//! opcode 构建器自动设置 `IOSQE_FIXED_FILE` 标志.
//! 调用方需先通过 `FdPool::acquire` 获取 slot.

/// 公共逻辑: 已提交过 → 扫 CQE
/// 返回 `Some(code)` 表示有结果; `None` 表示还没到.
macro_rules! poll_cqe {
    ($ud:expr, $cx:expr, $cancel_code:expr) => {{
        with_current(|s| {
            // ⭐ 批量提交: 扫描 CQ 前先提交攒下的 SQE, 否则 CQE 永不出现
            // (block_on_io 同步忙等路径不经过驱动循环, 靠这里保证正确性).
            s.flush_sq();
            let mut cross_woke: Vec<usize> = Vec::new();
            let mut cq = s.ring.completion();
            cq.sync();
            // 也扫 CQ, 把任何还没 mark 的 CQE 都 mark 进 registry (drain_completions 可能还没跑).
            // 然后用 take_result 拿结果.
            let mut wake_seen = false;
            for cqe in cq {
                let ud = cqe.user_data();
                let result = cqe.result();
                crate::trace!("io_ops CQE ud={} result={}", ud, result);
                if ud == crate::scheduler::WAKE_CQE_USER_DATA {
                    wake_seen = true;
                    continue;
                }
                if ud == crate::scheduler::CANCEL_CQE_USER_DATA {
                    continue;
                }
                // ⭐ 2026-10-17 (审计新 P1-15): 批量 CQ 扫描会 mark **其他**
                // task 的 CQE (drive_once 先 poll 后 drain: 两轮之间到达的
                // CQE 都会被下一个被 poll 任务的扫描消费). 旧实现只 mark 不
                // 唤醒 — owner 永远 park 成 Pending, 且其 CQE 已被消耗、
                // 后续 drain_completions 看到空 CQ → 永久死锁.
                // 与 drain_completions 对齐: mark 后把 owner slot 入 ready
                // (借用规则: cq 持有 s.ring 的借用, 先收集 slot_id,
                //  drop(cq) 后统一入队).
                if s.registry.mark_completed(ud, result) {
                    if let Some(st) = s.registry.inner_peek(ud) {
                        cross_woke.push(st.slot_id);
                    }
                } else if !s.registry.consume_cancelled_cqe(ud) {
                    s.registry.record_unknown_cqe();
                }
            }
            if wake_seen {
                s.on_wake_cqe();
            }
            for slot_id in cross_woke {
                s.wake_slot(slot_id);
            }
            if let Some(r) = s.registry.take_result($ud) {
                crate::trace!("io_ops take_result(ud={}) → {:?}", $ud, r);
                Some(r)
            } else {
                crate::trace!("io_ops take_result(ud={}) → None, refresh waker", $ud);
                s.registry.refresh_waker($ud, $cx.waker().clone());
                None
            }
        })
        .expect("no current scheduler")
        .map($cancel_code)
    }};
}

/// 公共逻辑: 首次 poll → 注册 + push SQE.
///
/// ⭐ 批量提交 (2026-08): push 后**不立即 submit**, 只置 `sq_pending` 标志.
/// 驱动循环在每轮 Phase C / CQ 扫描前统一 `flush_sq()` 一次 submit 提交全部 —
/// 把 N 次 io_uring_enter 合并为 1 次 (协程 worker 每请求 ~20 次 syscall 的
/// 主瓶颈). 正确性由两条路径兜底:
///   - 驱动循环: `drain_completions_*` 开头 flush_sq.
///   - 同步忙等 (block_on_io 不经过驱动循环): `poll_cqe` 扫描 CQ 前 flush_sq.
///
/// SQ 满时 push 失败 → 立即 sync + submit 腾空间重试.
macro_rules! submit_sqe {
    ($entry:expr, $slot_id:expr, $cx:expr) => {{
        with_current(|s| {
            let ud = s.registry.register($slot_id, $cx.waker().clone());
            let e = $entry.user_data(ud);
            s.push_sqe_entry(&e);
            crate::trace!("io_ops submit_sqe(batch) ud={} slot={}", ud, $slot_id);
            SubmittedOp {
                user_data: ud,
                scheduler_id: s.id(),
            }
        })
        .expect("no current scheduler")
    }};
}

mod basic;
mod cancel;
mod fixed;
mod poll;

pub use basic::{close, fsync, read, write};
pub use fixed::{fsync_fixed, read_fixed, read_fixed_buf, write_fixed, write_fixed_buf};
pub use poll::{SelectRead, poll, select_fd_or_unpark, select_read};
