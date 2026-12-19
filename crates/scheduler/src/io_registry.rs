//! IoRegistry: 把 io_uring CQE 的 `user_data` 翻译回 slot_id + waker.
//!
//! **设计**: 单线程 owned `HashMap`, 不需要 Mutex. 调度器 `&mut self` 调用.
//! `next_user_data` 仍是 `AtomicU64` (虽然也是单线程用, 但保持原子语义以备未来扩展).
//!
//! ## 取消状态机
//!
//! - 活跃请求在 `inner` 中, 状态由 `result: Option<i32>` 表达:
//!   `None` = 等待内核 CQE (Submitted), `Some` = CQE 已到 (Completed).
//! - Future 在 IO 在途时被 drop: `begin_cancel` 把请求从 `inner` 移到
//!   `cancelling` tombstone, 返回是否仍需提交 `IORING_OP_ASYNC_CANCEL`.
//!   调度器随后只 push cancel SQE 并立即返回, 不再等待 CQE.
//! - 迟到的原请求 CQE 到达时, `consume_cancelled_cqe` 消费 tombstone 并返回
//!   true: 不唤醒、不当作 unknown、也不影响复用后的 slot (user_data 单调唯一).
//! - `awaiting_slots` 维护每个 slot 尚未到达 CQE 的请求计数, 供兜底扫描 O(1)
//!   判断 "该 slot 是否在等内核 IO" (不再每轮分配/排序 Vec).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Waker;

/// 一个挂起的 IO 操作: 哪个 slot 在等, 谁来唤醒.
/// `result` 字段: Some 表示 CQE 已到达, Future poll 时读这个; None 表示还没到.
pub struct IoOpState {
    pub slot_id: usize,
    pub waker: Waker,
    pub result: Option<i32>,
}

/// 单 scheduler 生命周期内的 IO registry 观测快照。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct IoRegistryStats {
    pub registered: u64,
    pub completed: u64,
    pub cancelled: u64,
    pub unknown_cqe: u64,
}

pub struct IoRegistry {
    inner: HashMap<u64, IoOpState>,
    /// 已取消但内核尚未回传原请求 CQE 的 user_data tombstone.
    /// 只用于识别/吸收迟到 CQE, 不参与 has_work / 阻塞等待判定.
    cancelling: HashSet<u64>,
    /// slot_id -> 尚未到达 CQE 的活跃请求数 (只保留计数 > 0 的 slot).
    awaiting_slots: HashMap<usize, usize>,
    next_user_data: AtomicU64,
    stats: IoRegistryStats,
}

impl IoRegistry {
    pub fn new() -> Self {
        Self {
            inner: HashMap::new(),
            cancelling: HashSet::new(),
            awaiting_slots: HashMap::new(),
            next_user_data: AtomicU64::new(1),
            stats: IoRegistryStats::default(),
        }
    }

    fn inc_awaiting(&mut self, slot_id: usize) {
        *self.awaiting_slots.entry(slot_id).or_insert(0) += 1;
    }

    fn dec_awaiting(&mut self, slot_id: usize) {
        if let Some(count) = self.awaiting_slots.get_mut(&slot_id) {
            *count -= 1;
            if *count == 0 {
                self.awaiting_slots.remove(&slot_id);
            }
        }
    }

    /// 从 live 表移除一个 entry, 并同步 awaiting_slots 计数.
    fn remove_live(&mut self, user_data: u64) -> Option<IoOpState> {
        let st = self.inner.remove(&user_data)?;
        if st.result.is_none() {
            self.dec_awaiting(st.slot_id);
        }
        Some(st)
    }

    /// 注册一个 slot + waker, 返回单调递增的 user_data (永不重用).
    pub fn register(&mut self, slot_id: usize, waker: Waker) -> u64 {
        let ud = self.next_user_data.fetch_add(1, Ordering::Relaxed);
        self.inner.insert(
            ud,
            IoOpState {
                slot_id,
                waker,
                result: None,
            },
        );
        self.inc_awaiting(slot_id);
        self.stats.registered += 1;
        ud
    }

    /// ⭐ 2026-10-17 (审计新 P1-16): 非破坏性地查询 CQE 是否已到达.
    pub fn has_result(&self, user_data: u64) -> bool {
        self.inner
            .get(&user_data)
            .map(|s| s.result.is_some())
            .unwrap_or(false)
    }

    /// 取出并移除. Future re-poll 时不再能找到.
    pub fn take(&mut self, user_data: u64) -> Option<IoOpState> {
        self.remove_live(user_data)
    }

    /// 标记某 ud 的 CQE 已到, 存结果. 不移除, 让 io_ops.poll 自己 take.
    /// 返回是否找到对应的 pending registry entry。
    pub fn mark_completed(&mut self, user_data: u64, result: i32) -> bool {
        let (found, awaiting_slot) = match self.inner.get_mut(&user_data) {
            Some(s) => {
                let slot_to_dec = if s.result.is_none() {
                    self.stats.completed += 1;
                    Some(s.slot_id)
                } else {
                    None
                };
                s.result = Some(result);
                (true, slot_to_dec)
            }
            None => (false, None),
        };
        if let Some(slot_id) = awaiting_slot {
            self.dec_awaiting(slot_id);
        }
        found
    }

    /// Future poll 时取结果 (不唤醒).
    ///
    /// ⭐ 修复 (2026-07-24): 只在结果已到达时才 remove entry.
    /// 之前 `remove().and_then()` 在 CQE 未到时也删 entry, 导致后续
    /// mark_completed 找不到注册项, 结果永久丢失, future 永远 Pending
    /// (主动轮询型 driver 如 drive_until_idle 下必现的 heisenbug).
    pub fn take_result(&mut self, user_data: u64) -> Option<i32> {
        let has_result = self
            .inner
            .get(&user_data)
            .is_some_and(|st| st.result.is_some());
        if !has_result {
            return None;
        }
        self.remove_live(user_data).and_then(|st| st.result)
    }

    /// drain_completions 时用: 看 slot_id 但不取走 (已经 mark_completed 了).
    pub fn inner_peek(&self, user_data: u64) -> Option<&IoOpState> {
        self.inner.get(&user_data)
    }

    /// re-poll 时替换 waker (Context 换了新 waker).
    pub fn refresh_waker(&mut self, user_data: u64, new_waker: Waker) {
        if let Some(s) = self.inner.get_mut(&user_data) {
            s.waker = new_waker;
        }
    }

    /// 取消单个 ud (Future 完成或 slot drop). 仅移除 registry entry;
    /// 需要通知内核的调用方请使用 `begin_cancel`.
    pub fn cancel(&mut self, user_data: u64) -> bool {
        let removed = self.remove_live(user_data).is_some();
        if removed {
            self.stats.cancelled += 1;
        }
        removed
    }

    /// 开始异步取消: 从 live 表移除并登记迟到 CQE 的 tombstone.
    ///
    /// 返回 true 表示该请求仍在等待内核 CQE, 调用方应提交 AsyncCancel;
    /// 返回 false 表示 entry 不存在或 CQE 已到 (内核操作已完成, 无需 cancel).
    pub(crate) fn begin_cancel(&mut self, user_data: u64) -> bool {
        let awaiting = match self.inner.get(&user_data) {
            Some(st) => st.result.is_none(),
            None => return false,
        };
        let removed = self.remove_live(user_data).is_some();
        if !removed {
            return false;
        }
        self.stats.cancelled += 1;
        if awaiting {
            self.cancelling.insert(user_data);
            true
        } else {
            false
        }
    }

    /// 消费已取消请求的迟到 CQE tombstone.
    /// 返回 true 表示这是已主动取消的请求, 应静默忽略 (不唤醒/不计 unknown).
    pub(crate) fn consume_cancelled_cqe(&mut self, user_data: u64) -> bool {
        self.cancelling.remove(&user_data)
    }

    /// 某已取消请求是否仍在等待迟到 CQE (供有界同步等待判定).
    pub(crate) fn is_cancelling(&self, user_data: u64) -> bool {
        self.cancelling.contains(&user_data)
    }

    /// 取消某 slot 的所有注册 (RR 强制复用时), 不提交内核取消.
    pub fn cancel_slot(&mut self, slot_id: usize) {
        let _ = self.cancel_slot_pending(slot_id);
    }

    /// 取消某 slot 的全部注册, 返回仍需向内核提交 AsyncCancel 的 user_data 列表.
    ///
    /// 等待 CQE 的请求会登记 tombstone, 使其迟到 CQE 被静默吸收;
    /// CQE 已到的请求直接移除 (内核侧已完成, 无需 cancel).
    pub(crate) fn cancel_slot_pending(&mut self, slot_id: usize) -> Vec<u64> {
        let mut to_remove: Vec<(u64, bool)> = self
            .inner
            .iter()
            .filter(|(_, st)| st.slot_id == slot_id)
            .map(|(&ud, st)| (ud, st.result.is_none()))
            .collect();
        // 保持确定性顺序, 便于调试/测试.
        to_remove.sort_unstable_by_key(|(ud, _)| *ud);
        let mut pending = Vec::new();
        for (ud, awaiting) in to_remove {
            if self.remove_live(ud).is_some() {
                self.stats.cancelled += 1;
                if awaiting {
                    self.cancelling.insert(ud);
                    pending.push(ud);
                }
            }
        }
        pending
    }

    /// 当前 in-flight 操作数 (调试 / has_work 用).
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// 是否有"已提交但 CQE 未到"的注册项 (真正的 in-flight IO).
    ///
    /// `!is_empty()` **不能**等价代替: CQE 已到 (result Some) 但 future 还没
    /// take 的项也留在 registry 里 — 那时内核已无 in-flight 工作, 据此阻塞
    /// (`submit_and_wait(1)`) 会永远等不到下一个 CQE → 死锁 (审计 P2 修复:
    /// logging 单协程场景必现, 生产路径因常有其他 IO 兜底而被掩盖).
    pub fn has_awaiting_cqe(&self) -> bool {
        !self.awaiting_slots.is_empty()
    }

    /// 正在等内核 CQE 的唯一 slot 数.
    pub fn awaiting_slot_count(&self) -> usize {
        self.awaiting_slots.len()
    }

    /// 某 slot 是否有尚未到达 CQE 的请求 (O(1)).
    pub fn is_slot_awaiting_cqe(&self, slot_id: usize) -> bool {
        self.awaiting_slots.contains_key(&slot_id)
    }

    /// 正在等内核 CQE 的 slot_id 集合 (注册了但结果未到).
    ///
    /// 用途: `extract_pending` 兜底扫描排除这些 slot — 它们的 future 重 poll
    /// 只会在 `poll_cqe!` 里空扫一次 CQ 然后 Pending, 是纯用户态自旋
    /// (审计 P2 `flush_uring` 忙轮询的根因), 且会让驱动循环的
    /// "work 空 + 阻塞等 CQE" 分支永远走不到.
    ///
    /// CQE 已到 (result Some) 的 entry 不算: 那些 slot 已被 mark 路径 push
    /// 进 ready, 由 ready 路径 poll, 不依赖兜底.
    pub fn slots_awaiting_cqe(&self) -> Vec<usize> {
        let mut slots: Vec<usize> = self.awaiting_slots.keys().copied().collect();
        slots.sort_unstable();
        slots
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// 记录不属于任何 pending task 的 CQE，例如 AsyncCancel 自身的完成事件。
    pub fn record_unknown_cqe(&mut self) {
        self.stats.unknown_cqe += 1;
    }

    pub fn stats(&self) -> IoRegistryStats {
        self.stats
    }

    /// 已取消但迟到 CQE 尚未回收的 tombstone 数 (诊断/测试用).
    pub fn pending_cancel_count(&self) -> usize {
        self.cancelling.len()
    }
}

impl Default for IoRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Waker;

    fn noop() -> Waker {
        Waker::noop().clone()
    }

    #[test]
    fn begin_cancel_marks_pending_and_late_cqe_is_consumed_once() {
        let mut reg = IoRegistry::new();
        let ud = reg.register(3, noop());
        assert!(reg.has_awaiting_cqe());
        assert!(reg.is_slot_awaiting_cqe(3));

        assert!(reg.begin_cancel(ud), "pending op needs AsyncCancel");
        assert!(!reg.has_awaiting_cqe());
        assert!(!reg.is_slot_awaiting_cqe(3));
        assert_eq!(reg.stats().cancelled, 1);

        // 迟到 CQE: 不唤醒, 不当作 unknown, tombstone 只消费一次.
        assert!(!reg.mark_completed(ud, -125 /* ECANCELED */));
        assert!(reg.consume_cancelled_cqe(ud));
        assert!(!reg.consume_cancelled_cqe(ud));
        assert_eq!(reg.stats().unknown_cqe, 0);
        assert_eq!(reg.len(), 0);
    }

    #[test]
    fn begin_cancel_after_cqe_does_not_request_async_cancel() {
        let mut reg = IoRegistry::new();
        let ud = reg.register(1, noop());
        assert!(reg.mark_completed(ud, 7));
        assert!(!reg.begin_cancel(ud), "completed op must not be cancelled");
        assert_eq!(reg.stats().cancelled, 1);
        assert_eq!(reg.len(), 0);
    }

    #[test]
    fn cancel_slot_pending_returns_only_awaiting_uds() {
        let mut reg = IoRegistry::new();
        let pending = reg.register(4, noop());
        let completed = reg.register(4, noop());
        let other = reg.register(5, noop());
        assert!(reg.mark_completed(completed, 9));

        let cancelled = reg.cancel_slot_pending(4);
        assert_eq!(cancelled, vec![pending]);
        assert!(!reg.is_slot_awaiting_cqe(4));
        assert!(reg.is_slot_awaiting_cqe(5));
        assert!(reg.inner_peek(completed).is_none());
        assert!(reg.inner_peek(pending).is_none());
        assert!(reg.inner_peek(other).is_some());

        // 迟到 CQE 对已 cancel slot 的 pending ud 是正常终态.
        assert!(!reg.mark_completed(pending, -125 /* ECANCELED */));
        assert!(reg.consume_cancelled_cqe(pending));
        assert_eq!(reg.stats().unknown_cqe, 0);
    }
}
