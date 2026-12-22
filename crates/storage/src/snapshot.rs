//! 稳定读视图: 提交代际计数 + 快照令牌.
//!
//! ## 为什么推理需要它
//!
//! 单调推理是「在一份数据视图上迭代到不动点」。若迭代期间数据在变, 闭包可能
//! 永远不收敛, 或者两次相同查询给出不同结论 —— 后者对推理数据库是致命的,
//! 因为结论必须可复现、可解释。
//!
//! ## 为什么不做完整 MVCC
//!
//! 完整 MVCC 需要保留历史版本、维护可见性映射, 与现有 COW 页模型和
//! 单版本 handle table 冲突, 代价远超收益。推理真正需要的只是一个**弱保证**:
//!
//! > 告诉我迭代开始时数据处于哪个提交代际; 结束时再告诉我现在到哪个代际。
//! > 两者相同 = 这轮推导基于稳定视图, 结论可复现; 不同 = 重算。
//!
//! 因此这里只提供:
//! - 单调递增的 `commit_epoch` (每次物理写入 +1)
//! - 轻量快照令牌 `SnapshotToken` (取某一时刻的 epoch)
//! - 稳定性判定 `is_stable_since(token)`
//!
//! ## 语义边界 (必须明确)
//!
//! - 代际计数是**进程内**的: 重启后从 0 开始。它不用于跨重启的版本比较,
//!   只用于「单次推导过程内」判定数据是否变动。
//! - 代际计数**不区分**哪个表/哪个 key 变了。任何写入都推进全局代际。
//!   这是刻意的取舍: 精确到 key 的版本跟踪代价高, 而推理迭代通常很短,
//!   粗粒度重算可接受。
//! - 代际计数**不持久化**。它只是内存观测值, 不参与崩溃恢复。

/// 提交代际: 单调递增, 每次物理写入推进一次.
///
/// 只用于「单次推导过程内」判断数据是否变动, 不跨进程/跨重启比较.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct CommitEpoch(pub u64);

impl CommitEpoch {
    /// 初始代际 (空库).
    pub const ZERO: Self = Self(0);

    /// 原始值.
    pub fn get(self) -> u64 {
        self.0
    }

    /// 推进一代.
    pub fn advance(&mut self) {
        self.0 = self.0.wrapping_add(1);
    }
}

/// 快照令牌: 取视图那一刻的提交代际.
///
/// 典型用法:
/// ```ignore
/// let token = engine.snapshot_token();
/// // ... 在 token 对应的视图上迭代推导 ...
/// if engine.is_stable_since(token) {
///     // 迭代期间无写入, 结论可复现
/// } else {
///     // 数据变了, 需要重算
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotToken {
    epoch: CommitEpoch,
}

impl SnapshotToken {
    /// 由代际构造令牌.
    pub fn new(epoch: CommitEpoch) -> Self {
        Self { epoch }
    }

    /// 令牌对应的代际.
    pub fn epoch(self) -> CommitEpoch {
        self.epoch
    }
}

impl std::fmt::Display for SnapshotToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "snapshot@epoch={}", self.epoch.0)
    }
}

/// 快照稳定性判定结果.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotStatus {
    /// 自令牌以来无写入 —— 视图稳定, 推导结论可复现.
    Stable,
    /// 自令牌以来有写入 —— 视图已变, 结论需重算.
    Stale {
        /// 令牌时的代际.
        token_epoch: u64,
        /// 当前代际.
        current_epoch: u64,
    },
}

impl SnapshotStatus {
    /// 是否稳定.
    pub fn is_stable(self) -> bool {
        matches!(self, Self::Stable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_starts_at_zero() {
        assert_eq!(CommitEpoch::default(), CommitEpoch::ZERO);
        assert_eq!(CommitEpoch::ZERO.get(), 0);
    }

    #[test]
    fn advance_is_monotonic() {
        let mut e = CommitEpoch::ZERO;
        let mut prev = e.get();
        for _ in 0..100 {
            e.advance();
            assert!(e.get() > prev, "代际必须严格递增");
            prev = e.get();
        }
    }

    #[test]
    fn token_captures_epoch() {
        let e = CommitEpoch(7);
        let t = SnapshotToken::new(e);
        assert_eq!(t.epoch(), e);
        assert_eq!(t.to_string(), "snapshot@epoch=7");
    }

    #[test]
    fn status_reports_stable_and_stale() {
        let stable = SnapshotStatus::Stable;
        assert!(stable.is_stable());

        let stale = SnapshotStatus::Stale {
            token_epoch: 3,
            current_epoch: 9,
        };
        assert!(!stale.is_stable());
    }
}
