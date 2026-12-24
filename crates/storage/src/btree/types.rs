use std::io;

use page::{PageType, Vpid};

// =====================================================================
// 错误类型
// =====================================================================

/// BTree 路由错误.
#[derive(Debug, thiserror::Error)]
pub enum BTreeError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("page error: {0}")]
    Page(#[from] page::PageError),
    #[error("bad page type at vpid {vpid}: expected Leaf/Internal, got {page_type:?}")]
    BadPageType { vpid: Vpid, page_type: PageType },
    #[error("internal_child returned None at vpid {0}")]
    InternalChildNone(Vpid),
    #[error("root vpid {0} not found")]
    RootNotFound(Vpid),
    #[error("btree page {vpid} was reached twice (cycle or shared subtree)")]
    CycleDetected { vpid: Vpid },
    #[error("page full: split propagation exhausted (deep tree)")]
    SplitExhausted,
}

// =====================================================================
// TravelPath: travel 路径栈
// =====================================================================

/// travel 时穿过的一层 (从 root → ... → leaf parent 顺序).
///
/// - `internal_vpid`: 该层 internal page 的 vpid
/// - `sep_key`: 走到下一层时用的 key (用于 split 传播时重定位)
/// - `child_vpid`: 选中的下一层 child vpid
///
/// **不变量**: 最后一条 step 的 `child_vpid` 是 leaf vpid. leaf parent 是
/// 最后一条 step 的 `internal_vpid`.
#[derive(Clone, Debug)]
pub struct TravelStep {
    pub internal_vpid: Vpid,
    pub sep_key: Vec<u8>,
    pub child_vpid: Vpid,
}

/// 完整 travel 路径.
#[derive(Default, Debug)]
pub struct TravelPath {
    pub(super) stack: Vec<TravelStep>,
}

impl TravelPath {
    pub fn new() -> Self {
        Self { stack: Vec::new() }
    }

    pub fn push(&mut self, step: TravelStep) {
        self.stack.push(step);
    }

    /// 路径深度 (经过的 internal 层数).
    pub fn depth(&self) -> usize {
        self.stack.len()
    }

    pub fn is_empty(&self) -> bool {
        self.stack.is_empty()
    }

    /// leaf 的直接 parent. 如果树高 == 1 (root = leaf), 返回 None.
    pub fn leaf_parent(&self) -> Option<&TravelStep> {
        self.stack.last()
    }

    /// leaf parent 的 vpid (split 时要 update 的 internal).
    pub fn leaf_parent_vpid(&self) -> Option<Vpid> {
        self.stack.last().map(|s| s.internal_vpid)
    }

    /// 沿路径向上的迭代器 (从 leaf parent → ... → root).
    pub fn iter_up(&self) -> impl Iterator<Item = &TravelStep> {
        self.stack.iter().rev()
    }

    /// 把路径里所有 internal 重新记录 (split 后 vpid 流转时, 上层可能用新 vpid).
    /// 简化版: 本文件暂不用 (caller 自己知道 split 后哪些 vpid 变了).
    #[allow(dead_code)]
    pub fn replace(&mut self, old_vpid: Vpid, new_vpid: Vpid) {
        for step in &mut self.stack {
            if step.internal_vpid == old_vpid {
                step.internal_vpid = new_vpid;
            }
            if step.child_vpid == old_vpid {
                step.child_vpid = new_vpid;
            }
        }
    }
}
