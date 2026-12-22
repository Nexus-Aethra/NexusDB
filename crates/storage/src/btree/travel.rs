use page::{PageType, Vpid, internal_child, page_type};

use crate::pager::Pager;

use super::types::{BTreeError, TravelPath, TravelStep};

// =====================================================================
// travel_to_leaf
// =====================================================================

/// 沿 key 从 root_vpid 一路 travel 到 leaf. 返回 (leaf_vpid, travel_path).
///
/// **算法**:
/// - current = root_vpid
/// - loop:
///   - 读 current page
///   - Leaf → 返回 (current, path)
///   - Internal → 调 `internal_child(page, key)` 选 child → push step → current = child
pub async fn travel_to_leaf(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
) -> Result<(Vpid, TravelPath), BTreeError> {
    let mut path = TravelPath::new();
    let mut current_vpid = root_vpid;
    let mut depth = 0usize;
    const MAX_DEPTH: usize = 16; // 防御性: 16 层 ≈ 16^32 entries, 远超实际

    loop {
        if depth > MAX_DEPTH {
            return Err(BTreeError::SplitExhausted);
        }
        let page = pager.read(current_vpid).await?;
        let pt = page_type(&page[..]);
        match pt {
            PageType::Leaf => {
                crate::page_pool::recycle(page);
                return Ok((current_vpid, path));
            }
            PageType::Internal => {
                let child_vpid = internal_child(&page[..], key)
                    .ok_or(BTreeError::InternalChildNone(current_vpid))?;
                path.push(TravelStep {
                    internal_vpid: current_vpid,
                    sep_key: key.to_vec(),
                    child_vpid,
                });
                // ⭐ 热路径优化: 中间页用完归还页池
                crate::page_pool::recycle(page);
                current_vpid = child_vpid;
                depth += 1;
            }
            other => {
                // ⭐ DIAG: 坏页诊断 — dump 页头 + meta 映射 (NLOG_DIAG=1)
                if std::env::var("NLOG_DIAG").is_ok_and(|v| v == "1") {
                    let hdr_vpid =
                        u64::from_le_bytes(page[0x18..0x20].try_into().unwrap_or_default());
                    let pid_info = pager
                        .meta_debug_iter()
                        .into_iter()
                        .find(|(v, _)| *v == current_vpid)
                        .map(|(_, p)| {
                            format!(
                                "file={} chunk={} page_idx={}",
                                p.file_id(),
                                p.chunk_idx(),
                                p.page_idx()
                            )
                        })
                        .unwrap_or_else(|| "UNMAPPED".into());
                    eprintln!(
                        "[DIAG-BADPAGE] vpid={current_vpid} root={root_vpid} depth={depth} \
                         expected=Leaf/Internal got={other:?} \
                         hdr_vpid={hdr_vpid} hdr_magic={:02X?} \
                         meta_pid=[{pid_info}] key={key:?}",
                        &page[0..4]
                    );
                }
                return Err(BTreeError::BadPageType {
                    vpid: current_vpid,
                    page_type: other,
                });
            }
        }
    }
}

/// Insert-oriented travel: retain both the leaf bytes and the internal path.
///
/// A caller that has already established a key is absent can insert directly
/// with [`btree_insert_from_leaf`] instead of traversing the tree a second
/// time.  Update-only callers should keep using `travel_to_leaf_ro`, which
/// avoids allocating the split path.
pub async fn travel_to_leaf_with_path(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
) -> Result<(Vpid, crate::page_pool::PageBuf, TravelPath), BTreeError> {
    let mut path = TravelPath::new();
    let mut current_vpid = root_vpid;
    let mut depth = 0usize;
    const MAX_DEPTH: usize = 16;

    loop {
        if depth > MAX_DEPTH {
            return Err(BTreeError::SplitExhausted);
        }
        let page = pager.read(current_vpid).await?;
        match page_type(&page[..]) {
            PageType::Leaf => return Ok((current_vpid, page, path)),
            PageType::Internal => {
                let child_vpid = internal_child(&page[..], key)
                    .ok_or(BTreeError::InternalChildNone(current_vpid))?;
                path.push(TravelStep {
                    internal_vpid: current_vpid,
                    sep_key: key.to_vec(),
                    child_vpid,
                });
                crate::page_pool::recycle(page);
                current_vpid = child_vpid;
                depth += 1;
            }
            other => {
                return Err(BTreeError::BadPageType {
                    vpid: current_vpid,
                    page_type: other,
                });
            }
        }
    }
}

/// ⭐ 只读/原地更新版 travel: 无 TravelPath (免每层 sep_key 拷贝),
/// 且直接返回 leaf 字节 (省 caller 的第二次 pager.read = 16KB copy).
///
/// lookup / update / delete 用 (它们丢弃 path); insert 的 split 传播
/// 仍走 `travel_to_leaf`.
pub async fn travel_to_leaf_ro(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
) -> Result<(Vpid, crate::page_pool::PageBuf), BTreeError> {
    let (guide, bytes) = travel_to_leaf_guided(pager, root_vpid, key).await?;
    Ok((guide.leaf_vpid, bytes))
}

/// ⭐ leaf 覆盖区间指南 (批量操作的 travel 复用凭据).
///
/// travel 每层用 `internal_child_with_bounds` 收窄 running bounds,
/// 最终 `[lower, upper)` 即该 leaf 的 key 覆盖区间 (None 边不设限).
/// 批内排序后的下一个 key `contains` 命中 → 同一 leaf, 免回 root travel.
#[derive(Debug, Clone)]
pub struct LeafGuide {
    pub leaf_vpid: Vpid,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
}

impl LeafGuide {
    /// key 是否落在本 leaf 覆盖区间 `[lower, upper)` 内.
    pub fn contains(&self, key: &[u8]) -> bool {
        if let Some(lo) = &self.lower
            && key < lo.as_slice()
        {
            return false;
        }
        if let Some(hi) = &self.upper
            && key >= hi.as_slice()
        {
            return false;
        }
        true
    }
}

/// ⭐ 区间版 travel: 返回 (LeafGuide, leaf 字节).
///
/// 与 `travel_to_leaf_ro` 同骨架, 每层收窄 running bounds
/// (B+ 嵌套性质: 子层区间 ⊆ 父层区间; 边界槽 sep=None 时保留父层 bound).
pub async fn travel_to_leaf_guided(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
) -> Result<(LeafGuide, crate::page_pool::PageBuf), BTreeError> {
    use page::internal_child_with_bounds;

    let mut current_vpid = root_vpid;
    let mut depth = 0usize;
    let mut lower: Option<Vec<u8>> = None;
    let mut upper: Option<Vec<u8>> = None;
    const MAX_DEPTH: usize = 16;

    loop {
        if depth > MAX_DEPTH {
            return Err(BTreeError::SplitExhausted);
        }
        let page = pager.read(current_vpid).await?;
        match page_type(&page[..]) {
            PageType::Leaf => {
                return Ok((
                    LeafGuide {
                        leaf_vpid: current_vpid,
                        lower,
                        upper,
                    },
                    page,
                ));
            }
            PageType::Internal => {
                let (child_vpid, lo, hi) = internal_child_with_bounds(&page[..], key)
                    .ok_or(BTreeError::InternalChildNone(current_vpid))?;
                // 收窄 running bounds (Some 才收窄; 嵌套性质下子层 bound 更紧)
                if lo.is_some() {
                    lower = lo;
                }
                if hi.is_some() {
                    upper = hi;
                }
                crate::page_pool::recycle(page);
                current_vpid = child_vpid;
                depth += 1;
            }
            other => {
                // ⭐ DIAG: 坏页诊断 (guided 版)
                if std::env::var("NLOG_DIAG").is_ok_and(|v| v == "1") {
                    let hdr_vpid =
                        u64::from_le_bytes(page[0x18..0x20].try_into().unwrap_or_default());
                    let pid_info = pager
                        .meta_debug_iter()
                        .into_iter()
                        .find(|(v, _)| *v == current_vpid)
                        .map(|(_, p)| {
                            format!(
                                "file={} chunk={} page_idx={}",
                                p.file_id(),
                                p.chunk_idx(),
                                p.page_idx()
                            )
                        })
                        .unwrap_or_else(|| "UNMAPPED".into());
                    eprintln!(
                        "[DIAG-BADPAGE] vpid={current_vpid} root={root_vpid} depth={depth} \
                         expected=Leaf/Internal got={other:?} \
                         hdr_vpid={hdr_vpid} hdr_magic={:02X?} \
                         meta_pid=[{pid_info}] key={key:?}",
                        &page[0..4]
                    );
                }
                return Err(BTreeError::BadPageType {
                    vpid: current_vpid,
                    page_type: other,
                });
            }
        }
    }
}
