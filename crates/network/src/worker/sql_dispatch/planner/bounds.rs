//! Index-union bound merging helpers.

use super::super::super::*;

/// 合并同列索引并集的扫描闭区间: 按索引值有序编码排序, 重叠/相接区间合并,
/// 避免 OR 分支区间重叠时同一行被多个 IndexScan 重复回传 (SELECT 重复行).
/// 返回 None = 区间编码失败 (调用方回退全表扫, 正确性优先).
pub(super) fn merge_union_bounds(
    ty: ColType,
    bounds: Vec<(Option<ColValue>, Option<ColValue>)>,
) -> Option<Vec<(Option<ColValue>, Option<ColValue>)>> {
    if bounds.len() <= 1 {
        return Some(bounds);
    }
    struct Bound {
        lo_enc: Option<Vec<u8>>,
        hi_enc: Option<Vec<u8>>,
        lo: Option<ColValue>,
        hi: Option<ColValue>,
    }
    let enc = |v: &Option<ColValue>| -> Option<Option<Vec<u8>>> {
        match v {
            None => Some(None),
            Some(cv) => storage::sql_rows::index_val_bytes(ty, cv).map(Some),
        }
    };
    let mut items: Vec<Bound> = Vec::with_capacity(bounds.len());
    for (lo, hi) in bounds {
        let lo_enc = enc(&lo)?;
        let hi_enc = enc(&hi)?;
        items.push(Bound {
            lo_enc,
            hi_enc,
            lo,
            hi,
        });
    }
    // 下界升序; None = -inf 排最前 (同下界保持原顺序).
    items.sort_by(|a, b| match (&a.lo_enc, &b.lo_enc) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Less,
        (Some(_), None) => std::cmp::Ordering::Greater,
        (Some(x), Some(y)) => x.cmp(y),
    });
    let mut out: Vec<(Option<ColValue>, Option<ColValue>)> = Vec::with_capacity(items.len());
    let mut cur: Option<Bound> = None;
    for b in items {
        let Some(c) = cur.as_mut() else {
            cur = Some(b);
            continue;
        };
        // 当前上界 +inf, 或新区间下界 <= 当前上界 → 重叠/相接, 合并.
        let overlaps = match (&c.hi_enc, &b.lo_enc) {
            (None, _) | (Some(_), None) => true,
            (Some(h), Some(l)) => l <= h,
        };
        if overlaps {
            // 上界取较大者 (None = +inf 最大).
            let extend = match (&c.hi_enc, &b.hi_enc) {
                (None, _) => false,
                (Some(_), None) => true,
                (Some(ch), Some(bh)) => bh > ch,
            };
            if extend {
                c.hi_enc = b.hi_enc;
                c.hi = b.hi;
            }
        } else {
            let prev = cur.replace(b).expect("cur exists");
            out.push((prev.lo, prev.hi));
        }
    }
    if let Some(c) = cur {
        out.push((c.lo, c.hi));
    }
    Some(out)
}
