//! OR predicate index-union planning.

use super::super::super::*;
use super::bounds::merge_union_bounds;
use crate::worker::sql_dml::IN_INDEX_MAX_SET;

/// ⭐ M2: OR → 索引并集 — 顶层 OR 的各单叶分支若均命中间一索引列的
/// 等值/范围算子, 分别 IndexScan 后 worker 合并去重 (避免全表扫).
pub(super) fn plan_or_union(schema: &TableSchema, pred: &Pred<Cond>) -> Result<SqlPlan, String> {
    if let Some(branches) = sql::as_disjuncts(pred) {
        let mut ok = true;
        let mut branch_idx: Option<usize> = None;
        let mut bounds: Vec<(Option<ColValue>, Option<ColValue>)> =
            Vec::with_capacity(branches.len());
        for c in &branches {
            if c.is_null_check || (c.op != CmpOp::In && matches!(c.val, SqlValue::Null)) {
                ok = false;
                break;
            }
            if c.op == CmpOp::In
                && (c.set.len() >= IN_INDEX_MAX_SET
                    || c.set.iter().any(|v| matches!(v, SqlValue::Null)))
            {
                ok = false;
                break;
            }
            if !matches!(
                c.op,
                CmpOp::Eq | CmpOp::Ge | CmpOp::Le | CmpOp::Gt | CmpOp::Lt | CmpOp::In
            ) {
                ok = false;
                break;
            }
            if schema.col_by_name(&c.col).is_none() {
                ok = false;
                break;
            }
            let col_idx = schema.col_by_name(&c.col).unwrap();
            // ⭐ 审计 P2 (2026-10-17): DECIMAL 不走索引并集 — 与
            // `conds_to_scan_preds` 保持一致 (那里显式跳过 Decimal):
            // shard 端按 ordered-bytes 比较界, 与 worker 端 Decimal 定标
            // 语义 (字面量转同 scale) 不一致, 混合 IN 界可能算出错误区间
            // → 回退全表扫, 正确性由完成点残余过滤兜底.
            if matches!(schema.columns[col_idx as usize].ty, ColType::Decimal { .. }) {
                ok = false;
                break;
            }
            // 仅支持索引列
            let Some(ipos) = schema.indexes.iter().position(|i| i.col == col_idx) else {
                ok = false;
                break;
            };
            // ⭐ P2-1: 复合索引仅支持等值分支 — 范围/IN 界对复合编码不安全
            // (段含变长, (len,enc) 字典序≠值序) → 整体回退全扫 (正确性由
            // 完成点残余过滤兜底). 纯等值 OR 已在归一层并成 IN, 走计分路径.
            if schema.indexes[ipos].cols.len() > 1 && c.op != CmpOp::Eq {
                ok = false;
                break;
            }
            // 所有分支必须落在同一索引列 (并集可合并)
            if let Some(prev) = branch_idx {
                if prev != ipos {
                    ok = false;
                    break;
                }
            } else {
                branch_idx = Some(ipos);
            }
            let col = &schema.columns[col_idx as usize];
            let mut lo: Option<ColValue> = None;
            let mut hi: Option<ColValue> = None;
            match c.op {
                CmpOp::Eq => {
                    let cv = sql_to_col(col.ty, &c.val)?;
                    lo = Some(cv.clone());
                    hi = Some(cv);
                }
                CmpOp::Ge | CmpOp::Gt => {
                    let cv = sql_to_col(col.ty, &c.val)?;
                    lo = Some(cv);
                }
                CmpOp::Le | CmpOp::Lt => {
                    let cv = sql_to_col(col.ty, &c.val)?;
                    hi = Some(cv);
                }
                CmpOp::In => {
                    let mut min: Option<ColValue> = None;
                    let mut max: Option<ColValue> = None;
                    for v in &c.set {
                        let cv = sql_to_col(col.ty, v)?;
                        let enc = storage::sql_rows::index_val_bytes(col.ty, &cv)
                            .ok_or("bad IN value")?;
                        let replace_min = min
                            .as_ref()
                            .and_then(|m| storage::sql_rows::index_val_bytes(col.ty, m))
                            .is_none_or(|me| enc < me);
                        if replace_min {
                            min = Some(cv.clone());
                        }
                        let replace_max = max
                            .as_ref()
                            .and_then(|m| storage::sql_rows::index_val_bytes(col.ty, m))
                            .is_none_or(|me| enc > me);
                        if replace_max {
                            max = Some(cv.clone());
                        }
                    }
                    lo = min;
                    hi = max;
                }
                _ => unreachable!(),
            }
            bounds.push((lo, hi));
        }
        if ok && let Some(ipos) = branch_idx {
            // ⭐ 修复: 合并重叠/相接分支区间, 防止同一行被多个 IndexScan
            // 重复回传 (旧实现 SELECT 直接聚合不去重 → 结果重复行).
            let ty = schema.columns[schema.indexes[ipos].col as usize].ty;
            let Some(merged) = merge_union_bounds(ty, bounds) else {
                return Ok(SqlPlan::FullScan);
            };
            let branches: Vec<(u16, Option<ColValue>, Option<ColValue>)> = merged
                .into_iter()
                .map(|(lo, hi)| (ipos as u16, lo, hi))
                .collect();
            return Ok(SqlPlan::IndexUnion { branches });
        }
    }
    Ok(SqlPlan::FullScan)
}
