//! SELECT access-path planning.

use super::super::super::*;
use super::{check_in_set_types, or_union::plan_or_union};
use crate::worker::sql_dml::IN_INDEX_MAX_SET;

pub(crate) fn sql_plan_select(schema: &TableSchema, pred: &Pred<Cond>) -> Result<SqlPlan, String> {
    // 先校验所有叶子列名 (不论结构)
    for c in pred.leaves() {
        if schema.col_by_name(&c.col).is_none() {
            return Err(format!("unknown column '{}'", c.col));
        }
    }
    // ⭐ 审计 P2 (2026-10-17): IN 集合跨型 → 显式报错 (旧实现静默空集)
    check_in_set_types(schema, pred)?;
    // ⭐ F69: 含 OR/NOT → 无单一区间, 回退全表扫 (正确性由完成点 eval_pred 兼底)
    let Some(conds) = pred.as_conjuncts() else {
        return plan_or_union(schema, pred);
    };
    // 1. pk 等值点查
    let pk_col = &schema.columns[schema.pk_col as usize];
    if let Some(c) = conds.iter().find(|c| {
        c.op == CmpOp::Eq
            && c.col == pk_col.name
            && !c.is_null_check
            && !matches!(c.val, SqlValue::Null)
    }) {
        let cv = sql_to_col(pk_col.ty, &c.val)?;
        return Ok(SqlPlan::PkGet {
            pk: sql_pk_bytes(pk_col.ty, &cv)?,
        });
    }
    // ⭐ PG 兼容 (范围查): 主键列范围谓词 (BETWEEN/>=/<=) → 走主键 B+Tree 区间
    // 扫描 (避免全表扫). 收集 pk 列上的 Ge/Le/Gt/Lt 界.
    {
        let mut lo: Option<ColValue> = None;
        let mut hi: Option<ColValue> = None;
        let mut hit = false;
        for c in conds.iter().filter(|c| c.col == pk_col.name) {
            if c.is_null_check || matches!(c.val, SqlValue::Null) {
                continue;
            }
            match c.op {
                CmpOp::Ge | CmpOp::Gt => {
                    hit = true;
                    if lo.is_none() {
                        lo = Some(sql_to_col(pk_col.ty, &c.val)?);
                    }
                }
                CmpOp::Le | CmpOp::Lt => {
                    hit = true;
                    if hi.is_none() {
                        hi = Some(sql_to_col(pk_col.ty, &c.val)?);
                    }
                }
                _ => {}
            }
        }
        if hit {
            // 单边范围选择性低 → 无界扫描接近全表, 仍用索引 (起点定位快于全扫)
            return Ok(SqlPlan::Index {
                iid: 0,
                lo,
                hi,
                limit_push: true,
                eq_enc: None,
                pk: true,
            });
        }
    }
    // 2. 多索引计分选择
    let mut best: Option<(u32, usize, u32)> = None; // (score, idx_pos, iid)
    let mut best_bounds: (Option<ColValue>, Option<ColValue>) = (None, None);
    for (ipos, idx) in schema.indexes.iter().enumerate() {
        // ⭐ P2-1 (审计 2026-10-16): 复合索引参与选择, 但仅**首列等值**计分 —
        // 复合编码段含变长 (Str/Bytes), (len,enc) 字典序≠值序, 范围/IN 界
        // 不安全 → 不计分 (留在全扫, 正确性由残余过滤兜底).
        let composite = idx.cols.len() > 1;
        let col = &schema.columns[idx.col as usize];
        let mut lo: Option<ColValue> = None;
        let mut hi: Option<ColValue> = None;
        let mut score: u32 = 0;
        let mut hits: Vec<&Cond> = Vec::new();
        for c in conds.iter().filter(|c| c.col == col.name) {
            if c.is_null_check || (c.op != CmpOp::In && matches!(c.val, SqlValue::Null)) {
                continue;
            }
            let cv_of = |v: &SqlValue| sql_to_col(col.ty, v);
            match c.op {
                CmpOp::Eq => {
                    score += 3;
                    hits.push(c);
                    let cv = cv_of(&c.val)?;
                    lo = Some(cv.clone());
                    hi = Some(cv);
                }
                CmpOp::Gt | CmpOp::Ge => {
                    if composite {
                        continue;
                    }
                    score += 2;
                    hits.push(c);
                    if lo.is_none() {
                        lo = Some(cv_of(&c.val)?);
                    }
                }
                CmpOp::Lt | CmpOp::Le => {
                    if composite {
                        continue;
                    }
                    score += 2;
                    hits.push(c);
                    if hi.is_none() {
                        hi = Some(cv_of(&c.val)?);
                    }
                }
                // ⭐ S2: IN → [min, max] 闭界超集 (保序编码字节比较取极值),
                // 残余过滤精确; Ne 无剪枝价值, 不算命中
                CmpOp::In => {
                    // ⭐ M3-3 (代价): IN 界 = [min,max] 超集, 集合 ≥ IN_INDEX_MAX_SET 时
                    // 扫描接近全表且残余仍要全量 eval → 不选索引 (回退全扫 + 残余).
                    if c.set.len() >= IN_INDEX_MAX_SET || composite {
                        continue;
                    }
                    let mut min: Option<ColValue> = None;
                    let mut max: Option<ColValue> = None;
                    let mut saw_non_null = false;
                    for v in &c.set {
                        if matches!(v, SqlValue::Null) {
                            continue;
                        }
                        let cv = cv_of(v)?;
                        let enc = storage::sql_rows::index_val_bytes(col.ty, &cv)
                            .ok_or("bad IN value")?;
                        saw_non_null = true;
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
                            max = Some(cv);
                        }
                    }
                    if !saw_non_null {
                        continue;
                    }
                    score += 1;
                    hits.push(c);
                    if lo.is_none() && hi.is_none() {
                        lo = min;
                        hi = max;
                    }
                }
                CmpOp::Ne => {}
                // ⭐ compat: JSONB '?' 无界/无剪枝, 不算命中 (纯残余过滤)
                CmpOp::JsonExists => {}
            }
        }
        // ⭐ M3-3 (代价): 无界范围 (仅 lo 或仅 hi, 如 `score > 10`) → 索引扫半边表,
        // 选择性低 → 计分 -1 (有界范围 BETWEEN 保持原分).
        if score > 0 && (lo.is_some() != hi.is_some()) {
            score = score.saturating_sub(1);
        }
        // 只有得分 > 0 才算候选; 平局保留首个 (ipos 更小者优先, 确定性)
        if score > 0
            && best
                .as_ref()
                .is_none_or(|(bs, bpos, _)| score > *bs || (score == *bs && ipos < *bpos))
        {
            best = Some((score, ipos, idx.iid));
            best_bounds = (lo, hi);
        }
    }
    if let Some((_, ipos, iid)) = best {
        let idx = &schema.indexes[ipos];
        let col = &schema.columns[idx.col as usize];
        let (lo, hi) = best_bounds;
        // limit 可下推 ⟺ 全部条件都在本索引列且均为闭界算子
        // (Eq/Ge/Le 的闭界下推与过滤语义一致, 不会截掉本应命中的行)
        let limit_push = conds
            .iter()
            .all(|c| c.col == col.name && matches!(c.op, CmpOp::Eq | CmpOp::Ge | CmpOp::Le));
        // ⭐ W2: 等值 (lo == hi) 时算路由缓存键 (与引擎索引值编码同源).
        // ⭐ P2-1: 复合索引禁设 eq_enc — 路由 bloom 只存完整复合编码
        // (row_put 喂 index_vals_bytes 全值), 首列前缀编码查不到 → 候选剪枝
        // 零命中 → 静默返空. 复合一律广播 (无剪枝).
        let eq_enc = match (&lo, &hi) {
            (Some(l), Some(h)) if l == h && idx.cols.len() == 1 => {
                storage::sql_rows::index_val_bytes(col.ty, l)
            }
            _ => None,
        };
        return Ok(SqlPlan::Index {
            iid,
            lo,
            hi,
            limit_push,
            eq_enc,
            pk: false,
        });
    }
    // ⭐ S2: 无可用索引 → 全表扫 + 残余过滤 (v1 的报错路径退役)
    Ok(SqlPlan::FullScan)
}
