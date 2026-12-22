//! SQL planning and predicate push-down helpers.

use super::super::sql_dml::*;
use super::super::*;

/// ⭐ 审计 P2 (2026-10-17): IN 集合元素与列类型跨型 → 显式报错.
///
/// 旧实现: `eval_cond_leaf` 的线性路径对每个集合元素调 `sql_cmp`, 跨型返回
/// `None` 按 false 处理 → **静默空集**. 客户端无法区分"类型不匹配"和
/// "确实没有匹配行" (IN 子查询折叠产物与字面量 IN 列表同一 Cond 结构,
/// 两者都中招).
///
/// 修复: 计划期逐元素尝试转到列类型 (`sql_to_col`), 失败即报错 —
/// PG 兼容语义 ("IN types ... cannot be matched"), 与 `>SUBQ_IN_MAX`
/// 的超限报错同一层级.
pub(crate) fn check_in_set_types(schema: &TableSchema, pred: &Pred<Cond>) -> Result<(), String> {
    for c in pred.leaves() {
        if c.op != CmpOp::In || c.set.is_empty() {
            continue;
        }
        // 未知名由调用方的列名校验负责报错, 这里跳过
        let Some(cidx) = schema.col_by_name(&c.col) else {
            continue;
        };
        let ty = schema.columns[cidx as usize].ty;
        for v in &c.set {
            sql_to_col(ty, v).map_err(|e| {
                format!(
                    "IN types cannot be matched: column '{}' is {}, element {v:?}: {e}",
                    c.col,
                    coltype_sql_name(ty)
                )
            })?;
        }
    }
    Ok(())
}

/// ⭐ F65: 提取 schema 的全局唯一列 (iid, col); 空 = 无全局唯一.
pub(crate) fn conds_to_scan_preds(
    schema: &TableSchema,
    conds: &Pred<Cond>,
) -> Vec<shard_manager::ScanPred> {
    let mut preds = Vec::new();
    for cond in conds.as_conjuncts().unwrap_or_default() {
        let Some(cidx) = schema.col_by_name(&cond.col) else {
            continue;
        };
        let ty = schema.columns[cidx as usize].ty;
        // ⭐ DECIMAL 不下推: shard 端按 ordered-bytes 比较, 与 worker 端 Decimal 定标
        // 语义 (字面量转同 scale) 不一致 → 留在 worker 残余过滤 (正确性由 finish 兜底).
        if matches!(ty, ColType::Decimal { .. }) {
            continue;
        }
        // ⭐ IS [NOT] NULL 与普通 NULL 比较：shard 端有序编码不支持 NULL 语义，
        // 留 worker 残余三值过滤。IN 的 val=Null 只是集合哨兵，不能在此跳过。
        if cond.is_null_check || (cond.op != CmpOp::In && matches!(cond.val, SqlValue::Null)) {
            continue;
        }
        // ⭐ compat: JSONB '?' 无 shard 下推语义 → 纯残余过滤
        if cond.op == CmpOp::JsonExists {
            continue;
        }
        let op = match cond.op {
            CmpOp::Eq => shard_manager::PredOp::Eq,
            CmpOp::Ne => shard_manager::PredOp::Ne,
            CmpOp::Gt => shard_manager::PredOp::Gt,
            CmpOp::Ge => shard_manager::PredOp::Ge,
            CmpOp::Lt => shard_manager::PredOp::Lt,
            CmpOp::Le => shard_manager::PredOp::Le,
            CmpOp::In => shard_manager::PredOp::In,
            CmpOp::JsonExists => unreachable!("上续 continue"),
        };
        if cond.op == CmpOp::In {
            let mut set = Vec::with_capacity(cond.set.len());
            let mut all_ok = true;
            for v in &cond.set {
                if matches!(v, SqlValue::Null) {
                    continue;
                }
                match sql_to_col(ty, v) {
                    Ok(cv) => set.push(cv),
                    Err(_) => {
                        all_ok = false;
                        break;
                    }
                }
            }
            if all_ok && !set.is_empty() {
                preds.push(shard_manager::ScanPred {
                    col: cidx,
                    op,
                    val: ColValue::Null,
                    set,
                });
            }
        } else if let Ok(val) = sql_to_col(ty, &cond.val) {
            preds.push(shard_manager::ScanPred {
                col: cidx,
                op,
                val,
                set: Vec::new(),
            });
        }
    }
    preds
}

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
        // ⭐ M2: OR → 索引并集 — 顶层 OR 的各单叶分支若均命中间一索引列的
        // 等值/范围算子, 分别 IndexScan 后 worker 合并去重 (避免全表扫).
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
        return Ok(SqlPlan::FullScan);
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
pub(super) fn is_segment_stats_spec(spec: &SysQuerySpec) -> bool {
    (spec.catalog.eq_ignore_ascii_case("information_schema")
        || spec.catalog.eq_ignore_ascii_case("__show__"))
        && spec.table.eq_ignore_ascii_case("segment_stats")
}

#[allow(clippy::too_many_arguments)]
pub(super) fn start_segment_stats_query(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    spec: SysQuerySpec,
) {
    conn.sql_seg_stats.insert(
        seq,
        SegStatsAgg {
            spec,
            remaining: num_shards,
            rows: Vec::new(),
            error: None,
        },
    );
    for sid in 0..num_shards {
        let op = BatchOp::SegmentStats {
            db: Some(db.clone()),
        };
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
    }
}
