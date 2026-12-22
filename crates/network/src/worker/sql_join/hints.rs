use super::super::*;
use super::keys::*;
use super::orchestrate::sql_join_broadcast;
use super::plan::*;

fn range_ratio(
    ctx: &SqlJoinCtx,
    idx: usize,
    iid: u32,
    v: &ColValue,
    ty: ColType,
    is_gt: bool,
) -> f64 {
    let Some((lo_b, hi_b)) = ctx.join_ranges.get(idx).and_then(|m| m.get(&iid)) else {
        return 1.0;
    };
    let (Some(lo), Some(hi)) = (
        col_from_ordered_bytes(ty, lo_b),
        col_from_ordered_bytes(ty, hi_b),
    ) else {
        return 1.0;
    };
    let num = |c: &ColValue| -> Option<f64> {
        match c {
            ColValue::I64(n) => Some(*n as f64),
            ColValue::F64(n) => Some(*n),
            _ => None,
        }
    };
    let (Some(l), Some(h), Some(x)) = (num(&lo), num(&hi), num(v)) else {
        return 1.0;
    };
    if h <= l {
        return 1.0;
    }
    let r = if is_gt {
        (h - x) / (h - l)
    } else {
        (x - l) / (h - l)
    };
    r.clamp(0.0, 1.0)
}

/// ⭐ M3-4: 表 idx 的候选 Eq 索引列 (conds 中该表等值谓词列 → (列号, iid), 去重).
pub(super) fn join_candidate_eq_iids(ctx: &SqlJoinCtx, idx: usize) -> Vec<(u16, u32)> {
    let Some(schema) = ctx.tables[idx].schema.as_ref() else {
        return Vec::new();
    };
    let mut out: Vec<(u16, u32)> = Vec::new();
    for cond in ctx.conds.as_conjuncts().unwrap_or_default() {
        if cond.op != CmpOp::Eq {
            continue;
        }
        let Ok((ti, cidx)) = sql_join_resolve(ctx, &cond.col) else {
            continue;
        };
        if ti != idx {
            continue;
        }
        if let Some(iid) = schema.indexes.iter().find(|i| i.col == cidx).map(|i| i.iid)
            && !out.iter().any(|&(c, _)| c == cidx)
        {
            out.push((cidx, iid));
        }
    }
    out
}

/// ⭐ M3-2: EstimateRows 收集完成 → 决策驱动表 (右表更小 → swapped) → 启动 Gather.
pub(super) fn sql_join_est_decide(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) {
    let gather_idx = {
        let c = conn.sql_join.get_mut(&seq).unwrap();
        let s = c.est_rows[1] < c.est_rows[0];
        c.swapped = s;
        c.gather_order = if s { vec![1, 0] } else { vec![0, 1] };
        c.gather_order[0]
    };
    {
        let c = conn.sql_join.get_mut(&seq).unwrap();
        c.phase = JoinPhase::Gather(gather_idx);
        c.remaining = num_shards;
        c.tables[gather_idx].rows.clear();
    }
    sql_join_broadcast(
        conn,
        conn_id,
        seq,
        worker_id,
        shard_inboxes,
        num_shards,
        gather_idx,
    );
}

pub(crate) fn sql_join_keyset_hint(
    ctx: &SqlJoinCtx,
    idx: usize,
) -> Option<shard_manager::KeySetHint> {
    // ⭐ M3-2: swapped 双表 — 仅被驱动表 tables[0] 用 key_set (来源 joins[0] + tables[1]),
    // 驱动表 tables[1] 保持全量 (idx=1 → None). 普通多表 — idx==0 全量, idx>=1 用 joins[idx-1].
    let (jc, prev_gt_ok) = if ctx.swapped {
        if idx != 0 {
            return None;
        }
        (&ctx.joins[0], true)
    } else {
        if idx == 0 {
            return None;
        }
        (&ctx.joins[idx - 1], false)
    };
    if !matches!(jc.kind, JoinKind::Inner | JoinKind::Left) {
        return None;
    }
    // 息含单个 Eq
    let eqs: Vec<&sql::OnPred> = jc
        .on
        .iter()
        .filter(|o| matches!(o, sql::OnPred::Eq(..)))
        .collect();
    if eqs.len() != 1 {
        return None;
    }
    let sql::OnPred::Eq(l, r) = eqs[0] else {
        return None;
    };
    // resolve 两侧 → (表下标, 列号)
    let (lt, li) = sql_join_resolve_on(ctx, l, idx).ok()?;
    let (rt, ri) = sql_join_resolve_on(ctx, r, idx).ok()?;
    // 分辨新表侧 (idx) 与已 gather 侧 (普通多表 = 前序 ti<idx; swapped 双表 = tables[1])
    let (new_col, prev_ti, prev_col) = if lt == idx && (prev_gt_ok || rt < idx) {
        (li, rt, ri)
    } else if rt == idx && (prev_gt_ok || lt < idx) {
        (ri, lt, li)
    } else {
        return None;
    };
    // 新表 join 列需有普通二级索引
    let schema = ctx.tables[idx].schema.as_ref()?;
    let iid = schema
        .indexes
        .iter()
        .find(|i| i.col == new_col)
        .map(|i| i.iid)?;
    // 前序表 prev_col 在其 proj 中的位置
    let prev_tab = &ctx.tables[prev_ti];
    let pos = prev_tab.proj.iter().position(|&c| c == prev_col)?;
    // 抽取去重键值 (跳 NULL); 超阈 → 退回
    let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let mut keys: Vec<ColValue> = Vec::new();
    for row in &prev_tab.rows {
        let cv = &row[pos];
        let Some(kb) = join_key(cv) else { continue }; // NULL 不入键集
        if seen.insert(kb) {
            keys.push(cv.clone());
            if keys.len() > JOIN_KEYSET_MAX {
                return None; // 超阈退回全表扫
            }
        }
    }
    Some(shard_manager::KeySetHint { iid, keys })
}

/// ⭐ F68 (JOIN): 为 tables[idx] 选一个可索引谓词产索引提示 (Eq 优先, 否则范围).
/// lo/hi 为过度近似闭界 (Gt/Lt 也用含界, 由残余 preds 精确); 无可用 → None.
pub(crate) fn sql_join_index_hint(
    ctx: &SqlJoinCtx,
    idx: usize,
    schema: &TableSchema,
) -> Option<shard_manager::IndexHint> {
    // 列号 → iid (仅取非全局普通二级索引即可)
    let iid_of = |col: u16| schema.indexes.iter().find(|i| i.col == col).map(|i| i.iid);
    // ⭐ M3-4: 多个 Eq 候选 → 选 distinct 最高 (选择性最大; 无 distinct 数据同分 → 取首个)
    let mut best_eq: Option<(u64, shard_manager::IndexHint)> = None;
    // ⭐ M3-5: 多个范围候选 → 选 min/max 区间占比最小 (最窄)
    let mut best_range: Option<(f64, shard_manager::IndexHint)> = None;
    for cond in ctx.conds.as_conjuncts().unwrap_or_default() {
        let Ok((ti, cidx)) = sql_join_resolve(ctx, &cond.col) else {
            continue;
        };
        if ti != idx {
            continue;
        }
        if cond.is_null_check || (cond.op != CmpOp::In && matches!(cond.val, SqlValue::Null)) {
            continue;
        }
        let Some(iid) = iid_of(cidx) else { continue };
        let ty = schema.columns[cidx as usize].ty;
        let Ok(v) = sql_to_col(ty, &cond.val) else {
            continue;
        };
        match cond.op {
            CmpOp::Eq => {
                let d = ctx
                    .join_distinct
                    .get(idx)
                    .and_then(|m| m.get(&iid))
                    .copied()
                    .unwrap_or(u64::MAX / 2);
                if best_eq.is_none() || d > best_eq.as_ref().unwrap().0 {
                    best_eq = Some((
                        d,
                        shard_manager::IndexHint {
                            iid,
                            lo: Some(v.clone()),
                            hi: Some(v),
                            pk: false,
                        },
                    ));
                }
            }
            // ⭐ M3-5: 范围候选用列 min/max 区间占比选最窄 (越小扫描行越少; 无统计 → 1.0)
            CmpOp::Gt | CmpOp::Ge => {
                let ratio = range_ratio(ctx, idx, iid, &v, ty, true);
                if best_range.is_none() || ratio < best_range.as_ref().unwrap().0 {
                    best_range = Some((
                        ratio,
                        shard_manager::IndexHint {
                            iid,
                            lo: Some(v),
                            hi: None,
                            pk: false,
                        },
                    ));
                }
            }
            CmpOp::Lt | CmpOp::Le => {
                let ratio = range_ratio(ctx, idx, iid, &v, ty, false);
                if best_range.is_none() || ratio < best_range.as_ref().unwrap().0 {
                    best_range = Some((
                        ratio,
                        shard_manager::IndexHint {
                            iid,
                            lo: None,
                            hi: Some(v),
                            pk: false,
                        },
                    ));
                }
            }
            _ => {}
        }
    }
    best_eq.map(|(_, h)| h).or(best_range.map(|(_, h)| h))
}
