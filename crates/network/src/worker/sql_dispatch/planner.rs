//! SQL planning and predicate push-down helpers.

use super::super::*;

mod bounds;
mod or_union;
mod select;

pub(crate) use select::sql_plan_select;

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
