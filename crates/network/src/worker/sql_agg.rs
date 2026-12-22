//! SQL 聚合执行 (GROUP BY / 聚合函数 / HAVING / COUNT 特判) — 完成点.
//! 从 worker/mod.rs 拆分 (2026-08).

use super::*;

mod agg;
mod expr;
#[cfg(test)]
mod tests;

pub(crate) use agg::{materialize_select_agg, render_select_agg};
pub(crate) use expr::{bind_scalar_expr, cmp_colvalue, eval_bound_expr, eval_json_exists};

/// ⭐ 审计 P2 (2026-10-17): SELECT 结果集内存护栏 (对齐 JOIN_MAX_ROWS) —
/// ORDER BY / 聚合需全量物化, 无 LIMIT 的大表查询会把 worker 内存吃穿 (OOM).
/// 超限返回错误 (与 JOIN_MAX_ROWS 同款处理), 客户端可加 LIMIT / 收窄 WHERE 重试.
pub(crate) const SELECT_MAX_ROWS: usize = 262_144;

#[allow(clippy::too_many_arguments)]
pub(crate) fn sql_run_agg_select(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    schema: std::sync::Arc<TableSchema>,
    table: String,
    items: Vec<sql::SelectItem>,
    conds: Pred<Cond>,
    group_by: Vec<String>,
    having: Pred<Cond>,
    order: Vec<(String, bool)>,
    limit: Option<u32>,
    offset: Option<u32>,
) {
    let fail = |conn: &mut ConnState, msg: String| {
        conn.resp_complete(seq, sql_err_bytes(conn.proto, &msg));
    };
    // 输出项解析 (列号 + label + 输出类型)
    let mut spec_items: Vec<AggItem> = Vec::with_capacity(items.len());
    for it in &items {
        match it {
            sql::SelectItem::Col { name: c, alias } => {
                let Some(i) = schema.col_by_name(c) else {
                    return fail(conn, format!("unknown column '{c}'"));
                };
                spec_items.push(AggItem {
                    label: alias.clone().unwrap_or_else(|| c.clone()),
                    kind: AggItemKind::Col(i),
                    out_ty: schema.columns[i as usize].ty,
                });
            }
            sql::SelectItem::Expr { .. } => {
                return fail(
                    conn,
                    "expression projections are not supported in aggregate queries (v1)"
                        .to_string(),
                );
            }
            sql::SelectItem::Agg {
                func,
                arg,
                distinct,
                alias,
            } => {
                // ⭐ F78: 绑定表达式 (裸列退化) → (BoundExpr, 推导类型); COUNT(*) arg=None
                let bound: Option<(BoundExpr, ColType)> = match arg {
                    Some(e) => match bind_scalar_expr(&schema, e) {
                        Ok(bt) => Some(bt),
                        Err(msg) => return fail(conn, msg),
                    },
                    None => None,
                };
                // ⭐ F77: DISTINCT 仅 COUNT(DISTINCT col) (解析已拦; 双保险)
                if *distinct
                    && (*func != sql::AggFn::Count
                        || arg.as_ref().and_then(|e| e.as_col()).is_none())
                {
                    return fail(conn, "DISTINCT is only supported in COUNT(col) (v1)".into());
                }
                let src_ty = bound.as_ref().map(|(_, t)| *t);
                // SUM/AVG 仅数值 (⭐ F81: 含 DECIMAL)
                if matches!(func, sql::AggFn::Sum | sql::AggFn::Avg)
                    && !matches!(
                        src_ty,
                        Some(ColType::I64) | Some(ColType::F64) | Some(ColType::Decimal { .. })
                    )
                {
                    return fail(
                        conn,
                        format!("{} requires a numeric argument", func.label(None)),
                    );
                }
                let out_ty = match func {
                    sql::AggFn::Count => ColType::I64,
                    sql::AggFn::Sum => src_ty.unwrap_or(ColType::I64),
                    // ⭐ 2026-10-17 (审计 P2): AVG(DECIMAL) 输出定标 Decimal
                    // (scale+6 附加精度), 其余源列维持 F64.
                    sql::AggFn::Avg => match src_ty {
                        Some(ColType::Decimal { scale, .. }) => ColType::Decimal {
                            precision: 38,
                            scale: (scale + 6).min(38),
                        },
                        _ => ColType::F64,
                    },
                    sql::AggFn::Min | sql::AggFn::Max => src_ty.unwrap_or(ColType::Bytes),
                };
                let inner = match arg {
                    None => "*".to_string(),
                    Some(e) => e.render(),
                };
                let default_label = if *distinct {
                    format!("COUNT(DISTINCT {inner})")
                } else {
                    format!("{}({inner})", func.label(None).trim_end_matches("(*)"))
                };
                spec_items.push(AggItem {
                    label: alias.clone().unwrap_or(default_label),
                    kind: AggItemKind::Agg {
                        func: *func,
                        arg: bound.map(|(b, _)| b),
                        distinct: *distinct,
                    },
                    out_ty,
                });
            }
            sql::SelectItem::ScalarFn { .. } => {
                return fail(
                    conn,
                    "scalar functions are not supported in aggregate queries (v1)".into(),
                );
            }
            sql::SelectItem::Lit { .. } => {
                return fail(
                    conn,
                    "literal projections are not supported in aggregate queries (v1)".into(),
                );
            }
        }
    }
    // 组键列号
    let mut group_idx: Vec<u16> = Vec::with_capacity(group_by.len());
    for g in &group_by {
        match schema.col_by_name(g) {
            Some(i) => group_idx.push(i),
            None => return fail(conn, format!("unknown column '{g}'")),
        }
    }
    // 输出列定位 helper: label 大小写归一匹配
    let find_out = |name: &str| -> Option<usize> {
        spec_items
            .iter()
            .position(|it| it.label.eq_ignore_ascii_case(name))
    };
    // HAVING 谓词树 → (输出下标, op, val) 叶子树
    let having_out = match having.try_map(&|h: &Cond| -> Result<
        (usize, sql::CmpOp, sql::SqlValue),
        String,
    > {
        find_out(&h.col)
            .map(|idx| (idx, h.op, h.val.clone()))
            .ok_or_else(|| format!("HAVING column '{}' must appear in the select list", h.col))
    }) {
        Ok(p) => p,
        Err(e) => return fail(conn, e),
    };
    // ORDER BY → (输出下标, desc)
    let mut order_out = Vec::with_capacity(order.len());
    for (name, desc) in &order {
        let Some(idx) = find_out(name) else {
            return fail(
                conn,
                format!("ORDER BY column '{name}' must appear in the select list"),
            );
        };
        order_out.push((idx, *desc));
    }
    let spec = AggSpec {
        items: spec_items,
        group_idx,
        having: having_out,
        order: order_out,
    };
    // 广播: 索引计划可用则 IndexScan (界下推), 否则 TableScan (含 PkGet 降级)
    let plan = sql_plan_select(&schema, &conds);
    conn.sql_select_agg.insert(
        seq,
        SqlSelectAgg {
            txn_read: txn_read_ctx(conn, db, &table),
            remaining: num_shards,
            error: None,
            rows: Vec::new(),
            schema: schema.clone(),
            conds,
            limit,
            proj: Vec::new(),
            cover: None,
            unique_early: false, // 聚合需全量, 禁早停
            done: false,
            dml: None,
            dml_target: None,
            order: Vec::new(), // 排序在 agg_spec.order (输出列域)
            sorted: false,
            offset: offset.unwrap_or(0),
            count: false,
            agg_spec: Some(spec),
            out_names: Vec::new(),
            expr_proj: Vec::new(),
            down_proj: Vec::new(),
            plain_rows: Vec::new(),
        },
    );
    let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
    for sid in 0..num_shards {
        let op = match &plan {
            // 主键区间不是 schema.indexes 中的二级索引 (iid 无意义): 走
            // ScanFilteredRows + pk index_hint, 按主键 B+Tree 区间回完整行.
            Ok(SqlPlan::Index {
                pk: true, lo, hi, ..
            }) => BatchOp::ScanFilteredRows {
                db: db.clone(),
                table: table_arc.clone(),
                index_hint: Some(shard_manager::IndexHint {
                    iid: 0,
                    lo: lo.clone(),
                    hi: hi.clone(),
                    pk: true,
                }),
                limit: 0,
            },
            Ok(SqlPlan::Index { iid, lo, hi, .. }) => BatchOp::IndexScan {
                db: db.clone(),
                table: table_arc.clone(),
                iid: *iid,
                lo: lo.clone(),
                hi: hi.clone(),
                limit: 0,
                with_rows: true,
            },
            _ => BatchOp::TableScan {
                db: db.clone(),
                table: table_arc.clone(),
                limit: 0,
            },
        };
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
    }
}

/// ⭐ G2 (F63): 聚合计划 — dispatch 时列名已解析为列号/输出下标.
pub(crate) struct AggSpec {
    /// 输出列序 (label 供列头与 HAVING/ORDER 匹配).
    items: Vec<AggItem>,
    /// 组键列号 (空 = 全表单桶).
    group_idx: Vec<u16>,
    /// HAVING: (输出列下标, 算子, 右值).
    having: Pred<(usize, sql::CmpOp, sql::SqlValue)>,
    /// ORDER BY: (输出列下标, desc).
    order: Vec<(usize, bool)>,
}

pub(crate) struct AggItem {
    label: String,
    kind: AggItemKind,
    out_ty: ColType,
}

pub(crate) enum AggItemKind {
    /// 组键列直出 (必 ∈ group_by, 解析层已校验).
    Col(u16),
    /// ⭐ F78: arg = 已绑定列号的表达式 (None = COUNT(*)).
    Agg {
        func: sql::AggFn,
        arg: Option<BoundExpr>,
        distinct: bool,
    },
}

/// ⭐ F78: 已绑定 (列名→列号) 的聚合内标量表达式.
pub(crate) enum BoundExpr {
    Col(u16),
    Lit(ColValue),
    Bin {
        op: sql::ArithOp,
        l: Box<BoundExpr>,
        r: Box<BoundExpr>,
    },
    /// ⭐ compat: JSONB 取字段 (-> 保留文本 / ->> 输出文本; v1 均 Str 承载).
    JsonGet {
        base: Box<BoundExpr>,
        key: Box<BoundExpr>,
        as_text: bool,
    },
    /// ⭐ PG 兼容 (UPDATE SET): 一元 NOT (布尔取反).
    Not(Box<BoundExpr>),
}
