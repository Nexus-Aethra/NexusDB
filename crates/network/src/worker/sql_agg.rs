//! SQL 聚合执行 (GROUP BY / 聚合函数 / HAVING / COUNT 特判) — 完成点.
//! 从 worker/mod.rs 拆分 (2026-08).

use super::*;

/// ⭐ 审计 P2 (2026-10-17): SELECT 结果集内存护栏 (对齐 JOIN_MAX_ROWS) —
/// ORDER BY / 聚合需全量物化, 无 LIMIT 的大表查询会把 worker 内存吃穿 (OOM).
/// 超限返回错误 (与 JOIN_MAX_ROWS 同款处理), 客户端可加 LIMIT / 收窄 WHERE 重试.
pub(crate) const SELECT_MAX_ROWS: usize = 262_144;

// Aggregation is invoked by the SQL dispatcher with explicit execution resources.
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

/// ⭐ compat: JSONB 取字段求值 — base 为 JSON 文本 (Bytes), key 为字段名;
/// 取到 → ->> 输出字符串 / -> 输出 JSON 原文 (均 Bytes); 无此键 → NULL.
pub(crate) fn eval_json_get(base: &ColValue, key: &ColValue, as_text: bool) -> ColValue {
    let ColValue::Bytes(raw) = base else {
        return ColValue::Null;
    };
    let ColValue::Bytes(k) = key else {
        return ColValue::Null;
    };
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(raw) else {
        return ColValue::Null;
    };
    let field = match v {
        serde_json::Value::Object(map) => {
            let Ok(ks) = std::str::from_utf8(k) else {
                return ColValue::Null;
            };
            map.get(ks).cloned()
        }
        serde_json::Value::Array(arr) => {
            // 数值键 → 数组下标
            let Ok(ks) = std::str::from_utf8(k) else {
                return ColValue::Null;
            };
            let Ok(idx) = ks.trim().parse::<usize>() else {
                return ColValue::Null;
            };
            arr.get(idx).cloned()
        }
        _ => None,
    };
    match field {
        Some(serde_json::Value::Null) | None => ColValue::Null,
        Some(f) => {
            if as_text {
                // ->>: 字符串去引号, 其余 JSON 原文
                match f {
                    serde_json::Value::String(s) => ColValue::Bytes(s.into_bytes()),
                    other => ColValue::Bytes(other.to_string().into_bytes()),
                }
            } else {
                // ->: 保持 JSON 原文 (字符串带引号)
                ColValue::Bytes(f.to_string().into_bytes())
            }
        }
    }
}

/// ⭐ compat: JSONB 存在操作符 `j ? 'key'` — 顶层 object 是否含键 (数组/标量 → false).
pub(crate) fn eval_json_exists(cv: &ColValue, key: &ColValue) -> bool {
    let ColValue::Bytes(raw) = cv else {
        return false;
    };
    let ColValue::Bytes(k) = key else {
        return false;
    };
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(raw) else {
        return false;
    };
    let Ok(ks) = std::str::from_utf8(k) else {
        return false;
    };
    match v {
        serde_json::Value::Object(map) => map.contains_key(ks),
        _ => false,
    }
}

/// ⭐ F78: 逐行求值 — 任一操作数 NULL/非数值 → NULL; Div 除零 → NULL;
/// 全整型且非 Div → I64 (溢出→NULL); 否则 F64.
pub(crate) fn eval_bound_expr(e: &BoundExpr, row: &[ColValue]) -> ColValue {
    match e {
        BoundExpr::Col(i) => row.get(*i as usize).cloned().unwrap_or(ColValue::Null),
        BoundExpr::Lit(v) => v.clone(),
        BoundExpr::JsonGet { base, key, as_text } => {
            let bv = eval_bound_expr(base, row);
            let kv = eval_bound_expr(key, row);
            eval_json_get(&bv, &kv, *as_text)
        }
        BoundExpr::Bin { op, l, r } => {
            let lv = eval_bound_expr(l, row);
            let rv = eval_bound_expr(r, row);
            // 提数: (值, 是否整型); 非数值/NULL → None
            let num = |v: &ColValue| -> Option<(f64, bool)> {
                match v {
                    ColValue::I64(x) => Some((*x as f64, true)),
                    ColValue::F64(x) => Some((*x, false)),
                    _ => None,
                }
            };
            let (Some((lf, li)), Some((rf, ri))) = (num(&lv), num(&rv)) else {
                return ColValue::Null;
            };
            let both_int = li && ri && *op != sql::ArithOp::Div;
            if both_int {
                let (a, b) = (lf as i64, rf as i64);
                let out = match op {
                    sql::ArithOp::Add => a.checked_add(b),
                    sql::ArithOp::Sub => a.checked_sub(b),
                    sql::ArithOp::Mul => a.checked_mul(b),
                    sql::ArithOp::Div => unreachable!(),
                };
                out.map(ColValue::I64).unwrap_or(ColValue::Null)
            } else {
                let out = match op {
                    sql::ArithOp::Add => lf + rf,
                    sql::ArithOp::Sub => lf - rf,
                    sql::ArithOp::Mul => lf * rf,
                    sql::ArithOp::Div => {
                        if rf == 0.0 {
                            return ColValue::Null;
                        }
                        lf / rf
                    }
                };
                ColValue::F64(out)
            }
        }
        BoundExpr::Not(e) => {
            let v = eval_bound_expr(e, row);
            match v {
                ColValue::I64(x) => ColValue::I64(if x == 0 { 1 } else { 0 }),
                ColValue::Null => ColValue::Null,
                _ => ColValue::Null,
            }
        }
    }
}

/// ⭐ F78: 将解析期 ScalarExpr 绑定列号 + 推导输出类型 (未知列报错).
pub(crate) fn bind_scalar_expr(
    schema: &TableSchema,
    e: &sql::ScalarExpr,
) -> Result<(BoundExpr, ColType), String> {
    match e {
        sql::ScalarExpr::Col(name) => {
            let i = schema
                .col_by_name(name)
                .ok_or_else(|| format!("unknown column '{name}'"))?;
            Ok((BoundExpr::Col(i), schema.columns[i as usize].ty))
        }
        sql::ScalarExpr::Lit(v) => {
            let (cv, ty) = match v {
                SqlValue::Int(x) => (ColValue::I64(*x), ColType::I64),
                SqlValue::Float(x) => (ColValue::F64(*x), ColType::F64),
                SqlValue::Str(b) => (ColValue::Bytes(b.clone()), ColType::Str),
                _ => return Err("unsupported literal in aggregate expression".into()),
            };
            Ok((BoundExpr::Lit(cv), ty))
        }
        sql::ScalarExpr::Bin { op, l, r } => {
            let (lb, lt) = bind_scalar_expr(schema, l)?;
            let (rb, rt) = bind_scalar_expr(schema, r)?;
            // 输出类型: Div → F64; 任一 F64 → F64; 否则 I64
            let out_ty = if *op == sql::ArithOp::Div || lt == ColType::F64 || rt == ColType::F64 {
                ColType::F64
            } else {
                ColType::I64
            };
            Ok((
                BoundExpr::Bin {
                    op: *op,
                    l: Box::new(lb),
                    r: Box::new(rb),
                },
                out_ty,
            ))
        }
        sql::ScalarExpr::JsonGet { base, key, as_text } => {
            let (bb, _) = bind_scalar_expr(schema, base)?;
            let (kb, _) = bind_scalar_expr(schema, key)?;
            // v1: 输出按 Str 承载 (-> 保留 JSON 原文 / ->> 文本)
            Ok((
                BoundExpr::JsonGet {
                    base: Box::new(bb),
                    key: Box::new(kb),
                    as_text: *as_text,
                },
                ColType::Str,
            ))
        }
        sql::ScalarExpr::Not(e) => {
            let (b, _) = bind_scalar_expr(schema, e)?;
            Ok((BoundExpr::Not(Box::new(b)), ColType::Bool))
        }
    }
}

/// ⭐ G2 (F63): 聚合累加器 (NULL 忽略, COUNT(*) 除外; SUM 整列溢出报错).
pub(crate) enum Accum {
    CountStar(u64),
    CountCol(u64),
    /// ⭐ F77: COUNT(DISTINCT col) — 去重集 (类型标记编码, 不计 NULL).
    CountDistinct(std::collections::HashSet<Vec<u8>>),
    SumI {
        acc: i64,
        seen: bool,
    },
    SumF {
        acc: f64,
        seen: bool,
    },
    /// ⭐ F81: SUM(DECIMAL) → i128 定标累加, 输出同 scale Decimal.
    SumDec {
        acc: i128,
        scale: u8,
        seen: bool,
    },
    Avg {
        sum: f64,
        n: u64,
    },
    /// ⭐ 2026-10-17 (审计 P2): AVG(DECIMAL) → i128 定标累加, 输出
    /// scale+6 的 Decimal. 旧实现把 Decimal 转 f64 累加, 金额均值出现
    /// 浮点误差 (且渲染成 DOUBLE 格式).
    AvgDec {
        acc: i128,
        scale: u8,
        n: u64,
    },
    Min(Option<ColValue>),
    Max(Option<ColValue>),
}

impl Accum {
    fn new(func: sql::AggFn, is_star: bool, col_ty: Option<ColType>, distinct: bool) -> Self {
        match func {
            // ⭐ F77: COUNT(DISTINCT col) → 去重集
            sql::AggFn::Count if distinct => Accum::CountDistinct(std::collections::HashSet::new()),
            sql::AggFn::Count if is_star => Accum::CountStar(0),
            sql::AggFn::Count => Accum::CountCol(0),
            sql::AggFn::Sum => match col_ty {
                Some(ColType::F64) => Accum::SumF {
                    acc: 0.0,
                    seen: false,
                },
                Some(ColType::Decimal { scale, .. }) => Accum::SumDec {
                    acc: 0,
                    scale,
                    seen: false,
                },
                _ => Accum::SumI {
                    acc: 0,
                    seen: false,
                },
            },
            sql::AggFn::Avg => match col_ty {
                // ⚠️ 此处 col_ty 对 AVG 是**输出**类型 (scale+6 的 Decimal),
                // 其 scale 不可信; 真实 scale 由首个入值推定 (见 feed).
                Some(ColType::Decimal { .. }) => Accum::AvgDec {
                    acc: 0,
                    scale: 0,
                    n: 0,
                },
                _ => Accum::Avg { sum: 0.0, n: 0 },
            },
            sql::AggFn::Min => Accum::Min(None),
            sql::AggFn::Max => Accum::Max(None),
        }
    }

    fn feed(&mut self, v: &ColValue) -> Result<(), String> {
        match self {
            Accum::CountStar(n) => *n += 1,
            Accum::CountCol(n) => {
                if !matches!(v, ColValue::Null) {
                    *n += 1;
                }
            }
            // ⭐ F77: COUNT(DISTINCT) — 非 NULL 值按类型标记编码入集
            Accum::CountDistinct(set) => {
                if !matches!(v, ColValue::Null) {
                    set.insert(encode_col_key(v));
                }
            }
            Accum::SumI { acc, seen } => match v {
                ColValue::I64(x) => {
                    *acc = acc.checked_add(*x).ok_or("SUM overflow (BIGINT)")?;
                    *seen = true;
                }
                ColValue::Null => {}
                _ => return Err("SUM requires a numeric column".into()),
            },
            Accum::SumF { acc, seen } => match v {
                ColValue::F64(x) => {
                    *acc += x;
                    *seen = true;
                }
                ColValue::I64(x) => {
                    *acc += *x as f64;
                    *seen = true;
                }
                ColValue::Null => {}
                _ => return Err("SUM requires a numeric column".into()),
            },
            // ⭐ F81: SUM(DECIMAL) 定标 i128 累加 (同 scale)
            Accum::SumDec { acc, seen, .. } => match v {
                ColValue::Decimal(x, _) => {
                    *acc = acc.checked_add(*x).ok_or("SUM overflow (DECIMAL)")?;
                    *seen = true;
                }
                ColValue::Null => {}
                _ => return Err("SUM requires a numeric column".into()),
            },
            Accum::Avg { sum, n } => match v {
                ColValue::F64(x) => {
                    *sum += x;
                    *n += 1;
                }
                ColValue::I64(x) => {
                    *sum += *x as f64;
                    *n += 1;
                }
                // ⭐ F81: AVG(DECIMAL) → f64 (v1; 精度回退)
                ColValue::Decimal(x, sc) => {
                    *sum += *x as f64 / 10f64.powi(*sc as i32);
                    *n += 1;
                }
                ColValue::Null => {}
                _ => return Err("AVG requires a numeric column".into()),
            },
            Accum::AvgDec { acc, scale, n } => match v {
                ColValue::Decimal(x, sc) => {
                    if *n == 0 {
                        *scale = *sc; // 首个非 NULL 值推定 scale (列内一致)
                    } else if *scale != *sc {
                        return Err("AVG(DECIMAL): mixed scales in column".into());
                    }
                    *acc = acc
                        .checked_add(*x)
                        .ok_or_else(|| "AVG(DECIMAL) overflow".to_string())?;
                    *n += 1;
                }
                ColValue::Null => {}
                _ => return Err("AVG requires a numeric column".into()),
            },
            Accum::Min(cur) => {
                if !matches!(v, ColValue::Null)
                    && cur.as_ref().is_none_or(|c| cmp_colvalue(v, c).is_lt())
                {
                    *cur = Some(v.clone());
                }
            }
            Accum::Max(cur) => {
                if !matches!(v, ColValue::Null)
                    && cur.as_ref().is_none_or(|c| cmp_colvalue(v, c).is_gt())
                {
                    *cur = Some(v.clone());
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> ColValue {
        match self {
            Accum::CountStar(n) | Accum::CountCol(n) => ColValue::I64(n as i64),
            // ⭐ F77: COUNT(DISTINCT) → 去重集基数
            Accum::CountDistinct(set) => ColValue::I64(set.len() as i64),
            // SUM 空集 → NULL (SQL 语义)
            Accum::SumI { seen: false, .. } | Accum::SumF { seen: false, .. } => ColValue::Null,
            Accum::SumI { acc, .. } => ColValue::I64(acc),
            Accum::SumF { acc, .. } => ColValue::F64(acc),
            // ⭐ F81: SUM(DECIMAL) 空集→NULL; 否则同 scale Decimal
            Accum::SumDec { seen: false, .. } => ColValue::Null,
            Accum::SumDec { acc, scale, .. } => ColValue::Decimal(acc, scale),
            Accum::Avg { n: 0, .. } => ColValue::Null,
            Accum::Avg { sum, n } => ColValue::F64(sum / n as f64),
            // AVG(DECIMAL): 均值 = acc/n, 保留至多 6 位附加精度 (定标整数除法).
            // 溢出兜底回退 f64 (理论边界: scale 38 的极端列).
            Accum::AvgDec { n: 0, .. } => ColValue::Null,
            Accum::AvgDec { acc, scale, n } => {
                let extra = (38u8.saturating_sub(scale)).min(6);
                let factor = 10i128.pow(extra as u32);
                match acc
                    .checked_mul(factor)
                    .and_then(|v| v.checked_div(n as i128))
                {
                    Some(v) => ColValue::Decimal(v, scale + extra),
                    None => ColValue::F64(acc as f64 / 10f64.powi(scale as i32) / n as f64),
                }
            }
            Accum::Min(v) | Accum::Max(v) => v.unwrap_or(ColValue::Null),
        }
    }
}

/// 同型 ColValue 全序比较 (Null 最小; 异型按枚举序 — 同列值不会异型).
pub(crate) fn cmp_colvalue(a: &ColValue, b: &ColValue) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    match (a, b) {
        (ColValue::Null, ColValue::Null) => Equal,
        (ColValue::Null, _) => Less,
        (_, ColValue::Null) => Greater,
        (ColValue::I64(x), ColValue::I64(y)) => x.cmp(y),
        (ColValue::F64(x), ColValue::F64(y)) => x.partial_cmp(y).unwrap_or(Equal),
        (ColValue::I64(x), ColValue::F64(y)) => (*x as f64).partial_cmp(y).unwrap_or(Equal),
        (ColValue::F64(x), ColValue::I64(y)) => x.partial_cmp(&(*y as f64)).unwrap_or(Equal),
        (ColValue::Bytes(x), ColValue::Bytes(y)) => x.cmp(y),
        // ⭐ F81: 同列 Decimal 同 scale → 定标整数直接比较
        (ColValue::Decimal(x, _), ColValue::Decimal(y, _)) => x.cmp(y),
        (ColValue::I64(_) | ColValue::F64(_), ColValue::Bytes(_)) => Less,
        (ColValue::Bytes(_), ColValue::I64(_) | ColValue::F64(_)) => Greater,
        // Decimal 与异型 (同列不会发生): 稳定兜底
        (ColValue::Decimal(_, _), _) => Greater,
        (_, ColValue::Decimal(_, _)) => Less,
    }
}

/// 分桶数上限 (防内存失控).
const AGG_MAX_GROUPS: usize = 64 * 1024;

/// ⭐ G2 (F63): 分桶聚合完成点 — 已过滤行 → 分桶 → 累加 → HAVING →
/// ORDER → OFFSET/LIMIT → 合成结果集 (sql_rows_bytes 三门面统一).
/// ⭐ F69: HAVING 谓词树递归求值 (输出列下标域; NULL 不满足任何比较).
pub(crate) fn eval_having_pred(
    row: &[ColValue],
    pred: &Pred<(usize, sql::CmpOp, sql::SqlValue)>,
) -> bool {
    eval_having_pred_nullable(row, pred) == Some(true)
}

fn eval_having_pred_nullable(
    row: &[ColValue],
    pred: &Pred<(usize, sql::CmpOp, sql::SqlValue)>,
) -> Option<bool> {
    match pred {
        Pred::Leaf((idx, op, val)) => {
            if matches!(val, sql::SqlValue::Null) || matches!(row[*idx], ColValue::Null) {
                return None;
            }
            let rhs = match val {
                sql::SqlValue::Int(x) => ColValue::I64(*x),
                sql::SqlValue::Float(x) => ColValue::F64(*x),
                sql::SqlValue::Str(s) => ColValue::Bytes(s.clone()),
                _ => return Some(false),
            };
            let ord = cmp_colvalue(&row[*idx], &rhs);
            Some(match op {
                sql::CmpOp::Eq => ord.is_eq(),
                sql::CmpOp::Ne => ord.is_ne(),
                sql::CmpOp::Gt => ord.is_gt(),
                sql::CmpOp::Ge => ord.is_ge(),
                sql::CmpOp::Lt => ord.is_lt(),
                sql::CmpOp::Le => ord.is_le(),
                sql::CmpOp::In => false,
                sql::CmpOp::JsonExists => false,
            })
        }
        Pred::And(v) => {
            let mut unknown = false;
            for child in v {
                match eval_having_pred_nullable(row, child) {
                    Some(false) => return Some(false),
                    None => unknown = true,
                    Some(true) => {}
                }
            }
            if unknown { None } else { Some(true) }
        }
        Pred::Or(v) => {
            let mut unknown = false;
            for child in v {
                match eval_having_pred_nullable(row, child) {
                    Some(true) => return Some(true),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            if unknown { None } else { Some(false) }
        }
        Pred::Not(inner) => eval_having_pred_nullable(row, inner).map(|value| !value),
    }
}

/// ⭐ F77: 列值自包含类型标记编码 (只求相等性 + 确定序) —
/// GROUP BY 组键与 COUNT(DISTINCT) 去重集同源, 保证一致. 0=Null/1=I64/2=F64/3=Bytes.
pub(crate) fn encode_col_key_into(key: &mut Vec<u8>, v: &ColValue) {
    match v {
        ColValue::Null => key.push(0u8),
        ColValue::I64(x) => {
            key.push(1u8);
            key.extend_from_slice(&((*x as u64) ^ (1u64 << 63)).to_be_bytes());
        }
        ColValue::F64(x) => {
            key.push(2u8);
            key.extend_from_slice(&x.to_bits().to_be_bytes());
        }
        ColValue::Bytes(b) => {
            key.push(3u8);
            key.extend_from_slice(&(b.len() as u32).to_be_bytes());
            key.extend_from_slice(b);
        }
        // ⭐ F81: Decimal (tag 4 + 16B i128 LE); 同列同 scale → 定标整数唯一
        ColValue::Decimal(x, _) => {
            key.push(4u8);
            key.extend_from_slice(&x.to_le_bytes());
        }
    }
}

pub(crate) fn encode_col_key(v: &ColValue) -> Vec<u8> {
    let mut k = Vec::new();
    encode_col_key_into(&mut k, v);
    k
}

pub(crate) fn materialize_agg_groups(
    spec: &AggSpec,
    rows: Vec<Vec<ColValue>>,
    offset: u32,
    limit: Option<u32>,
) -> MatResult {
    // 分桶: 组键 = 各列保序编码级联 (NULL 归一组, 0x00 标记); BTreeMap =
    // 无 ORDER BY 时输出按组键序 (确定性)
    let mut buckets: std::collections::BTreeMap<Vec<u8>, (Vec<ColValue>, Vec<Accum>)> =
        std::collections::BTreeMap::new();
    let new_accums = |first_row: &[ColValue]| -> Vec<Accum> {
        let _ = first_row;
        spec.items
            .iter()
            .map(|it| match &it.kind {
                AggItemKind::Col(_) => Accum::CountStar(0), // 占位不用 (代表值直出)
                AggItemKind::Agg {
                    func,
                    arg,
                    distinct,
                } => {
                    // ⭐ F81: 直接传 out_ty (含 Decimal{scale}), 让 Accum 选 SumDec/SumF/SumI
                    Accum::new(*func, arg.is_none(), Some(it.out_ty), *distinct)
                }
            })
            .collect()
    };
    // 无 group_by = 全表单桶 (空表也输出一行 — PG 语义)
    if spec.group_idx.is_empty() {
        buckets.insert(Vec::new(), (Vec::new(), new_accums(&[])));
    }
    // 复用组键缓冲: 已有组零分配; 仅新组克隆 key 并保存代表列值 (只存
    // 输出项对应的 Col 值, 不再整行 clone).
    let mut key_buf: Vec<u8> = Vec::new();
    for values in &rows {
        key_buf.clear();
        for &gi in &spec.group_idx {
            // 自包含类型标记编码 (只求相等性 + 确定序; 代表值另存)
            encode_col_key_into(&mut key_buf, &values[gi as usize]);
        }
        let entry = match buckets.get_mut(&key_buf) {
            Some(entry) => entry,
            None => {
                if buckets.len() >= AGG_MAX_GROUPS {
                    return Err("too many groups (limit 65536)".into());
                }
                let rep: Vec<ColValue> = spec
                    .items
                    .iter()
                    .map(|it| match &it.kind {
                        AggItemKind::Col(ci) => {
                            values.get(*ci as usize).cloned().unwrap_or(ColValue::Null)
                        }
                        AggItemKind::Agg { .. } => ColValue::Null,
                    })
                    .collect();
                let accums = new_accums(values);
                buckets.insert(key_buf.clone(), (rep, accums));
                buckets.get_mut(&key_buf).expect("just inserted")
            }
        };
        for (it, acc) in spec.items.iter().zip(entry.1.iter_mut()) {
            if let AggItemKind::Agg { arg, .. } = &it.kind {
                // ⭐ F78: arg=Some → 逐行求值 (裸列/字面量/算术); None(COUNT(*)) → 常量 1
                match arg {
                    Some(e) => {
                        let v = eval_bound_expr(e, values);
                        acc.feed(&v)?;
                    }
                    None => acc.feed(&ColValue::I64(1))?,
                }
            }
        }
    }
    // 桶 → 输出行 (materialize)
    let mut out: Vec<Vec<ColValue>> = Vec::with_capacity(buckets.len());
    for (_, (rep, accums)) in buckets {
        let mut row = Vec::with_capacity(spec.items.len());
        let mut accums = accums.into_iter();
        let mut rep = rep.into_iter();
        for it in &spec.items {
            match &it.kind {
                AggItemKind::Col(_) => {
                    accums.next(); // 跳过占位累加器
                    row.push(rep.next().unwrap_or(ColValue::Null));
                }
                AggItemKind::Agg { .. } => {
                    rep.next(); // 跳过代表值占位
                    row.push(accums.next().expect("accum 与 items 同长").finish());
                }
            }
        }
        out.push(row);
    }
    // HAVING (输出列比较; ⭐ F69 递归 AND/OR/NOT)
    out.retain(|row| eval_having_pred(row, &spec.having));
    // ORDER BY 输出列
    if !spec.order.is_empty() {
        out.sort_by(|a, b| {
            for (idx, desc) in &spec.order {
                let ord = cmp_colvalue(&a[*idx], &b[*idx]);
                if !ord.is_eq() {
                    return if *desc { ord.reverse() } else { ord };
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    // OFFSET / LIMIT
    let start = (offset as usize).min(out.len());
    let end = match limit {
        Some(l) => (start + l as usize).min(out.len()),
        None => out.len(),
    };
    // 合成结果集 (render_sql_count 同源路径, 三门面统一)
    let cols: Vec<(String, ColType)> = spec
        .items
        .iter()
        .map(|it| (it.label.clone(), it.out_ty))
        .collect();
    // move 切片: 避免 out[start..end].to_vec() 的二次整行拷贝.
    let rows: Vec<Vec<ColValue>> = out.into_iter().skip(start).take(end - start).collect();
    Ok((cols, rows))
}

/// SELECT 聚合完成渲染: (val, pk) 排序 → 覆盖重建或 decode → 残余过滤
/// → ⭐ S2: ORDER BY → OFFSET → LIMIT → 投影/COUNT 结果集.
/// (⭐ O3: 早停时提前调用, agg.rows 取走清空)
pub(crate) fn render_select_agg(
    proto: ProtocolKind,
    binary: bool,
    agg: &mut SqlSelectAgg,
) -> Vec<u8> {
    match materialize_select_agg(agg) {
        Ok((cols, rows)) => {
            let cref: Vec<(&str, ColType)> = cols.iter().map(|(n, t)| (n.as_str(), *t)).collect();
            sql_rows_bytes(proto, binary, &cref, &rows)
        }
        Err(e) => sql_err_bytes(proto, &e),
    }
}

/// ⭐ F71: SELECT 完成点物化 (不渲染) — 返回最终投影列定义 + 行集.
/// 供子查询捕获 (materialize) 与正常渲染 (render_select_agg) 共用.
pub(crate) fn materialize_select_agg(agg: &mut SqlSelectAgg) -> MatResult {
    if let Some(e) = agg.error.take() {
        return Err(e);
    }
    // 全局序: (索引值, pk); 残余过滤全条件 (下推界是超集, 过滤幂等)
    // ⭐ P0-2: 投影下推路径 — shard 只回 down_proj 列 (无 (val,pk) 排序键,
    // 仅简单 SELECT 启用: order 空/无聚合/无 COUNT). 行展开回全列 (未下推列 = NULL,
    // down_proj 契约已含过滤/排序/投影所需列) 后走既有过滤/投影逻辑.
    let mut out_rows: Vec<Vec<ColValue>> = Vec::new();
    // ⭐ 审计 P2 (2026-10-17): COUNT(*) 只需计数, 不必物化行 (原实现把全部
    // 命中行堆进 out_rows 再取 len — 大表 COUNT 白白吃内存).
    // agg_spec (GROUP BY/聚合) 优先, 与下方分支顺序一致.
    let count_only = agg.count && agg.agg_spec.is_none();
    let mut counted: usize = 0;
    if !agg.down_proj.is_empty() {
        let n = agg.schema.columns.len();
        let plain = std::mem::take(&mut agg.plain_rows);
        // 全列按 schema 序 (常见 SELECT *) → 免 vec![Null; n] 重建, 直接复用 plain;
        // 其余投影用 move 填槽, 避免逐列 clone.
        let mut full: Vec<Vec<ColValue>> = if agg.down_proj.len() == n
            && agg
                .down_proj
                .iter()
                .enumerate()
                .all(|(k, &ci)| ci as usize == k)
        {
            plain
        } else {
            plain
                .into_iter()
                .map(|row| {
                    let mut values = vec![ColValue::Null; n];
                    for (&ci, v) in agg.down_proj.iter().zip(row) {
                        values[ci as usize] = v;
                    }
                    values
                })
                .collect()
        };
        // ⭐ P0-2: 按 pk 排序 — 与 TableScan 全局 (val,pk) 序一致 (无 ORDER 默认 pk 序;
        // LIMIT 无 ORDER 语义 = 全局 pk 序前 N). pk 列由 row_cols 契约保证已下推.
        full.sort_by(|a, b| sql_order_cmp(a, b, &[(agg.schema.pk_col, false)]));
        // early_cut 仅在已消排或 order 空时可用; down_proj 分支已按 pk 升序
        // 排序, 因此 ORDER BY pk ASC 视为已消排. 其余 ORDER BY 必须先收集
        // 全部行再排序 (与下方 Index/TableScan 路径一致).
        let pk_order =
            agg.order.len() == 1 && !agg.order[0].1 && agg.order[0].0 == agg.schema.pk_col;
        let order_sorted = agg.order.is_empty() || agg.sorted || pk_order;
        let early_cut: Option<usize> = if agg.count || !order_sorted || agg.agg_spec.is_some() {
            None
        } else {
            agg.limit.map(|l| (l + agg.offset) as usize)
        };
        for values in full {
            if eval_pred(&agg.schema, &values, &agg.conds) {
                if count_only {
                    counted += 1;
                    continue;
                }
                out_rows.push(values);
                if let Some(cut) = early_cut
                    && out_rows.len() >= cut
                {
                    break;
                }
            }
        }
    } else {
        let mut rows = std::mem::take(&mut agg.rows);
        rows.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        // ⭐ 修复: OR→IndexUnion 分支区间可能重叠 → 同一 (索引值, pk) 条目
        // 可能从多个分支重复回传. 排序后重复项相邻, 先去重再做残余过滤/
        // 早停/排序/分页, 保证 ORDER BY/LIMIT/OFFSET 语义与单分支一致.
        rows.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
        // ⭐ M2b: sorted=true 时行序已按 (val,pk) 索引序排列 (= ORDER BY 序),
        // 残余过滤不破坏相对顺序 → 过滤后取前 limit+offset 即可早停.
        // (未消排的排序必须全量收集后再 sql_order_cmp, 禁用 early_cut.)
        let early_cut: Option<usize> =
            if agg.count || (!agg.order.is_empty() && !agg.sorted) || agg.agg_spec.is_some() {
                None
            } else {
                agg.limit.map(|l| (l + agg.offset) as usize)
            };
        for (val, pk, rb) in &rows {
            let decoded = if let Some((idx_col, pk_col)) = agg.cover {
                let n = agg.schema.columns.len();
                let iv = col_from_ordered_bytes(agg.schema.columns[idx_col as usize].ty, val);
                let pv = col_from_ordered_bytes(agg.schema.columns[pk_col as usize].ty, pk);
                match (iv, pv) {
                    (Some(iv), Some(pv)) => {
                        let mut values = vec![ColValue::Null; n];
                        values[idx_col as usize] = iv;
                        values[pk_col as usize] = pv;
                        Ok(values)
                    }
                    _ => Err("bad covered index entry".to_string()),
                }
            } else {
                storage::row::decode_row(&agg.schema, rb).map_err(|e| e.to_string())
            };
            let values = decoded?;
            if eval_pred(&agg.schema, &values, &agg.conds) {
                if count_only {
                    counted += 1;
                    continue;
                }
                out_rows.push(values);
                if let Some(cut) = early_cut
                    && out_rows.len() >= cut
                {
                    break;
                }
            }
        }
    }
    // ⭐ 审计 P2 (2026-10-17): 结果集内存护栏 — 无 LIMIT 的大表 ORDER BY /
    // 大结果集渲染会把 worker 内存吃穿 (OOM). 与 JOIN_MAX_ROWS 同款处理.
    if out_rows.len() > SELECT_MAX_ROWS {
        return Err(format!(
            "result set too large (limit {SELECT_MAX_ROWS} rows); add LIMIT or narrow WHERE"
        ));
    }
    // ⭐ G2: 广义聚合
    if let Some(spec) = agg.agg_spec.take() {
        return materialize_agg_groups(&spec, out_rows, agg.offset, agg.limit);
    }
    // ⭐ S2: COUNT(*)
    if count_only {
        return Ok((
            vec![("COUNT(*)".to_string(), ColType::I64)],
            vec![vec![ColValue::I64(counted as i64)]],
        ));
    }
    // ⭐ M2b: 排序消排 — sorted=true 时 out_rows 已按索引序 (= ORDER BY 序),
    // 残余过滤不破坏相对顺序 → 免 sql_order_cmp 全量排序.
    if !agg.order.is_empty() && !agg.sorted {
        out_rows.sort_by(|a, b| sql_order_cmp(a, b, &agg.order));
    }
    let start = (agg.offset as usize).min(out_rows.len());
    let end = match agg.limit {
        Some(l) => (start + l as usize).min(out_rows.len()),
        None => out_rows.len(),
    };
    // 投影到输出列 (与 render_sql_rows 同义); ⭐ F76: out_names 有则用作列名 (AS 别名).
    // ⭐ compat: 含表达式投影 (JSONB 求值) → 逐行构建输出.
    let (cols, proj_rows): (Vec<(String, ColType)>, Vec<Vec<ColValue>>) =
        if agg.expr_proj.iter().any(|o| o.is_some()) {
            let mut cols: Vec<(String, ColType)> = Vec::new();
            let mut rows: Vec<Vec<ColValue>> = Vec::new();
            for r in &out_rows[start..end] {
                let (c, v) =
                    project_output_row(&agg.schema, &agg.proj, &agg.expr_proj, &agg.out_names, r);
                if cols.is_empty() {
                    cols = c;
                }
                rows.push(v);
            }
            (cols, rows)
        } else {
            let cols: Vec<(String, ColType)> = agg
                .proj
                .iter()
                .enumerate()
                .map(|(k, &i)| {
                    let c = &agg.schema.columns[i as usize];
                    let name = agg
                        .out_names
                        .get(k)
                        .and_then(|o| o.clone())
                        .unwrap_or_else(|| c.name.clone());
                    (name, c.ty)
                })
                .collect();
            let proj_rows: Vec<Vec<ColValue>> = if agg.proj.len() == agg.schema.columns.len()
                && agg.proj.iter().enumerate().all(|(k, &i)| i as usize == k)
            {
                // 全列投影 (常见 SELECT *): 直接 move 选中行, 免逐列 clone.
                out_rows.into_iter().skip(start).take(end - start).collect()
            } else {
                out_rows[start..end]
                    .iter()
                    .map(|r| agg.proj.iter().map(|&i| r[i as usize].clone()).collect())
                    .collect()
            };
            (cols, proj_rows)
        };
    Ok((cols, proj_rows))
}

// =====================================================================
// ⭐ Z2 (MySQL wire 门面): 帧循环 — 握手/登录状态机 + COM_QUERY
// =====================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn two_col_schema() -> std::sync::Arc<TableSchema> {
        std::sync::Arc::new(
            storage::schema::TableSchema::new(
                vec![
                    storage::schema::Column {
                        name: "id".into(),
                        ty: storage::schema::ColType::I64,
                        nullable: false,
                        default: None,
                    },
                    storage::schema::Column {
                        name: "v".into(),
                        ty: storage::schema::ColType::I64,
                        nullable: true,
                        default: None,
                    },
                ],
                0,
                &[],
                &[],
                &[],
                &[],
                &[],
            )
            .unwrap(),
        )
    }

    fn agg_with_plain_rows(
        schema: std::sync::Arc<TableSchema>,
        n: usize,
        count: bool,
    ) -> SqlSelectAgg {
        // down_proj 路径: plain_rows 直接给 (免构造 row 字节); 空 And = 恒真谓词
        let plain_rows: Vec<Vec<ColValue>> = (0..n)
            .map(|i| vec![ColValue::I64(i as i64), ColValue::I64(0)])
            .collect();
        SqlSelectAgg {
            remaining: 0,
            error: None,
            rows: Vec::new(),
            txn_read: None,
            schema,
            conds: Pred::And(Vec::new()),
            limit: None,
            proj: vec![0, 1],
            cover: None,
            unique_early: false,
            done: true,
            dml: None,
            dml_target: None,
            order: vec![(0, false)],
            sorted: false,
            offset: 0,
            count,
            agg_spec: None,
            out_names: Vec::new(),
            expr_proj: Vec::new(),
            down_proj: vec![0, 1],
            plain_rows,
        }
    }

    /// ⭐ 审计 P2 (2026-10-17): 无 LIMIT 的大结果集必须报错, 不得把 worker
    /// 内存吃穿 (对齐 JOIN_MAX_ROWS).
    #[test]
    fn materialize_select_agg_caps_result_set() {
        let n = SELECT_MAX_ROWS + 8;
        let mut agg = agg_with_plain_rows(two_col_schema(), n, false);
        let err = materialize_select_agg(&mut agg).unwrap_err();
        assert!(err.contains("result set too large"), "超限应报错: {err}");
    }

    /// COUNT(*) 只计数不物化 → 不受护栏影响 (且不再白白堆内存).
    #[test]
    fn materialize_select_agg_count_does_not_materialize() {
        let n = SELECT_MAX_ROWS + 8;
        let mut agg = agg_with_plain_rows(two_col_schema(), n, true);
        let (cols, rows) = materialize_select_agg(&mut agg).expect("count 不受护栏限制");
        assert_eq!(cols[0].0, "COUNT(*)");
        assert_eq!(rows, vec![vec![ColValue::I64(n as i64)]]);
    }

    /// LIMIT 早停的查询即使表很大也不触发护栏 (行数被 limit 截断).
    #[test]
    fn materialize_select_agg_limit_under_cap_ok() {
        let mut agg = agg_with_plain_rows(two_col_schema(), SELECT_MAX_ROWS + 8, false);
        agg.limit = Some(10);
        let (_, rows) = materialize_select_agg(&mut agg).expect("limit 内应正常");
        assert_eq!(rows.len(), 10);
    }

    #[test]
    fn having_null_comparison_stays_unknown_under_not() {
        let row = vec![ColValue::I64(1), ColValue::Null];
        let pred = Pred::Not(Box::new(Pred::Leaf((
            1,
            sql::CmpOp::Eq,
            sql::SqlValue::Null,
        ))));
        assert!(!eval_having_pred(&row, &pred));
    }

    #[test]
    fn down_proj_permuted_columns_reconstructs_full_row() {
        let schema = two_col_schema();
        let mut agg = agg_with_plain_rows(schema.clone(), 3, false);
        // 下推列序与 schema 序不同: [v, id] → worker 重建为 [id, v]
        agg.down_proj = vec![1, 0];
        agg.plain_rows = (0..3)
            .map(|i| vec![ColValue::I64(100), ColValue::I64(i)])
            .collect();
        agg.conds = Pred::Leaf(Cond {
            col: "v".into(),
            op: sql::CmpOp::Eq,
            val: sql::SqlValue::Int(100),
            set: vec![],
            is_null_check: false,
        });
        agg.order = Vec::new();
        let (cols, rows) = materialize_select_agg(&mut agg).expect("materialize");
        assert_eq!(cols.len(), 2);
        assert_eq!(
            rows,
            vec![
                vec![ColValue::I64(0), ColValue::I64(100)],
                vec![ColValue::I64(1), ColValue::I64(100)],
                vec![ColValue::I64(2), ColValue::I64(100)],
            ]
        );
    }

    #[test]
    fn materialize_select_agg_dedups_duplicate_index_entries() {
        let schema = two_col_schema();
        let rb = |id: i64| {
            storage::row::encode_row(&schema, &[ColValue::I64(id), ColValue::I64(id * 10)]).unwrap()
        };
        let mut agg = agg_with_plain_rows(schema.clone(), 0, false);
        agg.down_proj = Vec::new();
        agg.plain_rows = Vec::new();
        agg.rows = vec![
            (vec![10], vec![1], rb(1)),
            (vec![10], vec![1], rb(1)), // OR 分支重叠重复条目
            (vec![20], vec![2], rb(2)),
        ];
        agg.order = Vec::new();
        agg.limit = Some(2); // early_cut 必须发生在去重之后
        let (_, rows) = materialize_select_agg(&mut agg).expect("materialize");
        assert_eq!(
            rows,
            vec![
                vec![ColValue::I64(1), ColValue::I64(10)],
                vec![ColValue::I64(2), ColValue::I64(20)],
            ],
            "重复索引条目应在早停/分页前去重"
        );
    }

    /// 子集投影 (down_proj 长度 < schema 列数): 未下推列填 NULL,
    /// 过滤列/投影列仍取到正确值, 不发生长度误判.
    #[test]
    fn down_proj_subset_projection_reconstructs_full_row() {
        let schema = two_col_schema();
        let mut agg = agg_with_plain_rows(schema, 2, false);
        agg.down_proj = vec![1]; // 只下推 v
        agg.plain_rows = vec![vec![ColValue::I64(100)], vec![ColValue::I64(7)]];
        agg.proj = vec![1];
        agg.order = Vec::new();
        agg.conds = Pred::Leaf(Cond {
            col: "v".into(),
            op: sql::CmpOp::Eq,
            val: sql::SqlValue::Int(100),
            set: vec![],
            is_null_check: false,
        });
        let (cols, rows) = materialize_select_agg(&mut agg).expect("materialize");
        assert_eq!(cols.len(), 1);
        assert_eq!(cols[0].0, "v");
        assert_eq!(rows, vec![vec![ColValue::I64(100)]]);
    }

    /// 全列按 schema 序 (down_proj identity) 直通: 保留 NULL 值.
    #[test]
    fn down_proj_full_identity_preserves_plain_rows() {
        let schema = two_col_schema();
        let mut agg = agg_with_plain_rows(schema, 2, false);
        agg.down_proj = vec![0, 1];
        agg.plain_rows = vec![
            vec![ColValue::I64(1), ColValue::Null],
            vec![ColValue::I64(2), ColValue::I64(5)],
        ];
        agg.order = Vec::new();
        let (_, rows) = materialize_select_agg(&mut agg).expect("materialize");
        assert_eq!(
            rows,
            vec![
                vec![ColValue::I64(1), ColValue::Null],
                vec![ColValue::I64(2), ColValue::I64(5)],
            ]
        );
    }

    /// 组键缓冲复用 + 代表值按 items 位置存: 多列组键不串组、
    /// 重复组只保留首行代表值并正确累计.
    #[test]
    fn materialize_agg_groups_reuses_key_buffer_and_rep_values() {
        let i64_ty = storage::schema::ColType::I64;
        let spec = AggSpec {
            items: vec![
                AggItem {
                    label: "id".into(),
                    kind: AggItemKind::Col(0),
                    out_ty: i64_ty,
                },
                AggItem {
                    label: "v".into(),
                    kind: AggItemKind::Col(1),
                    out_ty: i64_ty,
                },
                AggItem {
                    label: "COUNT(*)".into(),
                    kind: AggItemKind::Agg {
                        func: sql::AggFn::Count,
                        arg: None,
                        distinct: false,
                    },
                    out_ty: i64_ty,
                },
            ],
            group_idx: vec![0, 1],
            having: Pred::And(Vec::new()),
            order: Vec::new(),
        };
        let rows = vec![
            vec![ColValue::I64(1), ColValue::I64(10)],
            vec![ColValue::I64(1), ColValue::I64(20)],
            vec![ColValue::I64(1), ColValue::I64(10)],
            vec![ColValue::I64(2), ColValue::I64(10)],
        ];
        let (cols, out) = materialize_agg_groups(&spec, rows, 0, None).expect("agg groups");
        assert_eq!(cols.len(), 3);
        assert_eq!(cols[2].0, "COUNT(*)");
        assert_eq!(
            out,
            vec![
                vec![ColValue::I64(1), ColValue::I64(10), ColValue::I64(2)],
                vec![ColValue::I64(1), ColValue::I64(20), ColValue::I64(1)],
                vec![ColValue::I64(2), ColValue::I64(10), ColValue::I64(1)],
            ]
        );
    }
}
