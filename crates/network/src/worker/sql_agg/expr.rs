use super::agg::encode_col_key;
use super::*;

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
    pub(super) fn new(
        func: sql::AggFn,
        is_star: bool,
        col_ty: Option<ColType>,
        distinct: bool,
    ) -> Self {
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

    pub(super) fn feed(&mut self, v: &ColValue) -> Result<(), String> {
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

    pub(super) fn finish(self) -> ColValue {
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
pub(super) const AGG_MAX_GROUPS: usize = 64 * 1024;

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
