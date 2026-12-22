// SQL 值评估子模块：predicate。
use super::super::*;
use super::*;

/// 行值 vs 全部 WHERE 条件 (AND; NULL 列比较恒 false — SQL 语义).
/// ⭐ F69: 单条 Cond 判定 (NULL 列恒 false).
pub(crate) fn eval_cond_leaf_nullable(
    schema: &TableSchema,
    values: &[ColValue],
    c: &Cond,
) -> Option<bool> {
    use std::cmp::Ordering;
    let Some(i) = schema.col_by_name(&c.col) else {
        return Some(false); // plan 已校验, 防御
    };
    let cv = &values[i as usize];
    let colty = schema.columns[i as usize].ty;
    if c.is_null_check {
        return Some(match c.op {
            CmpOp::Eq => *cv == ColValue::Null,
            CmpOp::Ne => *cv != ColValue::Null,
            _ => false,
        });
    }
    if c.op == CmpOp::In {
        if *cv == ColValue::Null {
            return None;
        }
        let mut has_null = false;
        if c.set.len() > 64 {
            match cv {
                ColValue::I64(x) if c.set.iter().all(|v| matches!(v, SqlValue::Int(_))) => {
                    return Some(
                        c.set
                            .binary_search_by(|v| match v {
                                SqlValue::Int(b) => b.cmp(x),
                                _ => std::cmp::Ordering::Less,
                            })
                            .is_ok(),
                    );
                }
                ColValue::Bytes(x) if c.set.iter().all(|v| matches!(v, SqlValue::Str(_))) => {
                    if colty == ColType::Uuid {
                        let mut coerced: Vec<Vec<u8>> = Vec::with_capacity(c.set.len());
                        for v in &c.set {
                            let SqlValue::Str(s) = v else { unreachable!() };
                            let uuid = std::str::from_utf8(s).ok().and_then(parse_uuid)?;
                            coerced.push(uuid);
                        }
                        coerced.sort();
                        return Some(coerced.binary_search(x).is_ok());
                    }
                    return Some(
                        c.set
                            .binary_search_by(|v| match v {
                                SqlValue::Str(b) => b.as_slice().cmp(x.as_slice()),
                                _ => std::cmp::Ordering::Less,
                            })
                            .is_ok(),
                    );
                }
                _ => {}
            }
        }
        for v in &c.set {
            if matches!(v, SqlValue::Null) {
                has_null = true;
                continue;
            }
            let cvt = coerce_cmp_lit_uuid(colty, v);
            if sql_cmp(cv, cvt.as_ref().unwrap_or(v)) == Some(Ordering::Equal) {
                return Some(true);
            }
        }
        return if has_null { None } else { Some(false) };
    }
    if matches!(c.val, SqlValue::Null) {
        return None;
    }
    let cval = coerce_cmp_lit_uuid(colty, &c.val);
    sql_cmp(cv, cval.as_ref().unwrap_or(&c.val)).map(|o| match c.op {
        CmpOp::Eq => o == Ordering::Equal,
        CmpOp::Ne => o != Ordering::Equal,
        CmpOp::Gt => o == Ordering::Greater,
        CmpOp::Ge => o != Ordering::Less,
        CmpOp::Lt => o == Ordering::Less,
        CmpOp::Le => o != Ordering::Greater,
        CmpOp::In => unreachable!(),
        CmpOp::JsonExists => {
            let key = sql_to_col(ColType::Str, &c.val).unwrap_or(ColValue::Null);
            eval_json_exists(cv, &key)
        }
    })
}

/// ⭐ F69: WHERE 谓词树递归求值 (SQL 三值逻辑).
pub(crate) fn eval_pred(schema: &TableSchema, values: &[ColValue], pred: &Pred<Cond>) -> bool {
    eval_pred_nullable(schema, values, pred) == Some(true)
}

pub(crate) fn eval_pred_nullable(
    schema: &TableSchema,
    values: &[ColValue],
    pred: &Pred<Cond>,
) -> Option<bool> {
    match pred {
        Pred::Leaf(c) => eval_cond_leaf_nullable(schema, values, c),
        Pred::And(v) => {
            let mut unknown = false;
            for child in v {
                match eval_pred_nullable(schema, values, child) {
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
                match eval_pred_nullable(schema, values, child) {
                    Some(true) => return Some(true),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            if unknown { None } else { Some(false) }
        }
        Pred::Not(inner) => eval_pred_nullable(schema, values, inner).map(|value| !value),
    }
}

/// ⭐ F69: 系统表专用 eval — `__` 前缀内部标记叶子视为真 (已在生成器处理).
pub(crate) fn eval_pred_sysq(schema: &TableSchema, values: &[ColValue], pred: &Pred<Cond>) -> bool {
    eval_pred_sysq_nullable(schema, values, pred) == Some(true)
}

pub(crate) fn eval_pred_sysq_nullable(
    schema: &TableSchema,
    values: &[ColValue],
    pred: &Pred<Cond>,
) -> Option<bool> {
    match pred {
        Pred::Leaf(c) if c.col.starts_with("__") => Some(true),
        Pred::Leaf(c) => eval_cond_leaf_sysq(schema, values, c),
        Pred::And(v) => {
            let mut unknown = false;
            for child in v {
                match eval_pred_sysq_nullable(schema, values, child) {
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
                match eval_pred_sysq_nullable(schema, values, child) {
                    Some(true) => return Some(true),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            if unknown { None } else { Some(false) }
        }
        Pred::Not(inner) => eval_pred_sysq_nullable(schema, values, inner).map(|value| !value),
    }
}

/// ⭐ 2026-10-17 (审计 P2): 系统表虚拟列**全为 Str schema** — 数值字面量
/// 比较 (如 `ordinal_position > 5`) 会退化成字典序 ("10" < "5")。
/// 数值字面量 vs 可解析为数值的文本列值 → 按数值比较; 否则回退通用路径.
pub(crate) fn eval_cond_leaf_sysq(
    schema: &TableSchema,
    values: &[ColValue],
    c: &Cond,
) -> Option<bool> {
    use std::cmp::Ordering;
    if !matches!(c.op, CmpOp::In | CmpOp::JsonExists)
        && matches!(c.val, SqlValue::Int(_) | SqlValue::Float(_))
        && let Some(i) = schema.col_by_name(&c.col)
        && let Some((a, b)) = sysq_numeric_pair(&values[i as usize], &c.val)
        && let Some(o) = a.partial_cmp(&b)
    {
        return Some(match c.op {
            CmpOp::Eq => o == Ordering::Equal,
            CmpOp::Ne => o != Ordering::Equal,
            CmpOp::Gt => o == Ordering::Greater,
            CmpOp::Ge => o != Ordering::Less,
            CmpOp::Lt => o == Ordering::Less,
            CmpOp::Le => o != Ordering::Greater,
            _ => unreachable!("上方已排除 In/JsonExists"),
        });
    }
    eval_cond_leaf_nullable(schema, values, c)
}

/// 文本/数值列值 vs 数值字面量 → (f64, f64); 任一不可按数值解析 → None.
pub(crate) fn sysq_numeric_pair(cv: &ColValue, lit: &SqlValue) -> Option<(f64, f64)> {
    let a = match cv {
        ColValue::Bytes(b) => std::str::from_utf8(b).ok()?.trim().parse::<f64>().ok()?,
        ColValue::I64(v) => *v as f64,
        ColValue::F64(v) => *v,
        _ => return None,
    };
    let b = match lit {
        SqlValue::Int(v) => *v as f64,
        SqlValue::Float(v) => *v,
        _ => return None,
    };
    Some((a, b))
}

/// ⭐ F80: WHERE/比较字面量按目标列类型强制转换 — DATE/TIME/TIMESTAMP 的
/// 字符串字面量 → i64 微秒 (SqlValue::Int), BOOL 文本 → 0/1. 无需转换返回 None.
pub(crate) fn coerce_cmp_lit(ty: ColType, sv: &SqlValue) -> Option<SqlValue> {
    let s = match sv {
        SqlValue::Str(b) => std::str::from_utf8(b).ok()?,
        _ => return None,
    };
    match ty {
        ColType::Date => parse_date_micros(s).map(SqlValue::Int),
        ColType::Time => parse_time_micros(s).map(SqlValue::Int),
        ColType::Timestamp => parse_timestamp_micros(s).map(SqlValue::Int),
        ColType::Bool => match s.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "t" | "yes" | "y" => Some(SqlValue::Int(1)),
            "0" | "false" | "f" | "no" | "n" => Some(SqlValue::Int(0)),
            _ => None,
        },
        _ => None,
    }
}

/// ⭐ PG 兼容: 比较字面量 coercion — UUID 列文本 (36 字符) → 16B (SqlValue::Str
/// 字节载体); 其余类型走 `coerce_cmp_lit`.
pub(crate) fn coerce_cmp_lit_uuid(colty: ColType, v: &SqlValue) -> Option<SqlValue> {
    if colty == ColType::Uuid {
        match v {
            SqlValue::Str(s) => std::str::from_utf8(s)
                .ok()
                .and_then(parse_uuid)
                .map(SqlValue::Str),
            _ => None,
        }
    } else {
        coerce_cmp_lit(colty, v)
    }
}

/// 列值与字面量比较 (数值跨型比较; NULL/类型不符 → None = 条件 false).
/// ⭐ P1: 数值列 vs 文本 → 按文本数字解析比较 (PG 文本参数弱类型, 与 sql_to_col 一致).
pub(crate) fn sql_cmp(cv: &ColValue, sv: &SqlValue) -> Option<std::cmp::Ordering> {
    match (cv, sv) {
        // 普通比较的任一操作数为 NULL → UNKNOWN；IS [NOT] NULL 由显式标记处理。
        (_, SqlValue::Null) => None,
        (ColValue::Null, _) => None,
        (ColValue::I64(a), SqlValue::Int(b)) => Some(a.cmp(b)),
        (ColValue::I64(a), SqlValue::Float(b)) => (*a as f64).partial_cmp(b),
        (ColValue::F64(a), SqlValue::Int(b)) => a.partial_cmp(&(*b as f64)),
        (ColValue::F64(a), SqlValue::Float(b)) => a.partial_cmp(b),
        (ColValue::Bytes(a), SqlValue::Str(b)) => Some(a.as_slice().cmp(b.as_slice())),
        (ColValue::I64(a), SqlValue::Str(s)) => {
            let t = std::str::from_utf8(s).ok()?.trim();
            if let Ok(b) = t.parse::<i64>() {
                Some(a.cmp(&b))
            } else {
                (*a as f64).partial_cmp(&t.parse::<f64>().ok()?)
            }
        }
        (ColValue::F64(a), SqlValue::Str(s)) => {
            a.partial_cmp(&std::str::from_utf8(s).ok()?.trim().parse::<f64>().ok()?)
        }
        // ⭐ F81: DECIMAL 比较 — 字面量转同 scale 定标整数 (精确); Float 走 f64 兜底
        (ColValue::Decimal(a, sc), SqlValue::Int(b)) => (*b as i128)
            .checked_mul(pow10_i128(*sc)?)
            .map(|bb| a.cmp(&bb)),
        (ColValue::Decimal(a, sc), SqlValue::Str(s)) => {
            let t = std::str::from_utf8(s).ok()?.trim();
            match parse_decimal(t, *sc) {
                Some(bb) => Some(a.cmp(&bb)),
                None => (*a as f64 / 10f64.powi(*sc as i32)).partial_cmp(&t.parse::<f64>().ok()?),
            }
        }
        (ColValue::Decimal(a, sc), SqlValue::Float(b)) => {
            (*a as f64 / 10f64.powi(*sc as i32)).partial_cmp(b)
        }
        _ => None,
    }
}
