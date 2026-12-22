use super::types::{ColValue, RowArith, RowExpr};

/// ⭐ PG 兼容: 对旧行值求值行更新表达式. 未知/类型不符 → Null (与 SQL 语义对齐).
pub fn eval_row_expr(e: &RowExpr, values: &[ColValue]) -> ColValue {
    match e {
        RowExpr::Lit(v) => v.clone(),
        RowExpr::Col(i) => values.get(*i as usize).cloned().unwrap_or(ColValue::Null),
        RowExpr::Not(inner) => match eval_row_expr(inner, values) {
            ColValue::I64(x) => ColValue::I64(if x == 0 { 1 } else { 0 }),
            ColValue::Null => ColValue::Null,
            _ => ColValue::Null,
        },
        RowExpr::Bin { op, l, r } => {
            let (lv, rv) = (eval_row_expr(l, values), eval_row_expr(r, values));
            // 提数: (值, 是否整型); 非数值/NULL → None
            let num = |v: &ColValue| -> Option<(i64, f64, bool)> {
                match v {
                    ColValue::I64(x) => Some((*x, *x as f64, true)),
                    ColValue::F64(x) => Some((0, *x, false)),
                    _ => None,
                }
            };
            let (Some((li, lf, li_is)), Some((ri, rf, ri_is))) = (num(&lv), num(&rv)) else {
                return ColValue::Null;
            };
            let both_int = li_is && ri_is && *op != RowArith::Div;
            if both_int {
                let out = match op {
                    RowArith::Add => li.checked_add(ri),
                    RowArith::Sub => li.checked_sub(ri),
                    RowArith::Mul => li.checked_mul(ri),
                    RowArith::Div => unreachable!(),
                    RowArith::Rem => li.checked_rem(ri),
                };
                return out.map(ColValue::I64).unwrap_or(ColValue::Null);
            }
            let out = match op {
                RowArith::Add => lf + rf,
                RowArith::Sub => lf - rf,
                RowArith::Mul => lf * rf,
                RowArith::Div => {
                    if rf == 0.0 {
                        return ColValue::Null;
                    }
                    lf / rf
                }
                RowArith::Rem => {
                    if rf == 0.0 {
                        return ColValue::Null;
                    }
                    lf % rf
                }
            };
            ColValue::F64(out)
        }
    }
}
