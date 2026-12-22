// WHERE 常量算术/比较折叠.
use super::super::ast::*;
use super::super::parser::{P, Tok};

/// ⭐ P0-1: 折叠 cond 右值的字面量算术 (`a = 1+2` → `a = 3`). 仅数值;
/// 含列引用/字符串遇算术符报错 (v1).
pub(crate) fn fold_cond_arith(p: &mut P, first: SqlValue) -> Result<SqlValue, String> {
    // ⭐ 2026-10-17 (审计新 P1-8): 标准优先级, 与 UPDATE SET 侧统一:
    // term 层先折 `*` `/`, expr 层再折 `+` `-`. 旧实现单层左结合,
    // `a = 2 + 3 * 4` 会折成 20 而非 14.
    fn fold_term(p: &mut P, first: SqlValue) -> Result<SqlValue, String> {
        let mut acc = first;
        loop {
            let op = match p.peek() {
                Some(Tok::Star) => ArithOp::Mul,
                Some(Tok::Slash) => ArithOp::Div,
                _ => break,
            };
            p.next()?;
            let rhs = p.value()?;
            acc = eval_const_bin(op, acc, rhs)?;
        }
        Ok(acc)
    }
    let mut acc = fold_term(p, first)?;
    loop {
        let op = match p.peek() {
            Some(Tok::Plus) => ArithOp::Add,
            Some(Tok::Minus) => ArithOp::Sub,
            _ => break,
        };
        p.next()?;
        let first = p.value()?;
        let rhs = fold_term(p, first)?;
        acc = eval_const_bin(op, acc, rhs)?;
    }
    Ok(acc)
}

/// ⭐ P0-1: 常量二元算术求值 (Int/Float; 溢出/除零/非数值报错).
pub(crate) fn eval_const_bin(op: ArithOp, l: SqlValue, r: SqlValue) -> Result<SqlValue, String> {
    use SqlValue::{Float, Int};
    match (l, r) {
        (Int(a), Int(b)) => {
            let v = match op {
                ArithOp::Add => a.checked_add(b),
                ArithOp::Sub => a.checked_sub(b),
                ArithOp::Mul => a.checked_mul(b),
                ArithOp::Div => a.checked_div(b),
            };
            v.map(Int)
                .ok_or_else(|| "integer overflow/div-by-zero in constant expression".into())
        }
        (Float(a), Float(b)) => Ok(Float(match op {
            ArithOp::Add => a + b,
            ArithOp::Sub => a - b,
            ArithOp::Mul => a * b,
            ArithOp::Div => a / b,
        })),
        (Float(a), Int(b)) => eval_const_bin(op, Float(a), Float(b as f64)),
        (Int(a), Float(b)) => eval_const_bin(op, Float(a as f64), Float(b)),
        _ => Err("constant arithmetic requires numeric operands".into()),
    }
}

/// ⭐ P0-1: 常量比较求值 (Int/Float/Str; 混合类型报错).
pub(crate) fn const_cmp(l: SqlValue, op: CmpOp, r: SqlValue) -> Result<bool, String> {
    use SqlValue::{Float, Int, Str};
    use std::cmp::Ordering;
    let ord = match (l, r) {
        (Int(a), Int(b)) => a.cmp(&b),
        (Float(a), Float(b)) => a
            .partial_cmp(&b)
            .ok_or_else(|| "constant comparison with NaN".to_string())?,
        (Float(a), Int(b)) => a
            .partial_cmp(&(b as f64))
            .ok_or_else(|| "constant comparison with NaN".to_string())?,
        (Int(a), Float(b)) => (a as f64)
            .partial_cmp(&b)
            .ok_or_else(|| "constant comparison with NaN".to_string())?,
        (Str(a), Str(b)) => a.cmp(&b),
        _ => return Err("constant comparison requires numeric/string operands".into()),
    };
    Ok(match op {
        CmpOp::Eq => ord == Ordering::Equal,
        CmpOp::Ne => ord != Ordering::Equal,
        CmpOp::Gt => ord == Ordering::Greater,
        CmpOp::Ge => ord != Ordering::Less,
        CmpOp::Lt => ord == Ordering::Less,
        CmpOp::Le => ord != Ordering::Greater,
        CmpOp::In => return Err("IN not valid in constant comparison".into()),
        CmpOp::JsonExists => return Err("JSONB '?' not valid in constant comparison".into()),
    })
}
