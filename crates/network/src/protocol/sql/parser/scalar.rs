//! 标量算术表达式解析 (从 parser.rs 拆出).
use super::super::ast::*;
use super::reader::P;
use super::tokenizer::Tok;

/// ⭐ F80: 列类型名 → ColType (parse_create/parse_alter 共用). 吞方言噪声
/// (`DOUBLE PRECISION` / `VARCHAR(n)` / `DECIMAL(p,s)` 长度与精度参数).
/// 返回 (ColType, is_serial) — SERIAL 列由调用方设自动递增默认值.
pub(crate) fn parse_scalar_expr(p: &mut P) -> Result<ScalarExpr, String> {
    let mut lhs = parse_scalar_term(p)?;
    loop {
        let op = match p.peek() {
            Some(Tok::Plus) => ArithOp::Add,
            Some(Tok::Minus) => ArithOp::Sub,
            _ => break,
        };
        p.next()?;
        let rhs = parse_scalar_term(p)?;
        lhs = ScalarExpr::Bin {
            op,
            l: Box::new(lhs),
            r: Box::new(rhs),
        };
    }
    Ok(lhs)
}

fn parse_scalar_term(p: &mut P) -> Result<ScalarExpr, String> {
    let mut lhs = parse_scalar_factor(p)?;
    loop {
        let op = match p.peek() {
            Some(Tok::Star) => ArithOp::Mul,
            Some(Tok::Slash) => ArithOp::Div,
            _ => break,
        };
        p.next()?;
        let rhs = parse_scalar_factor(p)?;
        lhs = ScalarExpr::Bin {
            op,
            l: Box::new(lhs),
            r: Box::new(rhs),
        };
    }
    Ok(lhs)
}

fn parse_scalar_factor(p: &mut P) -> Result<ScalarExpr, String> {
    match p.peek() {
        Some(Tok::LParen) => {
            p.enter_rec()?;
            p.next()?;
            let e = parse_scalar_expr(p)?;
            p.expect(&Tok::RParen, ")")?;
            p.leave_rec();
            Ok(e)
        }
        Some(Tok::Num(_)) | Some(Tok::Str(_)) => Ok(ScalarExpr::Lit(p.value()?)),
        Some(Tok::Ident(_)) => Ok(ScalarExpr::Col(p.ident()?)),
        other => Err(format!("expected column/number/expression, got {other:?}")),
    }
}
