// WHERE / OR / AND / NOT / primary 子句解析子模块.
use super::super::ast::*;
use super::super::parser::{P, Tok};
use super::atom::parse_where_atom;
use super::subquery::parse_paren_subselect;

/// WHERE 子句 (AND 平铺; caller 决定是否必带).
/// ⭐ S2: BETWEEN → Ge+Le, LIKE 'p%' → 前缀范围 (解析期 desugar);
/// IN → CmpOp::In (set); `!=`/`<>` → Ne.
pub(crate) fn parse_where(p: &mut P) -> Result<Pred<Cond>, String> {
    if p.try_kw("WHERE") {
        parse_or_expr(p)
    } else {
        Ok(Pred::And(Vec::new())) // 无 WHERE = 恒真
    }
}

/// ⭐ F69: OR 层 (最低优先级).
pub(crate) fn parse_or_expr(p: &mut P) -> Result<Pred<Cond>, String> {
    let mut terms = vec![parse_and_expr(p)?];
    while p.try_kw("OR") {
        terms.push(parse_and_expr(p)?);
    }
    Ok(if terms.len() == 1 {
        terms.pop().unwrap()
    } else {
        Pred::Or(terms)
    })
}

/// ⭐ F69: AND 层.
pub(crate) fn parse_and_expr(p: &mut P) -> Result<Pred<Cond>, String> {
    let mut terms = vec![parse_not_expr(p)?];
    while p.try_kw("AND") {
        terms.push(parse_not_expr(p)?);
    }
    Ok(if terms.len() == 1 {
        terms.pop().unwrap()
    } else {
        Pred::And(terms)
    })
}

/// ⭐ F69: NOT 层.
pub(crate) fn parse_not_expr(p: &mut P) -> Result<Pred<Cond>, String> {
    if p.try_kw("NOT") {
        p.enter_rec()?; // ⭐ 审计新 P1-10: NOT 前缀递归防爆栈
        let inner = parse_not_expr(p)?;
        p.leave_rec();
        Ok(Pred::Not(Box::new(inner)))
    } else {
        parse_primary(p)
    }
}

/// ⭐ F69: primary = `( <or_expr> )` | EXISTS 子查询 | 单个比较叶子.
pub(crate) fn parse_primary(p: &mut P) -> Result<Pred<Cond>, String> {
    // ⭐ F71: EXISTS (SELECT ...) — 哨兵列名区分; NOT EXISTS 由 parse_not_expr 包 Pred::Not
    if matches!(p.peek(), Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("EXISTS")) {
        p.next()?;
        let stmt = parse_paren_subselect(p)?;
        return Ok(Pred::Leaf(Cond {
            col: EXISTS_SENTINEL_COL.to_string(),
            op: CmpOp::Eq,
            val: SqlValue::Subquery(stmt),
            set: vec![],
            is_null_check: false,
        }));
    }
    if p.peek() == Some(&Tok::LParen) {
        p.enter_rec()?; // ⭐ 审计新 P1-10: 括号嵌套递归防爆栈
        p.next()?;
        let inner = parse_or_expr(p)?;
        p.expect(&Tok::RParen, ")")?;
        p.leave_rec();
        Ok(inner)
    } else {
        parse_where_atom(p)
    }
}
