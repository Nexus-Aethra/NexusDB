// WHERE 子查询/派生表子模块.
use super::super::ast::*;
use super::super::parser::{P, Tok};
use super::super::parser_select::{
    is_join_ahead, parse_join_from, parse_opt_alias, parse_select, parse_select_tail,
};
use super::clauses::parse_where;

pub(crate) fn parse_paren_subselect(p: &mut P) -> Result<Box<SqlStmt>, String> {
    p.expect(&Tok::LParen, "(")?;
    p.enter_subq()?; // ⭐ 审计新 P1-10: 子查询嵌套递归防爆栈 (独立更严上限)
    let inner = parse_select(p, false)?;
    p.expect(&Tok::RParen, ")")?;
    p.leave_subq();
    Ok(Box::new(inner))
}

/// ⭐ F72: 派生表叶子含子查询判定 (外层 WHERE 不允许嵌套子查询).
pub(crate) fn cond_has_subquery(c: &Cond) -> bool {
    matches!(c.val, SqlValue::Subquery(_))
        || c.set.iter().any(|v| matches!(v, SqlValue::Subquery(_)))
        || c.col == EXISTS_SENTINEL_COL
}

pub(crate) fn pred_has_subquery(pred: &Pred<Cond>) -> bool {
    pred.leaves().iter().any(|c| cond_has_subquery(c))
}

/// ⭐ F72: FROM 派生表 `(SELECT ...) [AS] alias [WHERE ...] [ORDER/LIMIT/OFFSET]`.
/// 外层投影 items 已在 FROM 前解完 (传入). v1: 无聚合投影; 无别名报错;
/// 外层 WHERE 不得含子查询 (双层编排留后).
pub(crate) fn parse_derived(
    p: &mut P,
    items: Vec<SelectItem>,
    top: bool,
) -> Result<SqlStmt, String> {
    let inner = parse_paren_subselect(p)?;
    let alias = parse_opt_alias(p)
        .ok_or_else(|| "every derived table must have its own alias".to_string())?;
    // ⭐ F75: 派生表参与 JOIN — 别名后接 JOIN 子句 → 走 JOIN 主体 (from=派生表)
    if is_join_ahead(p) {
        let from = TableRef {
            table: alias.clone(),
            alias,
        };
        return parse_join_from(p, items, from, Some(inner));
    }
    if items.iter().any(|i| matches!(i, SelectItem::Agg { .. })) {
        // v1 特判: 唯一投影项为 COUNT(*) 允许 (行数统计); 其余聚合拒
        let lone_count = items.len() == 1
            && matches!(
                &items[0],
                SelectItem::Agg {
                    func: AggFn::Count,
                    arg: None,
                    ..
                }
            );
        if !lone_count {
            return Err(
                "aggregate on derived table is not supported (v1, except lone COUNT(*))".into(),
            );
        }
    }
    let conds = parse_where(p)?;
    if pred_has_subquery(&conds) {
        return Err("subquery in derived-table outer WHERE is not supported (v1)".into());
    }
    let (order, limit, offset, limit_param, offset_param) = parse_select_tail(p)?;
    p.done_if(top)?;
    Ok(SqlStmt::SelectDerived {
        inner,
        alias,
        items,
        conds,
        order,
        limit,
        offset,
        limit_param,
        offset_param,
    })
}
