// ⭐ 解耦 2026-08: WHERE 条件/表达式解析 (从 parser.rs 拆出).
// 职责: WHERE 谓词树 (AND/OR/NOT/比较/IN) + 表达式 atom 求值 + 常量折叠.

mod atom;
mod clauses;
mod const_fold;
mod dml;
mod subquery;

#[allow(unused_imports)]
pub(crate) use atom::parse_where_atom;
#[allow(unused_imports)]
pub(crate) use clauses::{
    parse_and_expr, parse_not_expr, parse_or_expr, parse_primary, parse_where,
};
#[allow(unused_imports)]
pub(crate) use const_fold::{const_cmp, eval_const_bin, fold_cond_arith};
#[allow(unused_imports)]
pub(crate) use dml::{parse_delete, parse_update, parse_update_set_value};
#[allow(unused_imports)]
pub(crate) use subquery::{
    cond_has_subquery, parse_derived, parse_paren_subselect, pred_has_subquery,
};
