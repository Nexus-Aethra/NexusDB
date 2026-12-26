//! ⭐ X1 (SQL 落地): 最小 SQL 子集解析器 — 纯函数, 手写 tokenizer, 零依赖.
//!
//! 拆分 (2026-08):
//! - AST 类型定义 → `sql_ast.rs`
//! - tokenizer + parser → `sql_parser.rs`
//! - 本文件作为公共 re-export 薄模块, 保持 `protocol::sql::*` 外部引用不变.
//!
//! **架构说明 (解析器 vs 优化器)**:
//! 当前是 tree-walking parser 直接产出 AST (`SqlStmt`), 无独立优化器层。
//! 访问路径选择 (pk 等值 → 索引界下推 → 全扫) 在 worker 端 `sql_plan_select` 完成,
//! 属执行期规划。后续如需独立优化器 (谓词下推/连接重排/常量折叠), 建议
//! 新增 `sql_planner.rs` 层, 在 parse 与执行之间做 AST → 物理计划转换。

mod ast;
pub(crate) mod convert;
mod optimizer;
pub(crate) mod parser;
mod parser_ddl;
mod parser_select;
mod parser_where;

pub use ast::*;
pub(crate) use convert::sql_to_col;
pub use optimizer::{
    OrEqInLeaf, as_disjuncts, is_always_false, is_always_true, negate_cond, normalize_pred,
    normalize_pred_cond, or_eq_to_in,
};
pub use parser::{bind_params, parse, parse_prepared, split_sql_statements};

#[cfg(test)]
mod tests_exec;
#[cfg(test)]
mod tests_parse;
