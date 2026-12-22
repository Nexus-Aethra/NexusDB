//! ⭐ X1 (SQL 落地): 手写 tokenizer + tree-walking parser — 纯函数, 零依赖.
//! 从 sql.rs 拆分 (2026-08). AST 类型见 ast.rs.
//! 2026-12: 进一步按职责拆分为 tokenizer/reader/splitter/prepared/bind/insert/scalar.

mod bind;
mod insert;
mod prepared;
mod reader;
mod scalar;
mod splitter;
mod tokenizer;

pub use bind::bind_params;
pub use prepared::{parse, parse_prepared};
pub(crate) use reader::P;
pub(crate) use scalar::parse_scalar_expr;
pub use splitter::split_sql_statements;
pub(crate) use tokenizer::Tok;
