// ⭐ 解耦 2026-08: DDL 解析辅助函数 (从 parser.rs 拆出).
// 职责: CREATE TABLE 的列清单/类型/默认值/外键动作解析.
// 拆分 (2026-12): helpers / create / create_table / create_table_tail / col_type / drop_alter.

mod col_type;
mod create;
mod create_table;
mod create_table_tail;
mod drop_alter;
mod helpers;

#[allow(unused_imports)]
pub(crate) use col_type::parse_col_type;
pub(crate) use create::parse_create;
pub(crate) use drop_alter::{parse_alter, parse_drop};
#[allow(unused_imports)]
pub(crate) use helpers::{FkDefRaw, parse_col_default, parse_fk_action, read_col_list};
