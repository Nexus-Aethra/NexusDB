// ⭐ F66: 系统表查询 (information_schema / pg_catalog 虚拟表合成) — 从 sql_dispatch.rs
// 拆出 (解耦 2026-08). 职责: SysQuerySpec 规格 + CatalogDump 合成虚拟表 + 渲染.

mod catalog;
mod render;
mod spec;

pub(crate) use catalog::sysq_render_catalog;
#[allow(unused_imports)]
pub(crate) use render::{sysq_exists, sysq_finish, sysq_render_dblist, sysq_render_segment_stats};
#[allow(unused_imports)]
pub(crate) use spec::{SysQuerySpec, coltype_sql_name, sbytes};
