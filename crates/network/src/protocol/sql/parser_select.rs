// SELECT 查询解析入口（按职责拆分子模块并保持 re-export）。
mod join;
mod parse;
mod tail;

pub(crate) use join::*;
pub(crate) use parse::*;
pub(crate) use tail::*;
