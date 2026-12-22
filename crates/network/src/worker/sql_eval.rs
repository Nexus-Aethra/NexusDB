//! SQL 值评估/比较/行构建/协议字节 — 完成点过滤与渲染.
//! 从 worker/mod.rs 拆分 (2026-08); 按职责拆分为子模块.

mod encode;
mod predicate;
mod rows;

pub(crate) use encode::*;
pub(crate) use predicate::*;
pub(crate) use rows::*;
