// ⭐ F67/F68 (JOIN): 两表/多表 hash join 编排 — 从 sql_dispatch.rs 拆出 (解耦 2026-08).
// 职责: JOIN 的 schema 拉取 → 统计估算 → gather → hash join 计算 → 输出.
// 依赖: 通过 `use super::*` 访问 ConnState / SqlJoinCtx / BatchOp 等 worker 级定义.

mod exec;
mod hints;
mod keys;
mod orchestrate;
mod plan;
#[cfg(test)]
mod tests;

pub(crate) use exec::sql_join_drive;
pub(crate) use orchestrate::sql_join_kickoff;

/// ⭐ 审计 P2 (2026-10-17): JOIN 结果/中间积超护栏的统一错误消息.
pub(super) const JOIN_OVER_CAP_MSG: &str = "JOIN result too large (row cap exceeded)";
