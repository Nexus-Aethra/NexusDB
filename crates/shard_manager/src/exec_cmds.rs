// ⭐ 解耦 2026-08: shard 命令执行 (从 manager.rs 拆出).
// 职责: 各存储命令的 RMW/扫描/事务应用 (exec_incr/exec_append/exec_task_op 等),
// 操作 StorageEngine, 与 ShardManager 状态解耦.
// 子模块按命令职责拆分, 根模块只做 re-export.

mod collections;
mod scans;
mod schema_rows;
mod string_ops;
mod task_hash;
mod task_kv;
mod task_list;
mod task_op;
mod task_rows;
mod task_set;
mod task_stats;
mod task_unique;
mod task_zset;

pub(crate) use collections::*;
pub(crate) use scans::*;
pub(crate) use schema_rows::*;
pub(crate) use string_ops::*;
pub(crate) use task_op::exec_task_op;
