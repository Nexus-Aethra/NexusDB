//! SQL 语句分派 / 规划 / DML 执行.
//! 从 worker/mod.rs 拆分 (2026-08) — 核心 SQL 执行路径.
//! JOIN→sql_join.rs, UNIQUE→sql_unique.rs, 系统查询→sql_sysquery.rs.

use super::*;

mod ddl;
mod dispatch;
mod dml;
mod join;
mod local;
mod planner;
mod sysq;
mod txn;
use dispatch::sql_dispatch_stmt_inner;
pub(crate) use planner::{check_in_set_types, conds_to_scan_preds, sql_plan_select};
#[cfg(test)]
mod tests;

/// ⭐ 2026-10-17 (审计新 P1-9): 语句级 panic 隔离原语.
///
/// worker 是单线程事件循环: 任意一处 panic 会杀死线程, 拖死其上的**全部**
/// 连接 (等效全服 DoS). 在语句边界捕获: panic → 回 ERR 并断连该连接
/// (状态可能不完整, 不复用), 同 worker 的其他连接不受影响.
///
/// 这是防御性兜底 — sql_join.rs 等处的 unwrap 目前多被前置校验挡住, 但
/// 任何遗漏/未来改动触发的 panic 都不再具备全局杀伤力.
pub(crate) fn guard_stmt_panic<T>(f: impl FnOnce() -> T) -> Result<T, ()> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).map_err(|_| ())
}

#[allow(clippy::too_many_arguments)] // 既有豁免: 协议→SQL 交接需要连接/路由/分片等 distinct 资源
pub(crate) fn sql_dispatch_stmt(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    stmt: SqlStmt,
) {
    // ⭐ 审计新 P1-9: panic 隔离 — 见 guard_stmt_panic 文档.
    if guard_stmt_panic(|| {
        sql_dispatch_stmt_inner(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            default_db,
            db_view,
            shard_inboxes,
            num_shards,
            stmt,
        )
    })
    .is_err()
    {
        conn.resp_complete(
            seq,
            sql_err_bytes(conn.proto, "internal error: statement execution failed"),
        );
        // 状态可能不完整 — 断连该连接, 不复用.
        conn.close_after_flush = true;
    }
}
