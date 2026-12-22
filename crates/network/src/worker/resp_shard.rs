//! shard 回包处理主函数 (拆自 resp_dispatch.rs).
//!
//! `handle_resp_shard_result`: shard 回包 → HTTP/SQL 状态机推进 / 聚合器渲染 /
//! 级联 / 重排缓冲 resp_complete.
//! 2026-12: 按处理阶段拆分为 resp_shard/* 子模块.

use super::*;

mod final_reply;
mod pending_schema;
mod protocol_hooks;
mod resp_agg;
mod row_ctx;
mod select_agg;
mod sql_reply;
mod sql_state_agg;
mod vector_reply;

// Shard replies retain their routing context explicitly to preserve worker isolation.
/// ⭐ S1: 两阶段 DML 的 phase2 — 逐 pk 按路由下发 (DELETE/UPDATE).
/// 从事务截断到 DmlAgg 注册+广播的完整后半程. 从 Fire::Dml 处理体抽出,
/// 供 FK RESTRICT 预检通过后复用 (fk_restr_on_reply → 续跑).
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_dml_phase2(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    pks: Vec<Vec<u8>>,
    action: SqlDmlAction,
    target: (std::sync::Arc<str>, String),
) {
    // ⭐ PG 兼容 (FMT_VER 8): 记录被删 pk — 主 DELETE 或级联 DELETE
    // 的 phase1 完成即存 (DmlAgg 完成时触发/推进级联); 仅 Delete 需要.
    if matches!(action, SqlDmlAction::Delete) {
        conn.cascade_pending
            .insert(seq, (target.0.clone(), target.1.clone(), pks.clone()));
    }
    // ⭐ 事务 v1 (F61): 两阶段 DML 的 phase2 在事务中截流
    // (phase1 读的是已提交态 — v1 文档化语义)
    if conn.txn.is_some() {
        let n = pks.len() as u64;
        for pk in pks {
            let op = sql_dml_op(&target.0, &target.1, pk, &action);
            if let Err(e) = txn_buffer_op(conn, op) {
                if is_cascade_seq(seq) {
                    if let Some(job) = conn.cascade_jobs.remove(&seq) {
                        cascade_job_done(
                            conn,
                            conn_id,
                            seq,
                            worker_id,
                            default_db,
                            db_view,
                            shard_inboxes,
                            num_shards,
                            0,
                            Some(e),
                            &job,
                        );
                    }
                } else {
                    conn.resp_complete(seq, sql_err_bytes(conn.proto, &e));
                }
                return;
            }
        }
        if is_cascade_seq(seq) {
            if let Some(job) = conn.cascade_jobs.remove(&seq) {
                cascade_job_done(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    n,
                    None,
                    &job,
                );
            }
        } else {
            conn.resp_complete(seq, sql_ok_bytes(conn.proto, n));
        }
        return;
    }
    // phase2: 逐 pk 按路由下发 (调用方保证 phase1 已全量回齐 —
    // Fire::Dml 仅在 drained 后 fire; fk_restr 延迟点也在其之后,
    // 故同 seq 注册 dml_agg 无双聚合并存)
    if pks.is_empty() {
        // ⭐ FK 级联: 级联 job 无匹配引用行 → 推进 (无更深递归)
        if is_cascade_seq(seq) {
            if let Some(job) = conn.cascade_jobs.remove(&seq) {
                cascade_job_done(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    0,
                    None,
                    &job,
                );
            }
        } else {
            conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
        }
    } else {
        conn.sql_dml_agg.insert(
            seq,
            SqlDmlAgg {
                remaining: pks.len(),
                affected: 0,
                error: None,
                drop_key: None,
            },
        );
        for pk in pks {
            let op = sql_dml_op(&target.0, &target.1, pk, &action);
            let sid = hash_route_op(&op, num_shards);
            push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
        }
    }
}

// Shard replies retain their routing context explicitly to preserve worker isolation.
#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_resp_shard_result(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    group: u32,
    result: &BatchResult,
    worker_id: u32,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) {
    if pending_schema::handle(
        conn,
        conn_id,
        seq,
        result,
        worker_id,
        shard_inboxes,
        num_shards,
    ) {
        return;
    }
    if protocol_hooks::handle(
        conn,
        conn_id,
        seq,
        group,
        result,
        worker_id,
        shard_inboxes,
        num_shards,
    ) {
        return;
    }
    if row_ctx::handle(
        conn,
        conn_id,
        seq,
        result,
        worker_id,
        default_db,
        db_view,
        shard_inboxes,
        num_shards,
    ) {
        return;
    }
    if select_agg::handle(
        conn,
        conn_id,
        seq,
        result,
        worker_id,
        default_db,
        db_view,
        shard_inboxes,
        num_shards,
    ) {
        return;
    }
    if sql_state_agg::handle(
        conn,
        conn_id,
        seq,
        group,
        result,
        worker_id,
        default_db,
        db_view,
        shard_inboxes,
        num_shards,
    ) {
        return;
    }
    if resp_agg::handle(
        conn,
        conn_id,
        seq,
        group,
        result,
        worker_id,
        shard_inboxes,
        num_shards,
    ) {
        return;
    }
    let bytes = final_reply::render(conn, seq, result);
    conn.resp_complete(seq, bytes);
}
