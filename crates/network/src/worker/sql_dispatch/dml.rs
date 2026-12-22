//! Table DML/describe dispatch with schema cache lookup.

use super::super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_table_stmt(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    table: String,
    stmt: SqlStmt,
) {
    // ⭐ F71: WHERE 子查询 — 先顺序跑内层折叠, 完后重跑外层 (仅 Select/Delete/Update)
    if matches!(
        stmt,
        SqlStmt::Select { .. } | SqlStmt::Delete { .. } | SqlStmt::Update { .. }
    ) && sql_subq_start(
        conn,
        conn_id,
        seq,
        worker_id,
        db,
        default_db,
        db_view,
        shard_inboxes,
        num_shards,
        &stmt,
    ) {
        return;
    }
    let key = (db.to_string(), table.clone());
    // ⭐ W1: worker 级共享缓存 (borrow 局部化: 取 Arc 即还)
    let cached = conn.sql_cache.borrow().schemas.get(&key).cloned();
    if let Some(schema) = cached {
        sql_run_dml(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            stmt,
        );
    } else {
        // schema miss: 挂起语句, 先拉 schema (GetSchemaOp 定向单 shard)
        let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
        let table_name = table.clone();
        conn.sql_pending.insert(
            seq,
            PendingSql {
                stmt,
                db: db.clone(),
                table: table_name,
            },
        );
        let op = BatchOp::GetSchemaOp {
            db: db.clone(),
            table: table_arc,
        };
        push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
    }
}
