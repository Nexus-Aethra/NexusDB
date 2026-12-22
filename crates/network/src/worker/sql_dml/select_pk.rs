// SELECT 计划路径 handler：pk。
use super::super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn handle(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    schema: std::sync::Arc<TableSchema>,
    table: String,
    conds: Pred<Cond>,
    count: bool,
    proj: Vec<u16>,
    out_names: Vec<Option<String>>,
    expr_proj: Vec<Option<BoundExpr>>,
    pk: Vec<u8>,
) {
    // ⭐ compat: 表达式投影 (JSONB) 不走点查单行路径 (v1 边界)
    if expr_proj.iter().any(|o| o.is_some()) {
        conn.resp_complete(
            seq,
            sql_err_bytes(
                conn.proto,
                "expression projections with point lookup are not supported (v1)",
            ),
        );
        return;
    }
    // ⭐ 事务 v1 (F61): RYOW — pk 点查命中本事务 write_set 时
    // 直接回缓冲内容 (INSERT 见新行 / DELETE 见空; UPDATE 直通
    // 读已提交版本 — v1 文档化)
    if let Some(txn) = conn.txn.as_ref() {
        let tkey = (db.to_string(), table.clone(), pk.clone());
        match resolve_ryow(txn, &tkey) {
            Some(RyowState::Resolved(state)) => {
                let bin = conn.mysql_binary.remove(&seq);
                let bytes = match state {
                    Some(values) if eval_pred(&schema, &values, &conds) => {
                        if count {
                            render_sql_count(conn.proto, bin, 1)
                        } else {
                            render_sql_rows(
                                conn.proto,
                                bin,
                                &schema,
                                &proj,
                                &out_names,
                                std::slice::from_ref(&values),
                            )
                        }
                    }
                    _ if count => render_sql_count(conn.proto, bin, 0),
                    _ => render_sql_rows(conn.proto, bin, &schema, &proj, &out_names, &[]),
                };
                conn.resp_complete(seq, bytes);
                return;
            }
            Some(RyowState::NeedBase(overlay)) => {
                let read_key = sql_read_key(conn, db, &table, &pk);
                conn.sql_row_ctx.insert(
                    seq,
                    SqlRowCtx {
                        schema,
                        conds,
                        proj,
                        count,
                        read_key,
                        ryow_overlay: overlay,
                        out_names: out_names.clone(),
                        row: None,
                        error: None,
                    },
                );
                let op = BatchOp::RowGet {
                    db: db.clone(),
                    table: std::sync::Arc::from(table.as_str()),
                    pk,
                };
                push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
                return;
            }
            None => {}
        }
    }
    let read_key = sql_read_key(conn, db, &table, &pk);
    conn.sql_row_ctx.insert(
        seq,
        SqlRowCtx {
            schema,
            conds,
            proj,
            count,
            read_key,
            ryow_overlay: Vec::new(),
            out_names,
            row: None,
            error: None,
        },
    );
    let op = BatchOp::RowGet {
        db: db.clone(),
        table: std::sync::Arc::from(table.as_str()),
        pk,
    };
    push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
}
