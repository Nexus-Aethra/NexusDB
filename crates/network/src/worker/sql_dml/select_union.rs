// SELECT 计划路径 handler：union。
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
    limit: Option<u32>,
    count: bool,
    offset: u32,
    proj: Vec<u16>,
    out_names: Vec<Option<String>>,
    expr_proj: Vec<Option<BoundExpr>>,
    order_cols: Vec<(u16, bool)>,
    branches: Vec<(u16, Option<ColValue>, Option<ColValue>)>,
) {
    // 每个分支广播 IndexScan; remaining = 分支数 × shard 数
    let rem = branches.len() * num_shards;
    conn.sql_select_agg.insert(
        seq,
        SqlSelectAgg {
            txn_read: txn_read_ctx(conn, db, &table),
            remaining: rem,
            error: None,
            rows: Vec::new(),
            schema: schema.clone(),
            conds: conds.clone(),
            limit,
            proj,
            cover: None,
            unique_early: false,
            done: false,
            dml: None,
            dml_target: None,
            order: order_cols,
            // 并集无序 (跨分支跨 shard) → 不能消排, worker 端照常排序
            sorted: false,
            offset,
            count,
            agg_spec: None,
            out_names,
            expr_proj,
            down_proj: Vec::new(),
            plain_rows: Vec::new(),
        },
    );
    let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
    for (ipos, lo, hi) in branches {
        let idx = &schema.indexes[ipos as usize];
        for sid in 0..num_shards {
            let op = BatchOp::IndexScan {
                db: db.clone(),
                table: table_arc.clone(),
                iid: idx.iid,
                lo: lo.clone(),
                hi: hi.clone(),
                limit: 0,
                with_rows: true,
            };
            push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
        }
    }
}
