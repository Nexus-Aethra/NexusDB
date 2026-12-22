// SELECT 计划路径 handler：scan。
use super::super::sql_dispatch::conds_to_scan_preds;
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
) {
    // ⭐ M2b: 排序消排 — TableScan 天然按 pk 升序返回 (BTree 遍历),
    // ORDER BY pk ASC 时免 worker 端全量排序 (sorted = 消排成功).
    let pk_sorted =
        !count && order_cols.len() == 1 && !order_cols[0].1 && order_cols[0].0 == schema.pk_col;
    // ⭐ P0-2: 投影下推 — 仅简单 SELECT (无排序/聚合/COUNT/DML/覆盖索引).
    // 下推列集 = SELECT 投影 ∪ WHERE 列 (去重保序); 真子集时启用,
    // shard 端 (ScanFiltered) 只回这些列, worker 端展开回全列过滤/渲染.
    let order_empty = order_cols.is_empty();
    let mut row_cols: Vec<u16> = Vec::new();
    if !count && order_empty {
        for &c in &proj {
            if !row_cols.contains(&c) {
                row_cols.push(c);
            }
        }
        for l in conds.leaves() {
            if let Some(ci) = schema.col_by_name(&l.col)
                && !row_cols.contains(&ci)
            {
                row_cols.push(ci);
            }
        }
        // ⭐ P0-2: pk 列始终下推 — worker 端需按 pk 排序保持与 TableScan
        // 全局 (val,pk) 序一致 (无 ORDER 默认 pk 序; LIMIT 无 ORDER = pk 序前 N).
        if !row_cols.contains(&schema.pk_col) {
            row_cols.push(schema.pk_col);
        }
    }
    // ⭐ 审计 P2 (2026-10-17): 事务内禁用下推 — 下推行只回
    // 投影列值 (无 pk / row 字节), OCC 读集无从登记. 事务内走完整
    // Rows 路径 (正确性优先于省带宽).
    // ⭐ 性能 (2026-12): 谓词下推与投影子集解耦 — 全列投影
    // (SELECT * WHERE 非索引列谓词) 也走 ScanFiltered 下推谓词;
    // worker 端 down_proj 展开/全列直通后仍做全条件残余过滤,
    // DECIMAL/IS NULL/JSON 等不可下推谓词由 worker 兜底.
    let downable = !count && order_empty && conn.txn.is_none();
    // 下推 preds: 仅纯 AND 合取可转 ScanPred (值转换失败跳过该谓词)
    let down_preds = if downable {
        conds_to_scan_preds(&schema, &conds)
    } else {
        Vec::new()
    };
    // limit 下推: 无条件 (零残余过滤, shard 端取行即命中)
    // 且 (无排序 或 排序已按 pk 消排); 下推额含 offset.
    // (投影下推路径 downable 时 order 必空, 条件退化为 is_true)
    let shard_limit = if conds.is_true() && !count && (order_cols.is_empty() || pk_sorted) {
        limit.map(|l| l + offset).unwrap_or(0)
    } else {
        0
    };
    conn.sql_select_agg.insert(
        seq,
        SqlSelectAgg {
            txn_read: txn_read_ctx(conn, db, &table),
            remaining: num_shards,
            error: None,
            rows: Vec::new(),
            schema,
            conds,
            limit,
            proj,
            cover: None,
            unique_early: false,
            done: false,
            dml: None,
            dml_target: None,
            order: order_cols,
            sorted: pk_sorted,
            offset,
            count,
            agg_spec: None,
            out_names,
            expr_proj,
            down_proj: if downable {
                row_cols.clone()
            } else {
                Vec::new()
            },
            plain_rows: Vec::new(),
        },
    );
    let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
    for sid in 0..num_shards {
        let op = if downable {
            BatchOp::ScanFiltered {
                db: db.clone(),
                table: table_arc.clone(),
                preds: down_preds.clone(),
                proj: row_cols.clone(),
                index_hint: None,
                key_set_hint: None,
                limit: shard_limit,
            }
        } else {
            BatchOp::TableScan {
                db: db.clone(),
                table: table_arc.clone(),
                limit: shard_limit,
            }
        };
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
    }
}
