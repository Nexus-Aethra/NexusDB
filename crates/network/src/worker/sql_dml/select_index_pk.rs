// SELECT 计划路径 handler：index_pk。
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
    lo: Option<ColValue>,
    hi: Option<ColValue>,
    limit_push: bool,
) {
    // ⭐ PG 兼容 (范围查): 主键区间扫描 — 全 shard 广播 ScanFiltered
    // (index_hint { pk: true } 走主键 B+Tree 区间). 无覆盖/路由剪枝
    // (主键范围); 行经残余过滤 (preds 完整下推).
    let pk_col = schema.pk_col;
    // ⭐ 审计 P2 (2026-10-17): 事务内禁用覆盖索引 — 免回表路径
    // 只有 (索引值, pk), 没有 row 字节, OCC 读集无法登记指纹.
    let cover = (count
        || (proj.iter().all(|&c| c == pk_col) && order_cols.iter().all(|&(c, _)| c == pk_col)))
        && conn.txn.is_none()
        && conds
            .leaves()
            .iter()
            .all(|c| schema.col_by_name(&c.col).is_some_and(|i| i == pk_col));
    // 主键区间扫描天然按 pk 升序; 只有无 ORDER BY 或 ORDER BY pk ASC
    // 才能把 LIMIT 下推到 shard/early_cut, 否则必须先全量收集再排序.
    // (ORDER BY 非 pk / DESC 时提前截断会返回错误行集.)
    let pk_sorted =
        !count && order_cols.len() == 1 && !order_cols[0].1 && order_cols[0].0 == pk_col;
    // 与 FullScan 共用同一套安全下推规则: 仅纯 AND 合取可转
    // ScanPred; IS NULL/普通 NULL/Decimal/JSON/? 等跳过留 worker
    // 残余过滤. 只有全部条件都已完整下推时才允许 shard_limit 截断.
    let scan_preds = conds_to_scan_preds(&schema, &conds);
    let all_conds_pushed = conds
        .as_conjuncts()
        .is_some_and(|cs| scan_preds.len() == cs.len());
    let shard_limit =
        if limit_push && all_conds_pushed && !count && (order_cols.is_empty() || pk_sorted) {
            limit.map(|l| l + offset).unwrap_or(0)
        } else {
            0
        };
    // 投影: 覆盖时投影列; 否则全列 (worker 端再按 proj 取)
    // ⭐ 审计 P2 (2026-10-17): 事务内改用 ScanFilteredRows (回包带
    // pk + row 字节) 才能登记 OCC 读集; 此时清空 down_proj, 回包走
    // Rows 臂而非 ProjRows 臂.
    let txn_read = conn.txn.is_some();
    let down_proj: Vec<u16> = if cover {
        proj.clone()
    } else if txn_read {
        Vec::new()
    } else {
        (0..schema.columns.len() as u16).collect()
    };
    conn.sql_select_agg.insert(
        seq,
        SqlSelectAgg {
            txn_read: txn_read_ctx(conn, db, &table),
            remaining: num_shards,
            error: None,
            rows: Vec::new(),
            schema: schema.clone(),
            conds,
            limit,
            proj,
            cover: cover.then_some((pk_col, pk_col)),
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
            down_proj: down_proj.clone(),
            plain_rows: Vec::new(),
        },
    );
    let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
    for sid in 0..num_shards {
        // ⭐ 审计 P2 (2026-10-17): 事务内走 ScanFilteredRows
        // (返回 (索引值, pk, row 字节) — 读集登记需要; 见上).
        let op = if txn_read {
            BatchOp::ScanFilteredRows {
                db: db.clone(),
                table: table_arc.clone(),
                index_hint: Some(shard_manager::IndexHint {
                    iid: 0,
                    lo: lo.clone(),
                    hi: hi.clone(),
                    pk: true,
                }),
                limit: 0,
            }
        } else {
            BatchOp::ScanFiltered {
                db: db.clone(),
                table: table_arc.clone(),
                preds: scan_preds.clone(),
                proj: down_proj.clone(),
                index_hint: Some(shard_manager::IndexHint {
                    iid: 0,
                    lo: lo.clone(),
                    hi: hi.clone(),
                    pk: true,
                }),
                key_set_hint: None,
                limit: shard_limit,
            }
        };
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
    }
}
