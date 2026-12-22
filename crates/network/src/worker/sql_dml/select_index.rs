// SELECT 计划路径 handler：index。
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
    iid: u32,
    lo: Option<ColValue>,
    hi: Option<ColValue>,
    limit_push: bool,
    eq_enc: Option<Vec<u8>>,
) {
    // ⭐ O1: 覆盖判定 — 投影∪条件∪排序列 ⊆ {索引列, pk 列} → 免回表
    let (idx_col, idx_single_col) = schema
        .indexes
        .iter()
        .find(|i| i.iid == iid)
        .map(|i| (i.col, i.cols.len() == 1))
        .expect("plan 产出的 iid 必在 schema");
    // ⭐ M2b: 排序消排 — ORDER BY 单列 ASC 且 == 索引列 → 索引序
    // (val,pk 升序) 即排序序, worker 端免 sql_order_cmp 全量排序.
    let sorted = !count && order_cols.len() == 1 && !order_cols[0].1 && order_cols[0].0 == idx_col;
    // limit 下推: 仅当条件可被闭界完全表达 (零残余过滤, 下推行必命中)
    // 且 (无排序 或 排序已消排); 下推额含 offset.
    let shard_limit = if limit_push && !count && (order_cols.is_empty() || sorted) {
        limit.map(|l| l + offset).unwrap_or(0)
    } else {
        0
    };
    let pk_col = schema.pk_col;
    let in_cover = |c: u16| c == idx_col || c == pk_col;
    // ⭐ 审计 P2 (2026-10-17): 事务内禁用覆盖索引 (同上: 无 row 字节)
    // ⭐ P2-1: 复合索引禁覆盖 — shard 端免回表路径 (with_rows=false)
    // 用 decode_index_val 解索引值段, 复合段 (IVAL_COMPOSITE) 解不出
    // → 条目被丢 → 行静默丢失.
    let cover = (count || proj.iter().all(|&c| in_cover(c)))
        && conn.txn.is_none()
        && idx_single_col
        && order_cols.iter().all(|&(c, _)| in_cover(c))
        && conds
            .leaves()
            .iter()
            .all(|c| schema.col_by_name(&c.col).is_some_and(in_cover));
    // ⭐ W2 → ORM-B2: 等值查询 + created_here 表 → 进程级路由缓存
    // 候选剪枝 (Arc 克隆锁外读 bloom; 无 entry / 范围查询 → 广播)
    let candidates: Vec<usize> = {
        use std::sync::atomic::Ordering::Relaxed;
        let sh = &conn.sql_shared;
        let entry = eq_enc.as_ref().and_then(|_| {
            sh.routes
                .read()
                .unwrap()
                .get(&(db.to_string(), table.clone(), iid))
                .cloned()
        });
        match (eq_enc.as_ref(), entry) {
            (Some(enc), Some(blooms)) => {
                let c: Vec<usize> = (0..num_shards)
                    .filter(|&s| blooms[s].may_contain(enc))
                    .collect();
                if c.is_empty() {
                    sh.route_bypassed.fetch_add(1, Relaxed);
                } else if c.len() < num_shards {
                    sh.route_pruned.fetch_add(1, Relaxed);
                }
                c
            }
            _ => (0..num_shards).collect(),
        }
    };
    if candidates.is_empty() {
        // 零任务短路: 值从未插入过 (bloom 无假阴性保证)
        let bin = conn.mysql_binary.remove(&seq);
        let bytes = if count {
            render_sql_count(conn.proto, bin, 0)
        } else {
            render_sql_rows(conn.proto, bin, &schema, &proj, &out_names, &[])
        };
        conn.resp_complete(seq, bytes);
        return;
    }
    conn.sql_select_agg.insert(
        seq,
        SqlSelectAgg {
            txn_read: txn_read_ctx(conn, db, &table),
            remaining: candidates.len(),
            error: None,
            rows: Vec::new(),
            schema: schema.clone(),
            conds,
            limit,
            proj,
            cover: cover.then_some((idx_col, pk_col)),
            // ⭐ O3: unique 索引等值 → 首个非空回包即回复
            // (⭐ S2: 排序/offset/count 与单行早停正交, 保持启用)
            unique_early: eq_enc.is_some()
                && schema.indexes.iter().any(|i| i.iid == iid && i.unique),
            done: false,
            dml: None,
            dml_target: None,
            order: order_cols,
            sorted,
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
    for sid in candidates {
        let op = BatchOp::IndexScan {
            db: db.clone(),
            table: table_arc.clone(),
            iid,
            lo: lo.clone(),
            hi: hi.clone(),
            limit: shard_limit,
            with_rows: !cover, // ⭐ O1: 覆盖 → shard 免回表
        };
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
    }
}
