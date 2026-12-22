// SELECT 语句执行入口：投影解析 + 计划路径分派。
use super::super::*;
use super::{bound_base_col, select_index, select_index_pk, select_pk, select_scan, select_union};

#[allow(clippy::too_many_arguments)]
pub(super) fn run(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    schema: std::sync::Arc<TableSchema>,
    table: String,
    items: Vec<sql::SelectItem>,
    mut conds: Pred<Cond>,
    limit: Option<u32>,
    order: Vec<(String, bool)>,
    offset: Option<u32>,
    group_by: Vec<String>,
    having: Pred<Cond>,
) {
    // ⭐ 优化器 M1 (2026-08): 谓词归一 (NOT 下推/恒真恒假短路) 后再规划
    let (ncond, cond_false) = sql::normalize_pred_cond(&conds);
    conds = ncond;
    // ⭐ 2026-10-17 (审计 P2): 恒假谓词短路**移到投影解析之后** —
    // 旧实现在此处硬编码单列 ("", I64) 返回空结果:
    // `SELECT a, b FROM t WHERE 1=0` 会返回 1 列空名列的结果集,
    // 列数/列名与真实投影不符, 破坏客户端结果集契约.
    // cond_false 标记保留到投影解析后使用 (见下方 short-circuit).
    // ⭐ G1/G2 (F63): 投影分型 — 纯列 / COUNT(*) 特例 (旧路径) /
    // 广义聚合 (分桶完成点)
    let has_agg = items
        .iter()
        .any(|i| matches!(i, sql::SelectItem::Agg { .. }));
    let count = has_agg
        && items.len() == 1
        && group_by.is_empty()
        && having.is_true()
        && order.is_empty()
        && matches!(
            items[0],
            sql::SelectItem::Agg {
                func: sql::AggFn::Count,
                arg: None,
                ..
            }
        );
    if (has_agg || !group_by.is_empty()) && !count {
        sql_run_agg_select(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            table,
            items,
            conds,
            group_by,
            having,
            order,
            limit,
            offset,
        );
        return;
    }
    // ⭐ O1 + compat: 投影项解析 — 同步构建 (proj 列号, 输出名, 表达式投影).
    // Col → 直出列; Expr (JSONB j->'a') → base 列号进 proj + 绑定表达式
    // (渲染时逐行求值); 空 items (SELECT *) → 全列. 列序 = items 序.
    let mut proj: Vec<u16> = Vec::new();
    let mut out_names: Vec<Option<String>> = Vec::new();
    let mut expr_proj: Vec<Option<BoundExpr>> = Vec::new();
    let mut proj_err: Option<String> = None;
    for it in &items {
        match it {
            sql::SelectItem::Col { name, alias } => {
                match schema.col_by_name(name) {
                    Some(i) => proj.push(i),
                    None => {
                        proj_err = Some(format!("unknown column '{name}'"));
                        break;
                    }
                }
                out_names.push(alias.clone());
                expr_proj.push(None);
            }
            sql::SelectItem::Expr { expr, alias } => {
                let bound = match bind_scalar_expr(&schema, expr) {
                    Ok((b, _)) => b,
                    Err(e) => {
                        proj_err = Some(e);
                        break;
                    }
                };
                proj.push(bound_base_col(&bound));
                out_names.push(alias.clone());
                expr_proj.push(Some(bound));
            }
            // ⭐ G1: COUNT(*) 特例 (items 仅 Agg → proj 空走全列);
            // ScalarFn 纯常量走 ScalarSelect, 与列混合时忽略 (v1 边界)
            _ => {}
        }
    }
    if let Some(msg) = proj_err {
        conn.resp_complete(seq, sql_err_bytes(conn.proto, &msg));
        return;
    }
    if proj.is_empty() {
        // ⭐ compat: SELECT * — 排除隐藏 __rowid (自动主键表)
        proj = visible_cols(&schema);
    }
    // ⭐ S2: ORDER BY 列名 → 列号
    let mut order_cols: Vec<(u16, bool)> = Vec::with_capacity(order.len());
    for (name, desc) in &order {
        match schema.col_by_name(name) {
            Some(i) => order_cols.push((i, *desc)),
            None => {
                conn.resp_complete(
                    seq,
                    sql_err_bytes_e(
                        conn.proto,
                        &SqlError::new(
                            SqlErrorCode::UnknownColumn,
                            format!("unknown column '{name}'"),
                        ),
                    ),
                );
                return;
            }
        }
    }
    // ⭐ 2026-10-17 (审计 P2): 恒假谓词 → 空结果, 但列定义必须是
    // **真实投影** (proj/out_names 已解析), 而非硬编码单列.
    if cond_false {
        let bin = conn.mysql_binary.remove(&seq);
        if count {
            conn.resp_complete(seq, render_sql_count(conn.proto, bin, 0));
        } else {
            conn.resp_complete(
                seq,
                render_sql_rows(conn.proto, bin, &schema, &proj, &out_names, &[]),
            );
        }
        return;
    }
    let offset = offset.unwrap_or(0);
    match sql_plan_select(&schema, &conds) {
        Err(e) => conn.resp_complete(seq, sql_err_bytes(conn.proto, &e)),
        Ok(SqlPlan::PkGet { pk }) => select_pk::handle(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            table,
            conds,
            count,
            proj,
            out_names,
            expr_proj,
            pk,
        ),
        Ok(SqlPlan::IndexUnion { branches }) => select_union::handle(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            table,
            conds,
            limit,
            count,
            offset,
            proj,
            out_names,
            expr_proj,
            order_cols,
            branches,
        ),
        Ok(SqlPlan::FullScan) => select_scan::handle(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            table,
            conds,
            limit,
            count,
            offset,
            proj,
            out_names,
            expr_proj,
            order_cols,
        ),
        Ok(SqlPlan::Index {
            iid: _,
            lo,
            hi,
            limit_push,
            eq_enc: _,
            pk: true,
        }) => select_index_pk::handle(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            table,
            conds,
            limit,
            count,
            offset,
            proj,
            out_names,
            expr_proj,
            order_cols,
            lo,
            hi,
            limit_push,
        ),
        Ok(SqlPlan::Index {
            iid,
            lo,
            hi,
            limit_push,
            eq_enc,
            pk: false,
        }) => select_index::handle(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            table,
            conds,
            limit,
            count,
            offset,
            proj,
            out_names,
            expr_proj,
            order_cols,
            iid,
            lo,
            hi,
            limit_push,
            eq_enc,
        ),
    }
}
