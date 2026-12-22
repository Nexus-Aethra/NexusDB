//! JOIN and derived-table statement dispatch.

use super::super::sql_join::*;
use super::super::sql_util::{collect_pred_subq, stmt_where_conds};
use super::super::*;
use crate::protocol::sql::{JoinClause, SelectItem, TableRef};

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_select_join(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    from: TableRef,
    from_inner: Option<Box<SqlStmt>>,
    joins: Vec<JoinClause>,
    items: Vec<JoinItem>,
    conds: Pred<JoinCond>,
    order: Vec<(QualCol, bool)>,
    limit: Option<u32>,
    offset: Option<u32>,
) {
    // ⭐ F75: 首表为派生表 → 先物化内层 (同 seq 完成点拦截), 完后 finish_derived 建 JOIN
    if let Some(inner) = from_inner {
        if !matches!(*inner, SqlStmt::Select { .. }) {
            conn.resp_complete(
                seq,
                sql_err_bytes(
                    conn.proto,
                    "derived-table inner must be a simple SELECT (v1)",
                ),
            );
            return;
        }
        if let Some(p) = stmt_where_conds(&inner) {
            let mut nested = Vec::new();
            collect_pred_subq(p, &mut nested);
            if !nested.is_empty() {
                conn.resp_complete(
                    seq,
                    sql_err_bytes(
                        conn.proto,
                        "subquery inside derived table not supported (v1)",
                    ),
                );
                return;
            }
        }
        let join_stmt = SqlStmt::SelectJoin {
            from,
            from_inner: None,
            joins,
            items,
            conds,
            order,
            limit,
            offset,
            limit_param: None,
            offset_param: None,
        };
        conn.sql_derived.insert(
            seq,
            DerivedCtx::JoinFrom {
                db: db.clone(),
                join_stmt,
            },
        );
        sql_dispatch_stmt(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            default_db,
            db_view,
            shard_inboxes,
            num_shards,
            *inner,
        );
        return;
    }
    // 构建 tables 列表 (from + 各 join.table); schema 命中缓存则填
    let mut tables: Vec<JoinTable> = Vec::with_capacity(joins.len() + 1);
    for tr in std::iter::once(&from).chain(joins.iter().map(|j| &j.table)) {
        let schema = conn
            .sql_cache
            .borrow()
            .schemas
            .get(&(db.to_string(), tr.table.clone()))
            .cloned();
        tables.push(JoinTable {
            table: std::sync::Arc::from(tr.table.as_str()),
            alias: tr.alias.clone(),
            schema,
            proj: Vec::new(),
            rows: Vec::new(),
            prefilled: false,
        });
    }
    let ctx = SqlJoinCtx {
        db: db.clone(),
        tables,
        joins,
        items,
        conds,
        order,
        limit,
        offset,
        phase: JoinPhase::Gather(0),
        remaining: 0,
        swapped: false,
        gather_order: Vec::new(),
        est_phase: 0,
        est_rows: [0, 0],
        join_distinct: Vec::new(),
        join_ranges: Vec::new(),
    };
    conn.sql_join.insert(seq, ctx);
    sql_join_kickoff(conn, conn_id, seq, worker_id, shard_inboxes, num_shards);
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_select_derived(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    inner: Box<SqlStmt>,
    alias: String,
    items: Vec<SelectItem>,
    conds: Pred<Cond>,
    order: Vec<(String, bool)>,
    limit: Option<u32>,
    offset: Option<u32>,
) {
    // v1: 内层仅单表 SELECT (非 JOIN/系统表) — 否则绕过完成点拦截
    if !matches!(*inner, SqlStmt::Select { .. }) {
        conn.resp_complete(
            seq,
            sql_err_bytes(
                conn.proto,
                "derived-table inner must be a simple SELECT (v1)",
            ),
        );
        return;
    }
    // v1: 内层不得再带 WHERE 子查询 (双层编排留后)
    if let Some(p) = stmt_where_conds(&inner) {
        let mut nested = Vec::new();
        collect_pred_subq(p, &mut nested);
        if !nested.is_empty() {
            conn.resp_complete(
                seq,
                sql_err_bytes(
                    conn.proto,
                    "subquery inside derived table not supported (v1)",
                ),
            );
            return;
        }
    }
    conn.sql_derived.insert(
        seq,
        DerivedCtx::Standalone {
            alias,
            items,
            conds,
            order,
            limit,
            offset,
        },
    );
    sql_dispatch_stmt(
        conn,
        conn_id,
        seq,
        worker_id,
        db,
        default_db,
        db_view,
        shard_inboxes,
        num_shards,
        *inner,
    );
}
