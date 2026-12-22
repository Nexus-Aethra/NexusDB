// ⭐ 解耦 2026-08: DML 执行 (INSERT/UPDATE/DELETE 分布式执行) — 从 sql_dispatch.rs 拆出.
use super::sql_dispatch::check_in_set_types;
use super::*;

mod alter;
mod insert;
mod misc;
mod mutation;
mod select;
mod select_index;
mod select_index_pk;
mod select_pk;
mod select_scan;
mod select_union;

/// ⭐ F76: 剥列名的表名限定前缀 (`表.列`/`别名.列` → `列`); 仅当前缀匹配时.
pub(crate) fn strip_col_qual(col: &mut String, table: &str) {
    if let Some((q, c)) = col.split_once('.')
        && q.eq_ignore_ascii_case(table)
    {
        *col = c.to_string();
    }
}

pub(crate) fn strip_pred_qual(pred: &mut Pred<Cond>, table: &str) {
    match pred {
        Pred::Leaf(c) => strip_col_qual(&mut c.col, table),
        Pred::And(v) | Pred::Or(v) => v.iter_mut().for_each(|p| strip_pred_qual(p, table)),
        Pred::Not(b) => strip_pred_qual(b, table),
    }
}

/// ⭐ PG 兼容 (UPDATE SET 表达式): SQL ScalarExpr → storage RowExpr
/// (绑定列名→列号). 未知列/JSONB 取字段 → Err.
pub(crate) fn sql_update_expr_to_row(
    schema: &TableSchema,
    e: &sql::ScalarExpr,
) -> Result<storage::row::RowExpr, String> {
    use storage::row::{RowArith, RowExpr};
    Ok(match e {
        sql::ScalarExpr::Col(name) => {
            let i = schema
                .col_by_name(name)
                .ok_or_else(|| format!("unknown column '{name}'"))?;
            RowExpr::Col(i)
        }
        sql::ScalarExpr::Lit(v) => {
            let cv = match v {
                sql::SqlValue::Int(x) => ColValue::I64(*x),
                sql::SqlValue::Float(x) => ColValue::F64(*x),
                sql::SqlValue::Str(b) => ColValue::Bytes(b.clone()),
                _ => ColValue::Null,
            };
            RowExpr::Lit(cv)
        }
        sql::ScalarExpr::Not(inner) => {
            RowExpr::Not(Box::new(sql_update_expr_to_row(schema, inner)?))
        }
        sql::ScalarExpr::Bin { op, l, r } => {
            let lo = sql_update_expr_to_row(schema, l)?;
            let ro = sql_update_expr_to_row(schema, r)?;
            RowExpr::Bin {
                op: match op {
                    sql::ArithOp::Add => RowArith::Add,
                    sql::ArithOp::Sub => RowArith::Sub,
                    sql::ArithOp::Mul => RowArith::Mul,
                    sql::ArithOp::Div => RowArith::Div,
                },
                l: Box::new(lo),
                r: Box::new(ro),
            }
        }
        sql::ScalarExpr::JsonGet { .. } => {
            return Err("JSONB field expression not supported in UPDATE SET (v1)".into());
        }
    })
}

/// ⭐ compat: 表达式投影 base 列号 (JSONB 表达式根列; v1: 递归取 JsonGet 底层
/// 列引用; Lit 等无列场景回退列 0 — 渲染时求值仍可取到值).
pub(crate) fn bound_base_col(e: &BoundExpr) -> u16 {
    match e {
        BoundExpr::Col(i) => *i,
        BoundExpr::JsonGet { base, .. } => bound_base_col(base),
        BoundExpr::Not(inner) => bound_base_col(inner),
        BoundExpr::Lit(_) | BoundExpr::Bin { .. } => 0,
    }
}

/// ⭐ F76: 单表 Select/Delete/Update 内所有列引用剥表名限定符 (JOIN 走 QualCol 不经此).
pub(crate) fn strip_qual_in_stmt(stmt: &mut SqlStmt) {
    match stmt {
        SqlStmt::Select {
            table,
            items,
            conds,
            order,
            group_by,
            having,
            ..
        } => {
            let t = table.clone();
            for it in items.iter_mut() {
                match it {
                    sql::SelectItem::Col { name, .. } => strip_col_qual(name, &t),
                    // ⭐ F78: 聚合参可为表达式 — 递归剥内部列引用的表限定前缀
                    sql::SelectItem::Agg { arg: Some(e), .. } => {
                        e.for_each_col_mut(&mut |c| strip_col_qual(c, &t));
                    }
                    sql::SelectItem::Agg { .. } => {}
                    sql::SelectItem::ScalarFn { .. } => {}
                    sql::SelectItem::Lit { .. } => {}
                    // ⭐ compat: 表达式投影内部列引用剥表限定前缀
                    sql::SelectItem::Expr { expr, .. } => {
                        expr.for_each_col_mut(&mut |c| strip_col_qual(c, &t));
                    }
                }
            }
            strip_pred_qual(conds, &t);
            strip_pred_qual(having, &t);
            for (n, _) in order.iter_mut() {
                strip_col_qual(n, &t);
            }
            for g in group_by.iter_mut() {
                strip_col_qual(g, &t);
            }
        }
        SqlStmt::Delete { table, conds } => {
            let t = table.clone();
            strip_pred_qual(conds, &t);
        }
        SqlStmt::Update { table, sets, conds } => {
            let t = table.clone();
            for (c, _) in sets.iter_mut() {
                strip_col_qual(c, &t);
            }
            strip_pred_qual(conds, &t);
        }
        _ => {}
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn sql_run_dml(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    schema: std::sync::Arc<TableSchema>,
    stmt: SqlStmt,
) {
    // ⭐ F76: 单表限定列 `表.列` → 剥为 `列` (ORM 单表查询也带表名限定符)
    let mut stmt = stmt;
    strip_qual_in_stmt(&mut stmt);
    // ⭐ 审计 P2 (2026-10-17): IN 集合与列类型跨型 → 显式报错 (旧实现由
    // eval_cond_leaf 线性路径把 sql_cmp 的 None 当 false → 静默空集,
    // 客户端无法区分"类型不匹配"与"没有匹配行"). SELECT 走 sql_plan_select
    // 内同名校验, 这里覆盖 Delete/Update 两条 DML 路径.
    if let Some(conds) = stmt_where_conds(&stmt)
        && let Err(e) = check_in_set_types(&schema, conds)
    {
        conn.resp_complete(seq, sql_err_bytes(conn.proto, &e));
        return;
    }
    match stmt {
        // ⭐ compat: 无 FROM 标量函数投影在 sql_dispatch_stmt 已处理
        SqlStmt::ScalarSelect { .. } => unreachable!("ScalarSelect 在 sql_dispatch_stmt 处理"),
        SqlStmt::Insert { table, cols, rows } => insert::run(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            table,
            cols,
            rows,
        ),
        SqlStmt::Delete { .. } | SqlStmt::Update { .. } => mutation::run(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            stmt,
        ),
        SqlStmt::Select {
            table,
            items,
            conds,
            limit,
            order,
            offset,
            group_by,
            having,
            ..
        } => select::run(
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
            limit,
            order,
            offset,
            group_by,
            having,
        ),
        SqlStmt::CreateTable { .. } => unreachable!("CREATE 在 sql_dispatch_stmt 处理"),
        SqlStmt::DropTable { .. } => unreachable!("DROP 在 sql_dispatch_stmt 处理"),
        // ⭐ compat: 独立 CREATE INDEX / PG 专有 DDL 吞掉
        SqlStmt::CreateIndex { .. } | SqlStmt::DdlStub => misc::run_ddl_stub(conn, seq),
        SqlStmt::AlterTable {
            table,
            add,
            drop,
            if_not_exists,
        } => alter::run(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            table,
            add,
            drop,
            if_not_exists,
        ),
        SqlStmt::SetRespRowAdapter { table, enabled } => misc::run_set_resp_row_adapter(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            table,
            enabled,
        ),
        SqlStmt::SelectDerived { .. } => unreachable!("派生表在 sql_dispatch_stmt 处理"),
        SqlStmt::Begin { .. }
        | SqlStmt::Commit
        | SqlStmt::Rollback
        | SqlStmt::SetTransaction { .. }
        | SqlStmt::Savepoint { .. }
        | SqlStmt::RollbackTo { .. }
        | SqlStmt::Release { .. } => {
            unreachable!("事务语句在 sql_dispatch_stmt 处理")
        }
        SqlStmt::Use { .. }
        | SqlStmt::SetStub
        | SqlStmt::VersionStub
        | SqlStmt::DatabaseStub
        | SqlStmt::SystemQuery { .. }
        | SqlStmt::SystemVarStub { .. }
        | SqlStmt::ExistsStub { .. }
        | SqlStmt::CreateDb { .. }
        | SqlStmt::SelectJoin { .. } => {
            unreachable!("工具命令在 sql_dispatch_stmt 处理")
        }
        SqlStmt::Describe { .. } => misc::run_describe(conn, seq, schema),
    }
}

/// SELECT 访问路径选择 (worker 过滤器核心):
/// 1. pk 等值 → PkGet;
/// 2. 多索引计分选择 (等值 > 范围 > IN, 界最紧者胜) → Index (界下推);
/// 3. 无可用索引 → FullScan (残余过滤兜底).
///
/// ⭐ 优化器增强 (2026-08, M1): 从"首个命中索引"升级为"计分最优索引":
/// 等值命中 +3 / 范围 +2 / IN +1, 得分最高者胜; 平局取靠前 (确定性)。
/// ⭐ M3-3 (代价): IN 集合大小阈值 — 超过则选择性过低, 不走索引 (全扫 + 残余).
pub(crate) const IN_INDEX_MAX_SET: usize = 32;
