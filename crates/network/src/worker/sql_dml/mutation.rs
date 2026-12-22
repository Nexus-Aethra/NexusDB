// DELETE / UPDATE 语句执行。
use super::super::*;
use super::sql_update_expr_to_row;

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
    stmt: SqlStmt,
) {
    let (table, conds, action) = match stmt {
        SqlStmt::Delete { table, conds } => (table, conds, SqlDmlAction::Delete),
        SqlStmt::Update { table, conds, sets } => {
            // 校验 + 转换 sets → (列号, 值或表达式)
            let mut out: Vec<(u16, storage::row::SetVal)> = Vec::with_capacity(sets.len());
            for (name, v) in &sets {
                let Some(i) = schema.col_by_name(name) else {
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
                };
                if i == schema.pk_col {
                    // ⭐ compat: SET pk = pk (RHS 同列引用) — 同值 no-op, 跳过
                    // (PG 允许同值更新; 真实改 pk 值仍拒绝)
                    if let SqlValue::ColRef(r) = v
                        && r.eq_ignore_ascii_case(name)
                    {
                        continue;
                    }
                    conn.resp_complete(
                        seq,
                        sql_err_bytes(conn.proto, "cannot UPDATE PRIMARY KEY column"),
                    );
                    return;
                }
                // ⭐ F65 v1 边界: 不支持 UPDATE 全局唯一列 (需輁坑; 未实现)
                if schema
                    .indexes
                    .iter()
                    .any(|idx| idx.col == i && idx.unique && idx.global)
                {
                    conn.resp_complete(
                                seq,
                                sql_err_bytes(
                                    conn.proto,
                                    "UPDATE of GLOBAL UNIQUE column not supported (v1); DELETE + INSERT instead",
                                ),
                            );
                    return;
                }
                // ⭐ PG 兼容: 表达式 SET → SetVal::Expr (shard 端对旧行求值)
                if let SqlValue::Expr(e) = v {
                    match sql_update_expr_to_row(&schema, e) {
                        Ok(re) => {
                            out.push((i, storage::row::SetVal::Expr(re)));
                            continue;
                        }
                        Err(ee) => {
                            conn.resp_complete(seq, sql_err_bytes(conn.proto, &ee));
                            return;
                        }
                    }
                }
                let cv = match sql_to_col(schema.columns[i as usize].ty, v) {
                    Ok(c) => c,
                    Err(e) => {
                        conn.resp_complete(seq, sql_err_bytes(conn.proto, &e));
                        return;
                    }
                };
                if cv == ColValue::Null && !schema.columns[i as usize].nullable {
                    conn.resp_complete(
                        seq,
                        sql_err_bytes(conn.proto, &format!("column '{name}' is NOT NULL")),
                    );
                    return;
                }
                out.push((i, storage::row::SetVal::Val(cv)));
            }
            // ⭐ compat: 全部 set 为 pk 同值 (SET pk = pk) → no-op, 直接回 OK
            if out.is_empty() {
                conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
                return;
            }
            (table, conds, SqlDmlAction::Update(out))
        }
        _ => unreachable!(),
    };
    if matches!(action, SqlDmlAction::Update(_)) {
        invalidate_route_blooms(conn, db, &table);
    }
    match sql_plan_select(&schema, &conds) {
        Err(e) => conn.resp_complete(seq, sql_err_bytes(conn.proto, &e)),
        Ok(SqlPlan::PkGet { pk }) => {
            // ⭐ 审计 P1-4: 父表 DELETE 前置 RESTRICT 预检 — 非 CASCADE
            // 引用 (默认 RESTRICT/NO ACTION) 有子行时拒删. 进入预检则
            // 延迟发写; 探针全净后以 cleared 重放本语句 (不会二次预检).
            if matches!(action, SqlDmlAction::Delete)
                && fk_restr_start(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    db,
                    shard_inboxes,
                    num_shards,
                    &table,
                    std::slice::from_ref(&pk),
                    RestrResume::Redispatch(Box::new(SqlStmt::Delete {
                        table: table.clone(),
                        conds: conds.clone(),
                    })),
                )
            {
                return;
            }
            // ⭐ 事务 v1 (F61): pk 等值 UPDATE/DELETE 截流进 write_set
            // (affected 乐观估 1, 真实效果 commit 时定 — 文档化)
            if conn.txn.is_some() {
                let op = sql_dml_op(db, &table, pk, &action);
                match txn_buffer_op(conn, op) {
                    Ok(()) => conn.resp_complete(seq, sql_ok_bytes(conn.proto, 1)),
                    Err(e) => conn.resp_complete(seq, sql_err_bytes(conn.proto, &e)),
                }
                return;
            }
            // pk 等值 → 单 shard 原子, 直发 phase2
            // ⭐ FK 级联 (FMT_VER 8): 记录被删 pk (等值单发不走 Fire::Dml)
            if matches!(action, SqlDmlAction::Delete) {
                conn.cascade_pending
                    .insert(seq, ((*db).clone(), table.clone(), vec![pk.clone()]));
            }
            conn.sql_dml_agg.insert(
                seq,
                SqlDmlAgg {
                    remaining: 1,
                    affected: 0,
                    error: None,
                    drop_key: None,
                },
            );
            let op = sql_dml_op(db, &table, pk, &action);
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        Ok(SqlPlan::Index {
            iid,
            lo,
            hi,
            limit_push: _,
            eq_enc: _,
            pk,
        }) => {
            // 两阶段 phase1: 复用 SELECT 广播路径收全行 (残余过滤需行值),
            // 完成点取 pk 发 phase2. limit 不下推 (DML 无 LIMIT).
            conn.sql_select_agg.insert(
                seq,
                SqlSelectAgg {
                    txn_read: txn_read_ctx(conn, db, &table),
                    remaining: num_shards,
                    error: None,
                    rows: Vec::new(),
                    schema: schema.clone(),
                    conds,
                    limit: None,
                    proj: Vec::new(),
                    cover: None,
                    unique_early: false, // DML 禁早停 (防同 seq 双 agg 并存)
                    done: false,
                    dml: Some(action),
                    dml_target: Some((db.clone(), table.clone())),
                    order: Vec::new(),
                    sorted: false,
                    offset: 0,
                    count: false,
                    agg_spec: None,
                    out_names: Vec::new(),
                    expr_proj: Vec::new(),
                    down_proj: Vec::new(),
                    plain_rows: Vec::new(),
                },
            );
            let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
            for sid in 0..num_shards {
                // ⭐ PG 兼容 (范围查): 主键区间用 ScanFilteredRows(pk hint),
                // 否则二级索引 IndexScan.
                // ⭐ 修复 (2026-08): 原 ScanFiltered 返回 ProjRows (仅投影列值, 无
                // pk/row_bytes), DML phase1 无法经 collect_dml_pks 提取 pk 执行 phase2,
                // 导致主键范围 UPDATE/DELETE 报 "unexpected reply". 改用返回完整
                // Rows (索引原值, pk, row_bytes) 的 ScanFilteredRows.
                let op = if pk {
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
                    BatchOp::IndexScan {
                        db: db.clone(),
                        table: table_arc.clone(),
                        iid,
                        lo: lo.clone(),
                        hi: hi.clone(),
                        limit: 0,
                        with_rows: true,
                    }
                };
                push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
            }
        }
        // ⭐ S2: 无可用索引的 DML (含无 WHERE 全删/全改) → 全表扫 phase1
        // ⭐ M2: OR 并集对 DML 同样回退全表扫 phase1
        Ok(SqlPlan::FullScan) | Ok(SqlPlan::IndexUnion { .. }) => {
            conn.sql_select_agg.insert(
                seq,
                SqlSelectAgg {
                    txn_read: txn_read_ctx(conn, db, &table),
                    remaining: num_shards,
                    error: None,
                    rows: Vec::new(),
                    schema: schema.clone(),
                    conds,
                    limit: None,
                    proj: Vec::new(),
                    cover: None,
                    unique_early: false,
                    done: false,
                    dml: Some(action),
                    dml_target: Some((db.clone(), table.clone())),
                    order: Vec::new(),
                    sorted: false,
                    offset: 0,
                    count: false,
                    agg_spec: None,
                    out_names: Vec::new(),
                    expr_proj: Vec::new(),
                    down_proj: Vec::new(),
                    plain_rows: Vec::new(),
                },
            );
            let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
            for sid in 0..num_shards {
                let op = BatchOp::TableScan {
                    db: db.clone(),
                    table: table_arc.clone(),
                    limit: 0,
                };
                push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
            }
        }
    }
}
