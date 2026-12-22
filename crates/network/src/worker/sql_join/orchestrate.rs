use super::super::*;
use super::{exec::*, hints::*, plan::*};

pub(crate) fn sql_join_kickoff(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) {
    let need = {
        let c = conn.sql_join.get(&seq).expect("join ctx");
        c.tables.iter().position(|t| t.schema.is_none())
    };
    if let Some(idx) = need {
        let (db, table) = {
            let c = conn.sql_join.get_mut(&seq).unwrap();
            c.phase = JoinPhase::FetchSchema(idx);
            c.remaining = 1;
            (c.db.clone(), c.tables[idx].table.clone())
        };
        let sid = hash_route_key(&db, &table, &[], num_shards);
        let op = BatchOp::GetSchemaOp { db, table };
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
        return;
    }
    // schema 全就绪 → 规划
    let plan = sql_join_plan(conn.sql_join.get(&seq).expect("join ctx"));
    match plan {
        Err(e) => {
            conn.sql_join.remove(&seq);
            conn.mysql_binary.remove(&seq);
            conn.resp_complete(seq, sql_err_bytes(conn.proto, &e));
        }
        Ok(projs) => {
            let start = {
                let c = conn.sql_join.get_mut(&seq).unwrap();
                for (t, p) in c.tables.iter_mut().zip(projs) {
                    if t.prefilled {
                        // ⭐ F75: 预填表行已定宽 (全列) → proj 强制 identity, 不清空 rows
                        let ncols = t.schema.as_ref().unwrap().columns.len() as u16;
                        t.proj = (0..ncols).collect();
                    } else {
                        t.proj = p;
                    }
                }
                // ⭐ F75: 从第一个非预填表开始 gather (预填表 0 跳过)
                c.tables.iter().position(|t| !t.prefilled)
            };
            match start {
                Some(idx) => {
                    // ⭐ M3-2 (连接顺序): 双表 Inner + 纯等值 ON + 无预填 → 先 EstimateRows
                    // 收集两表行数, 选小表驱动 (swapped 时先 Gather 右表, 左表 key_set 点查).
                    let est_ok = {
                        let c = conn.sql_join.get(&seq).unwrap();
                        c.tables.len() == 2
                            && c.tables.iter().all(|t| !t.prefilled)
                            && matches!(c.joins[0].kind, JoinKind::Inner)
                            && c.joins[0]
                                .on
                                .iter()
                                .all(|o| matches!(o, sql::OnPred::Eq(..)))
                    };
                    if est_ok {
                        // ⭐ 方案 A (调优): 两表行数合并一轮广播 (group 0=tables[0], 1=tables[1]),
                        // 省 1 轮; 后续 distinct/ranges 仅在有候选索引列时收集, 且小表
                        // (行数 ≤ EST_SKIP_STATS_ROWS) 直接跳过 → 双表小 JOIN 固定只 1 轮.
                        let (db, t0, t1) = {
                            let c = conn.sql_join.get_mut(&seq).unwrap();
                            c.phase = JoinPhase::EstimateRows;
                            c.est_phase = 0;
                            c.est_rows = [0, 0];
                            c.join_distinct = vec![
                                std::collections::HashMap::new(),
                                std::collections::HashMap::new(),
                            ];
                            c.join_ranges = vec![
                                std::collections::HashMap::new(),
                                std::collections::HashMap::new(),
                            ];
                            c.remaining = 2 * num_shards;
                            c.gather_order = vec![0, 1]; // swapped 时改为 [1, 0]
                            (
                                c.db.clone(),
                                c.tables[0].table.clone(),
                                c.tables[1].table.clone(),
                            )
                        };
                        for sid in 0..num_shards {
                            push_task_grouped(
                                conn_id,
                                seq,
                                worker_id,
                                0,
                                sid,
                                BatchOp::EstimateRowCount {
                                    db: db.clone(),
                                    table: t0.clone(),
                                },
                                shard_inboxes,
                            );
                            push_task_grouped(
                                conn_id,
                                seq,
                                worker_id,
                                1,
                                sid,
                                BatchOp::EstimateRowCount {
                                    db: db.clone(),
                                    table: t1.clone(),
                                },
                                shard_inboxes,
                            );
                        }
                        crate::metrics::SQL_JOIN_EST_ROUNDS
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        return;
                    }
                    {
                        let c = conn.sql_join.get_mut(&seq).unwrap();
                        c.phase = JoinPhase::Gather(idx);
                        c.remaining = num_shards;
                        c.tables[idx].rows.clear();
                    }
                    sql_join_broadcast(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        shard_inboxes,
                        num_shards,
                        idx,
                    );
                }
                // 全部预填 (理论不可达: joins 非空) → 直接 finish
                None => sql_join_finish(conn, seq),
            }
        }
    }
}

/// ⭐ F68 (JOIN): 广播 tables[idx] 的 ScanFiltered (下推该表 WHERE 谓词).
/// 下推仅优化; finish 总会再残余过滤全 WHERE, 故对任何表下推均安全 (含外连接可空侧).
pub(crate) fn sql_join_broadcast(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    idx: usize,
) {
    let (db, table, preds, proj) = {
        let c = conn.sql_join.get(&seq).expect("join ctx");
        let t = &c.tables[idx];
        let schema = t.schema.as_ref().unwrap();
        let mut preds: Vec<shard_manager::ScanPred> = Vec::new();
        // ⭐ F69: 仅纯 AND 合取时下推 (含 OR/NOT → 空 preds 全扫, finish 递归残余保正确)
        // ⭐ M2c: JOIN 叶子是 JoinCond, 做同列等值 OR→IN 合并 (a=1 OR a=2 → a IN (1,2)),
        // 让含 OR 的 AND 谓词重新进入 AND 下推路径
        let nconds = sql::or_eq_to_in::<sql::JoinCond>(&c.conds);
        for cond in nconds.as_conjuncts().unwrap_or_default() {
            let Ok((ti, cidx)) = sql_join_resolve(c, &cond.col) else {
                continue;
            };
            if ti != idx {
                continue;
            }
            if cond.is_null_check || (cond.op != CmpOp::In && matches!(cond.val, SqlValue::Null)) {
                continue;
            }
            // ⭐ compat: JSONB '?' 无 shard 下推语义 → 纯残余过滤
            if cond.op == CmpOp::JsonExists {
                continue;
            }
            let ty = schema.columns[cidx as usize].ty;
            if matches!(ty, ColType::Decimal { .. }) {
                continue;
            }
            let op = match cond.op {
                CmpOp::Eq => shard_manager::PredOp::Eq,
                CmpOp::Ne => shard_manager::PredOp::Ne,
                CmpOp::Gt => shard_manager::PredOp::Gt,
                CmpOp::Ge => shard_manager::PredOp::Ge,
                CmpOp::Lt => shard_manager::PredOp::Lt,
                CmpOp::Le => shard_manager::PredOp::Le,
                CmpOp::In => shard_manager::PredOp::In,
                CmpOp::JsonExists => unreachable!("上续 continue"),
            };
            if cond.op == CmpOp::In {
                let non_null = cond
                    .set
                    .iter()
                    .filter(|v| !matches!(v, SqlValue::Null))
                    .count();
                let set: Vec<ColValue> = cond
                    .set
                    .iter()
                    .filter(|v| !matches!(v, SqlValue::Null))
                    .filter_map(|v| sql_to_col(ty, v).ok())
                    .collect();
                if !set.is_empty() && set.len() == non_null {
                    preds.push(shard_manager::ScanPred {
                        col: cidx,
                        op,
                        val: ColValue::Null,
                        set,
                    });
                }
            } else if let Ok(val) = sql_to_col(ty, &cond.val) {
                preds.push(shard_manager::ScanPred {
                    col: cidx,
                    op,
                    val,
                    set: Vec::new(),
                });
            }
        }
        (c.db.clone(), t.table.clone(), preds, t.proj.clone())
    };
    // ⭐ F68: 索引驱动提示 — 该表任一可索引列的 Eq/范围谓词 → 范围扫 (Eq 优先)
    // ⭐ F70: key_set_hint 优先 (前序表 join 键集合 → 索引点查); 命中时不再用 index_hint
    let key_set_hint = sql_join_keyset_hint(conn.sql_join.get(&seq).expect("join ctx"), idx);
    let index_hint = if key_set_hint.is_some() {
        None
    } else {
        let c = conn.sql_join.get(&seq).expect("join ctx");
        let t = &c.tables[idx];
        let schema = t.schema.as_ref().unwrap();
        sql_join_index_hint(c, idx, schema)
    };
    for sid in 0..num_shards {
        let op = BatchOp::ScanFiltered {
            db: db.clone(),
            table: table.clone(),
            preds: preds.clone(),
            proj: proj.clone(),
            index_hint: index_hint.clone(),
            key_set_hint: key_set_hint.clone(),
            limit: 0,
        };
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
    }
}
