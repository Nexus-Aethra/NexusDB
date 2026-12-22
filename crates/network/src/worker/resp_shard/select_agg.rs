// RESP shard 回包处理子模块：select_agg.
use super::super::*;
use super::run_dml_phase2;
use super::sql_reply::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn handle(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    result: &BatchResult,
    worker_id: u32,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let codec = RespCodec::new();
    // ⭐ X3: SELECT 索引路径广播聚合 (⭐ O3: unique 等值可早停; ⭐ S1: DML phase1)
    if conn.sql_select_agg.contains_key(&seq) {
        let proto = conn.proto;
        let bin = conn.mysql_binary.contains(&seq); // ⭐ P2 (借用前 peek)
        let is_hquery = conn.resp_hquery.contains_key(&seq);
        // ⭐ F71: 此 agg 属内层子查询 → 完成时 materialize 行集而非渲染
        let is_subq_inner = conn.sql_subq.contains_key(&seq);
        // ⭐ F72: 此 agg 属派生表内层 → 完成时物化 (列定义+行集) 交 finish_derived
        let is_derived = conn.sql_derived.contains_key(&seq);
        enum Fire {
            No,
            Reply(Vec<u8>),
            Dml {
                pks: Vec<Vec<u8>>,
                action: SqlDmlAction,
                target: (std::sync::Arc<str>, String),
            },
            SubqInner(Vec<Vec<ColValue>>),
            DerivedDone(MatResult),
            HQuery(MatResult),
        }
        let (fire, drained) = {
            let agg = conn.sql_select_agg.get_mut(&seq).expect("just checked");
            if !agg.done {
                match result {
                    BatchResult::Rows(rows) => {
                        // ⭐ 审计 P2 (2026-10-17): 扫描读登记 OCC 读集.
                        // 旧实现只有 pk 点查 (SqlRowCtx.read_key) 登记 — 范围/全表
                        // 扫描的读完全不参与提交验证, 并发事务改/删已读行不被发现
                        // (丢失更新). 这里逐行登记 (pk, row 指纹); 索引下推的界是
                        // 超集, 未通过残余过滤的候选行也一并登记 (保守: 只可能多拒,
                        // 不会漏检).
                        if let Some((d, t)) = agg.txn_read.as_ref()
                            && let Some(txn) = conn.txn.as_mut()
                        {
                            for (_, pk, row) in rows.iter() {
                                if txn.read_set.len() >= TXN_MAX_READ_SET {
                                    txn.read_set_overflow = true;
                                    break;
                                }
                                // 只登记**真正读过**的行 (通过残余过滤的); 索引下推的界
                                // 是超集, 未命中的候选行不算读 (登记它们只会制造假冲突).
                                // 解码失败 → 保守登记 (该行随后也会让物化报错).
                                let read = match storage::row::decode_row(&agg.schema, row) {
                                    Ok(values) => eval_pred(&agg.schema, &values, &agg.conds),
                                    Err(_) => true,
                                };
                                if read {
                                    txn.read_set
                                        .entry((d.clone(), t.clone(), pk.clone()))
                                        .or_insert(Some(storage::wal::crc32(row)));
                                }
                            }
                        }
                        agg.rows.reserve(rows.len());
                        agg.rows.extend(rows.iter().cloned());
                    }
                    // ⭐ P0-2: 投影下推路径 — shard 回 row_cols 列, 收进 plain_rows
                    BatchResult::ProjRows(rows) if !agg.down_proj.is_empty() => {
                        agg.plain_rows.reserve(rows.len());
                        agg.plain_rows.extend(rows.iter().cloned());
                    }
                    BatchResult::Error(e) => agg.error = Some(e.clone()),
                    _ => agg.error = Some("unexpected reply".into()),
                }
            }
            agg.remaining -= 1;
            // 回复时机: 全部回齐, 或 unique 等值首个非空/出错即早停 (DML 禁早停)
            let should_fire = !agg.done
                && (agg.remaining == 0
                    || (agg.unique_early && (!agg.rows.is_empty() || agg.error.is_some())));
            let fire = if should_fire {
                agg.done = true;
                match agg.dml.take() {
                    // ⭐ S1: DML phase1 完成 — 过滤取 pk (出错则直接回错)
                    Some(action) if agg.error.is_none() => match collect_dml_pks(agg) {
                        Ok(pks) => Fire::Dml {
                            pks,
                            action,
                            target: agg.dml_target.take().expect("dml 必带 target"),
                        },
                        Err(e) => Fire::Reply(sql_err_bytes(proto, &e)),
                    },
                    Some(_) => Fire::Reply(sql_err_bytes(
                        proto,
                        agg.error.as_deref().unwrap_or("error"),
                    )),
                    // ⭐ F71: 内层子查询 → materialize 行集捕获; 否则正常渲染
                    None if is_subq_inner => match materialize_select_agg(agg) {
                        Ok((_cols, rows)) => Fire::SubqInner(rows),
                        Err(e) => Fire::Reply(sql_err_bytes(proto, &e)),
                    },
                    // ⭐ F72: 派生表内层 → 物化 (含错误; 清理在 fire 处)
                    None if is_derived => Fire::DerivedDone(materialize_select_agg(agg)),
                    None if is_hquery => Fire::HQuery(materialize_select_agg(agg)),
                    None => Fire::Reply(render_select_agg(proto, bin, agg)),
                }
            } else {
                Fire::No
            };
            (fire, agg.remaining == 0)
        };
        // agg 保留至全部回包收齐 (迟到回包只减计数丢结果, 防重复 complete)
        if drained {
            conn.sql_select_agg.remove(&seq);
            conn.mysql_binary.remove(&seq);
        }
        match fire {
            Fire::No => {}
            Fire::Reply(bytes) => conn.resp_complete(seq, bytes),
            Fire::HQuery(res) => {
                conn.resp_hquery.remove(&seq);
                let bytes = match res {
                    Ok((cols, rows)) => resp_hquery_rows(&codec, &cols, &rows),
                    Err(e) => codec.encode_error(&e),
                };
                conn.resp_complete(seq, bytes);
            }
            // ⭐ F71: 内层子查询完成 → 存行集并推进编排 (行数上限护栏)
            Fire::SubqInner(rows) => {
                // ⭐ F73: 捕获阶段 OOM 护栏 (精确语义在 fold_one_subq 按叶子类型);
                // IN >SUBQ_IN_MAX / scalar >1 由 fold 报错, EXISTS 无上限但捕获封顶
                if rows.len() > SUBQ_IN_MAX {
                    conn.sql_subq.remove(&seq);
                    conn.resp_complete(
                        seq,
                        sql_err_bytes(proto, "subquery result too large; rewrite as JOIN"),
                    );
                    return true;
                }
                sql_subq_advance(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    rows,
                );
            }
            // ⭐ F72: 派生表内层完成 → worker 内存执行外层 (错误时清理 ctx)
            Fire::DerivedDone(res) => match res {
                Ok((cols, rows)) => finish_derived(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    bin,
                    shard_inboxes,
                    num_shards,
                    cols,
                    rows,
                ),
                Err(e) => {
                    conn.sql_derived.remove(&seq);
                    // ⭐ FK 级联: 级联 job 的 phase1 收集出错 → 推进级联 (不回复)
                    if is_cascade_seq(seq)
                        && let Some(job) = conn.cascade_jobs.remove(&seq)
                    {
                        cascade_job_done(
                            conn,
                            conn_id,
                            seq,
                            worker_id,
                            default_db,
                            db_view,
                            shard_inboxes,
                            num_shards,
                            0,
                            Some(e),
                            &job,
                        );
                        return true;
                    }
                    conn.resp_complete(seq, sql_err_bytes(proto, &e));
                }
            },
            Fire::Dml {
                pks,
                action,
                target,
            } => {
                // ⭐ 审计 P1-4: 父表 DELETE 前置 RESTRICT 预检 (非 CASCADE 引用).
                // 进入预检则延迟 phase2 (pks/action/target 随预检状态暂存);
                // 探针全净后由 fk_restr_on_reply 回调 run_dml_phase2 续跑.
                let deferred = matches!(action, SqlDmlAction::Delete)
                    && fk_restr_start(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        &target.0,
                        shard_inboxes,
                        num_shards,
                        &target.1,
                        &pks,
                        RestrResume::Phase2 {
                            pks: pks.clone(),
                            action: action.clone(),
                            target: target.clone(),
                        },
                    );
                if !deferred {
                    run_dml_phase2(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        default_db,
                        db_view,
                        shard_inboxes,
                        num_shards,
                        pks,
                        action,
                        target,
                    );
                }
            }
        }
        return true;
    }
    false
}
