// RESP shard 回包处理子模块：sql_state_agg.
use super::super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn handle(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    group: u32,
    result: &BatchResult,
    worker_id: u32,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    // ⭐ 事务 v1 (F61): COMMIT 的 TxnApply 多 shard 聚合 — 全 OK 回 commit ok
    // (此刻各 shard 已 wal_barrier, 回复到达 ⇒ 已持久);
    // 任一失败回错 (跨 shard 已应用分片不回滚 — v1 gap 文档化)
    if let Some(agg) = conn.sql_txn_agg.get_mut(&seq) {
        match result {
            BatchResult::TxnApplied(n) => agg.applied += n,
            BatchResult::Error(e) => agg.error = Some(e.clone()),
            _ => agg.error = Some("unexpected reply".into()),
        }
        agg.remaining -= 1;
        if agg.remaining == 0 {
            let agg = conn.sql_txn_agg.remove(&seq).expect("just checked");
            conn.mysql_binary.remove(&seq);
            let bytes = match agg.error {
                Some(e) => sql_err_bytes(conn.proto, &format!("commit failed: {e}")),
                None => sql_ok_bytes(conn.proto, agg.applied),
            };
            conn.resp_complete(seq, bytes);
        }
        return true;
    }
    // ⭐ 审计 P1-4: 父表 DELETE RESTRICT 预检回包 (探针 / 子表 schema 拉取 /
    // catalog 补注; 全净后重放 DELETE 或续 phase2)
    if fk_restr_on_reply(
        conn,
        conn_id,
        seq,
        worker_id,
        default_db,
        db_view,
        shard_inboxes,
        num_shards,
        group,
        result,
    ) {
        return true;
    }
    // ⭐ PG 兼容 (引用完整性, FMT_VER 8): 外键存在性预检回包
    // (RowGet 对父表; 全存在才在 on_reply 内注册 sql_dml_agg 发原 RowPut)
    if sql_fk_on_reply(
        conn,
        conn_id,
        seq,
        worker_id,
        shard_inboxes,
        num_shards,
        result,
    ) {
        return true;
    }
    // ⭐ S1: DML 计数聚合 (INSERT 多行 / DELETE·UPDATE phase2 / DROP 广播)
    if let Some(agg) = conn.sql_dml_agg.get_mut(&seq) {
        match result {
            BatchResult::PutOk => agg.affected += 1,
            BatchResult::DeleteExisted(true) => agg.affected += 1,
            BatchResult::DeleteExisted(false) => {}
            BatchResult::Error(e) => agg.error = Some(e.clone()),
            _ => agg.error = Some("unexpected reply".into()),
        }
        agg.remaining -= 1;
        if agg.remaining == 0 {
            let agg = conn.sql_dml_agg.remove(&seq).expect("just checked");
            conn.mysql_binary.remove(&seq);
            // ⭐ FK 级联 (FMT_VER 8): 级联子任务完成 → 推进级联 (不回复客户端)
            if let Some(job) = conn.cascade_jobs.remove(&seq) {
                cascade_job_done(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    agg.affected,
                    agg.error.clone(),
                    &job,
                );
                return true;
            }
            // ⭐ FK 级联: 根 DELETE 完成且无错误 → 有引用表则进入级联 (延迟回复)
            if agg.error.is_none()
                && agg.drop_key.is_none()
                && let Some((db, t, pks)) = conn.cascade_pending.remove(&seq)
            {
                let affected = agg.affected;
                if cascade_kickoff(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    &db,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    &t,
                    pks,
                    affected,
                ) {
                    return true;
                }
            }
            // ⭐ PG 兼容 (multi-statement): 该 seq 属于多语句序列 → 推进下一条
            // (不直接回复客户端)
            if conn.multi_sub_seq.contains_key(&seq) {
                let had_err = agg.error.is_some();
                if had_err
                    && let Some(orig) = conn.multi_sub_seq.get(&seq).cloned()
                    && let Some(m) = conn.multi_stmt.get_mut(&orig)
                {
                    m.error = Some(agg.error.clone().unwrap_or_default());
                    m.stmts.clear();
                }
                conn.multi_step(
                    seq,
                    conn_id,
                    worker_id,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                );
                return true;
            }
            let bytes = match agg.error {
                Some(e) => sql_err_bytes(conn.proto, &e),
                None => {
                    let affected = if let Some(key) = agg.drop_key {
                        // DROP 完成: 本 worker schema 缓存 + 进程级路由/注册清理,
                        // DDL epoch +1 (其它 worker 靠 epoch 失效重拉)
                        conn.sql_cache.borrow_mut().schemas.remove(&key);
                        let sh = &conn.sql_shared;
                        wlock(&sh.created_here).remove(&key);
                        // ⭐ FK 级联 (FMT_VER 8): 移除该表的外键反向引用
                        sh.unregister_fks(&key.0, &key.1);
                        wlock(&sh.routes).retain(|(d, t, _), _| !(d == &key.0 && t == &key.1));
                        sh.ddl_epoch
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        0
                    } else {
                        agg.affected
                    };
                    sql_ok_bytes(conn.proto, affected)
                }
            };
            conn.resp_complete(seq, bytes);
        }
        return true;
    }
    // ⭐ X3: CREATE TABLE 广播聚合 (全 shard PutOk → 填缓存 + OK)
    if let Some(agg) = conn.sql_ddl_agg.get_mut(&seq) {
        match result {
            BatchResult::PutOk => {}
            BatchResult::Error(e) => agg.error = Some(e.clone()),
            _ => agg.error = Some("unexpected reply".into()),
        }
        agg.remaining -= 1;
        if agg.remaining == 0 {
            let agg = conn.sql_ddl_agg.remove(&seq).expect("just checked");
            conn.mysql_binary.remove(&seq);
            // ⭐ PG 兼容 (multi-statement): 该 seq 属多语句序列 → 推进下一条.
            // DDL 的 schema 副作用在此处先应用 (CREATE 必须注册), 再 multi_step.
            if conn.multi_sub_seq.contains_key(&seq) {
                if let Some(orig) = conn.multi_sub_seq.get(&seq).cloned() {
                    // 应用 DDL schema 副作用 (CREATE 成功注册)
                    if agg.error.is_none() {
                        // 复用下方逻辑: 提取 key/schema 做注册
                        let mut routes = wlock(&conn.sql_shared.routes);
                        for idx in &agg.schema.indexes {
                            routes
                                .entry((agg.key.0.clone(), agg.key.1.clone(), idx.iid))
                                .or_insert_with(|| {
                                    std::sync::Arc::new(
                                        (0..num_shards)
                                            .map(|_| storage::index_bloom::IndexBloom::new())
                                            .collect(),
                                    )
                                });
                        }
                        drop(routes);
                        wlock(&conn.sql_shared.created_here).insert(agg.key.clone());
                        conn.sql_cache
                            .borrow_mut()
                            .schemas
                            .insert(agg.key.clone(), agg.schema.clone());
                        if !agg.schema.fks.is_empty() {
                            conn.sql_shared
                                .register_fks(&agg.key.0, &agg.key.1, &agg.schema);
                        }
                        if agg.alter {
                            conn.sql_shared
                                .ddl_epoch
                                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        }
                    } else {
                        if let Some(m) = conn.multi_stmt.get_mut(&orig) {
                            m.error = Some(agg.error.clone().unwrap_or_default());
                            m.stmts.clear();
                        }
                    }
                }
                conn.multi_step(
                    seq,
                    conn_id,
                    worker_id,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                );
                return true;
            }
            let bytes = match agg.error {
                Some(e) => sql_err_bytes(conn.proto, &e),
                None => {
                    // ⭐ W1/W2 → ORM-B2: CREATE 成功 → schema (本 worker) +
                    // created_here + 空路由 bloom (进程级共享 — 建表时刻零数据,
                    // 空 bloom 即完备; 跨 worker/门面 INSERT 都喂同一实例)
                    {
                        let sh = &conn.sql_shared;
                        let mut routes = wlock(&sh.routes);
                        for idx in &agg.schema.indexes {
                            routes
                                .entry((agg.key.0.clone(), agg.key.1.clone(), idx.iid))
                                .or_insert_with(|| {
                                    std::sync::Arc::new(
                                        (0..num_shards)
                                            .map(|_| storage::index_bloom::IndexBloom::new())
                                            .collect(),
                                    )
                                });
                        }
                        drop(routes);
                        wlock(&sh.created_here).insert(agg.key.clone());
                    }
                    conn.sql_cache
                        .borrow_mut()
                        .schemas
                        .insert(agg.key.clone(), agg.schema.clone());
                    // ⭐ FK 级联 (FMT_VER 8): 注册外键反向引用 (含 ALTER ADD COLUMN?)
                    if !agg.schema.fks.is_empty() {
                        conn.sql_shared
                            .register_fks(&agg.key.0, &agg.key.1, &agg.schema);
                    }
                    // ⭐ F79: ALTER 递增 ddl_epoch — 其他 worker 下次 dispatch 重拉新 schema,
                    // 避免用旧列数解码新写的行 (同 DROP 先例)
                    if agg.alter {
                        conn.sql_shared
                            .ddl_epoch
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    sql_ok_bytes(conn.proto, 0)
                }
            };
            conn.resp_complete(seq, bytes);
        }
        return true;
    }
    false
}
