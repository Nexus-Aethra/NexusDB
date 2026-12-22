// INSERT 语句执行。
use super::super::*;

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
    cols: Vec<String>,
    rows: Vec<Vec<SqlValue>>,
) {
    // ⭐ S1: 多行 VALUES — 逐行 RowPut, DmlAgg 计数 (批内非原子, 文档记录)
    let mut ops: Vec<BatchOp> = Vec::with_capacity(rows.len());
    for vals in &rows {
        let values = match sql_build_row(&schema, &cols, vals) {
            Ok(v) => v,
            Err(e) => {
                conn.resp_complete(seq, sql_err_bytes(conn.proto, &e));
                return;
            }
        };
        let pk = match sql_pk_bytes(
            schema.columns[schema.pk_col as usize].ty,
            &values[schema.pk_col as usize],
        ) {
            Ok(p) => p,
            Err(e) => {
                conn.resp_complete(seq, sql_err_bytes(conn.proto, &e));
                return;
            }
        };
        ops.push(BatchOp::RowPut {
            db: db.clone(),
            table: std::sync::Arc::from(table.as_str()),
            pk,
            values,
        });
    }
    // ⭐ PG 兼容 (引用完整性, FMT_VER 8): 外键存在性预检.
    // 非事务 autocommit 且本表有 fks 且父表 schema 已缓存 → 先验父行
    // 存在再写 (全存在才发 RowPut). 父表 schema 缺失 / 类型不匹配 →
    // v1 边界跳过引用检查 (Loom 前置校验父实体, 不依赖; 文档化).
    if conn.txn.is_none() && !schema.fks.is_empty() {
        // 父表 schema 均缓存 → 进入外键预检 (全存在才发 RowPut)
        if all_parents_cached(conn, db, &schema)
            && sql_fk_start(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                shard_inboxes,
                num_shards,
                &schema,
                &ops,
            )
        {
            return;
        }
    }
    // ⭐ 事务 v1 (F61): 事务中 INSERT 截流进 write_set (喂 bloom
    // 照旧 — rollback 只多假阳性), 立即回 OK, commit 时原子应用
    if conn.txn.is_some() {
        // ⭐ F65 v1 边界: 全局唯一表不支持事务内写 (占坑需在 commit 编排,
        // 未实现; 拒绝而非静默破坏全局唯一性)
        if schema.indexes.iter().any(|i| i.unique && i.global) {
            conn.resp_complete(
                        seq,
                        sql_err_bytes(
                            conn.proto,
                            "INSERT into GLOBAL UNIQUE table inside a transaction not supported (v1); use autocommit",
                        ),
                    );
            return;
        }
        let n = ops.len() as u64;
        for op in ops {
            let sid = hash_route_op(&op, num_shards);
            feed_route_bloom(conn, db, &table, &schema, &op, sid);
            if let Err(e) = txn_buffer_op(conn, op) {
                conn.resp_complete(seq, sql_err_bytes(conn.proto, &e));
                return;
            }
        }
        conn.resp_complete(seq, sql_ok_bytes(conn.proto, n));
        return;
    }
    conn.sql_dml_agg.insert(
        seq,
        SqlDmlAgg {
            remaining: ops.len(),
            affected: 0,
            error: None,
            drop_key: None,
        },
    );
    // ⭐ F65: 含全局唯一列且单行 autocommit → 走占坑编排
    let has_gu = schema.indexes.iter().any(|i| i.unique && i.global);
    if has_gu {
        if ops.len() != 1 {
            conn.sql_dml_agg.remove(&seq);
            conn.resp_complete(
                seq,
                sql_err_bytes(
                    conn.proto,
                    "multi-row INSERT into GLOBAL UNIQUE table not supported (v1)",
                ),
            );
            return;
        }
        conn.sql_dml_agg.remove(&seq); // 占坑编排自己管回复
        let BatchOp::RowPut { pk, values, .. } = ops.into_iter().next().unwrap() else {
            unreachable!()
        };
        // 喂 bloom (与普通路径一致)
        let probe = BatchOp::RowPut {
            db: db.clone(),
            table: std::sync::Arc::from(table.as_str()),
            pk: pk.clone(),
            values: values.clone(),
        };
        let sid = hash_route_op(&probe, num_shards);
        feed_route_bloom(conn, db, &table, &schema, &probe, sid);
        sql_unique_ins_start(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            schema,
            table,
            pk,
            values,
        );
        return;
    }
    for op in ops {
        // ⭐ W2 → ORM-B2: created_here 的表 → 喂进程级路由缓存
        // (value → 所在 shard; bloom 原子只增, 多 worker/门面并发安全)
        let sid = hash_route_op(&op, num_shards);
        feed_route_bloom(conn, db, &table, &schema, &op, sid);
        // ⭐ 巨型 INSERT 防死锁 (2026-08): 非阻塞 push, inbox 满时先
        // drain reply_bus 处理回包 (释放 reply_bus 让 shard 继续消费
        // inbox), 再重试 — 打破 worker↔shard 有界队列循环等待.
        let mut task = shard_manager::request::ShardTask {
            conn_id,
            req_id: seq,
            worker_id,
            group: sid as u32,
            op,
        };
        loop {
            match shard_inboxes[sid].push(task) {
                Ok(()) => break,
                Err(rejected) => {
                    conn.drain_replies(conn_id);
                    task = rejected;
                    std::thread::yield_now();
                }
            }
        }
    }
}
