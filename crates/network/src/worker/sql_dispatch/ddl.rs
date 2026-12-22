//! DDL statement dispatch (CREATE/DROP TABLE).

use super::super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_create_table(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    table: String,
    schema: TableSchema,
    if_not_exists: bool,
    page_size: Option<u16>,
) {
    // ⭐ IF NOT EXISTS: 表已存在 → 静默跳过 (直接 OK, 不广播)
    if if_not_exists {
        let key = (db.to_string(), table.clone());
        if conn.sql_cache.borrow().schemas.contains_key(&key) {
            conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
            return;
        }
    }
    let bytes = schema.encode();
    let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
    conn.sql_ddl_agg.insert(
        seq,
        SqlDdlAgg {
            remaining: num_shards,
            error: None,
            key: (db.to_string(), table),
            schema: std::sync::Arc::new(schema),
            alter: false,
        },
    );
    // 数据面广播 (worker 不持控制面); shard 端惰性建表 + set_schema 幂等
    for sid in 0..num_shards {
        let op = BatchOp::SetSchemaOp {
            db: db.clone(),
            table: table_arc.clone(),
            bytes: bytes.clone(),
            page_size,
        };
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_drop_table(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    table: String,
) {
    conn.sql_dml_agg.insert(
        seq,
        SqlDmlAgg {
            remaining: num_shards,
            affected: 0,
            error: None,
            drop_key: Some((db.to_string(), table.clone())),
        },
    );
    let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
    for sid in 0..num_shards {
        let op = BatchOp::DropTableOp {
            db: db.clone(),
            table: table_arc.clone(),
        };
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
    }
}
