// RESP dispatch 子模块：sql_delete。
use super::super::*;
use super::sql_hget::{parse_resp_sql_pk, resp_sql_pk_bytes};

/// `DEL table:pk` → RowDelete。多 key 场景逐个判定后加入原有聚合器，保留 Redis
/// 的部分成功计数语义。
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_dispatch_resp_sql_delete(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    default_table: std::sync::Arc<str>,
    key: Vec<u8>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let Some((table, pk_literal)) = parse_resp_sql_pk(&key) else {
        return false;
    };
    let fallback = BatchOp::Delete {
        db: db.clone(),
        table: default_table,
        key,
    };
    let cached = conn
        .sql_cache
        .borrow()
        .schemas
        .get(&(db.to_string(), table.clone()))
        .cloned();
    if let Some(schema) = cached {
        resp_sql_delete_with_schema(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            table,
            pk_literal,
            fallback,
            schema,
            shard_inboxes,
            num_shards,
        );
    } else {
        conn.resp_sql_pending_delete.insert(
            seq,
            PendingRespSqlDelete {
                db: db.clone(),
                table: table.clone(),
                pk_literal,
                fallback,
            },
        );
        push_task(
            conn,
            conn_id,
            seq,
            worker_id,
            BatchOp::GetSchemaOp {
                db,
                table: std::sync::Arc::from(table.as_str()),
            },
            shard_inboxes,
            num_shards,
        );
    }
    true
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn resp_sql_delete_with_schema(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    table: String,
    pk_literal: Vec<u8>,
    fallback: BatchOp,
    schema: std::sync::Arc<TableSchema>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) {
    if !matches!(
        schema.resp_row_adapter,
        storage::schema::RespRowAdapter::Enabled
    ) {
        push_task(
            conn,
            conn_id,
            seq,
            worker_id,
            fallback,
            shard_inboxes,
            num_shards,
        );
        return;
    }
    let pk = match resp_sql_pk_bytes(&schema, pk_literal) {
        Ok(v) => v,
        Err(e) => {
            conn.resp_complete(seq, RespCodec::new().encode_error(&e));
            return;
        }
    };
    push_task(
        conn,
        conn_id,
        seq,
        worker_id,
        BatchOp::RowDelete {
            db,
            table: std::sync::Arc::from(table.as_str()),
            pk,
        },
        shard_inboxes,
        num_shards,
    );
}
