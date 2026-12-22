// RESP dispatch 子模块：sql_incr。
use super::super::*;
use super::sql_hget::{parse_resp_sql_pk, resp_sql_pk_bytes};

#[allow(clippy::too_many_arguments)]
pub(crate) fn try_dispatch_resp_sql_incr(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    default_table: std::sync::Arc<str>,
    key: Vec<u8>,
    field: Vec<u8>,
    delta: RespSqlIncrDelta,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let Some((table, pk_literal)) = parse_resp_sql_pk(&key) else {
        return false;
    };
    let fallback = match delta {
        RespSqlIncrDelta::Int(delta) => BatchOp::HIncrBy {
            db: db.clone(),
            table: default_table,
            key,
            field: field.clone(),
            delta,
        },
        RespSqlIncrDelta::Float(delta) => BatchOp::HIncrByFloat {
            db: db.clone(),
            table: default_table,
            key,
            field: field.clone(),
            delta,
        },
    };
    let cached = conn
        .sql_cache
        .borrow()
        .schemas
        .get(&(db.to_string(), table.clone()))
        .cloned();
    if let Some(schema) = cached {
        resp_sql_incr_with_schema(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            table,
            pk_literal,
            field,
            delta,
            fallback,
            schema,
            shard_inboxes,
            num_shards,
        );
    } else {
        conn.resp_sql_pending_incr.insert(
            seq,
            PendingRespSqlIncr {
                db: db.clone(),
                table: table.clone(),
                pk_literal,
                field,
                delta,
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
pub(crate) fn resp_sql_incr_with_schema(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    table: String,
    pk_literal: Vec<u8>,
    field: Vec<u8>,
    delta: RespSqlIncrDelta,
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
    let Some(col) = std::str::from_utf8(&field)
        .ok()
        .and_then(|n| schema.col_by_name(n))
    else {
        conn.resp_complete(seq, RespCodec::new().encode_error("unknown SQL column"));
        return;
    };
    if col == schema.pk_col {
        conn.resp_complete(
            seq,
            RespCodec::new().encode_error("cannot increment SQL primary key"),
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
    let delta = match delta {
        RespSqlIncrDelta::Int(v) => storage::sql_rows::RowIncrDelta::Int(v),
        RespSqlIncrDelta::Float(v) => storage::sql_rows::RowIncrDelta::Float(v),
    };
    push_task(
        conn,
        conn_id,
        seq,
        worker_id,
        BatchOp::RowIncr {
            db,
            table: std::sync::Arc::from(table.as_str()),
            pk,
            col,
            delta,
        },
        shard_inboxes,
        num_shards,
    );
}
