// RESP dispatch 子模块：sql_hsetnx。
use super::super::*;
use super::sql_hget::{parse_resp_sql_pk, resp_sql_pk_bytes};

/// 尝试把 HSETNX table:pk field value 适配为 shard 内 RowSetNx。
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_dispatch_resp_sql_hsetnx(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    default_table: std::sync::Arc<str>,
    key: Vec<u8>,
    field: Vec<u8>,
    value: Vec<u8>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let Some((table, pk_literal)) = parse_resp_sql_pk(&key) else {
        return false;
    };
    let fallback = BatchOp::HSetNx {
        db: db.clone(),
        table: default_table,
        key,
        field: field.clone(),
        val: value.clone(),
    };
    let cached = conn
        .sql_cache
        .borrow()
        .schemas
        .get(&(db.to_string(), table.clone()))
        .cloned();
    if let Some(schema) = cached {
        resp_sql_hsetnx_with_schema(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            table,
            pk_literal,
            field,
            value,
            fallback,
            schema,
            shard_inboxes,
            num_shards,
        );
    } else {
        conn.resp_sql_pending_hsetnx.insert(
            seq,
            PendingRespSqlHSetNx {
                db: db.clone(),
                table: table.clone(),
                pk_literal,
                field,
                value,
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
pub(crate) fn resp_sql_hsetnx_with_schema(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    table: String,
    pk_literal: Vec<u8>,
    field: Vec<u8>,
    value: Vec<u8>,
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
    let pk = match resp_sql_pk_bytes(&schema, pk_literal.clone()) {
        Ok(v) => v,
        Err(e) => {
            conn.resp_complete(seq, RespCodec::new().encode_error(&e));
            return;
        }
    };
    let Ok(name) = std::str::from_utf8(&field) else {
        conn.resp_complete(
            seq,
            RespCodec::new().encode_error("SQL column name must be UTF-8"),
        );
        return;
    };
    let Some(col) = schema.col_by_name(name) else {
        conn.resp_complete(seq, RespCodec::new().encode_error("unknown SQL column"));
        return;
    };
    if col == schema.pk_col {
        conn.resp_complete(
            seq,
            RespCodec::new().encode_error("cannot update SQL primary key through HSETNX"),
        );
        return;
    }
    let payload = value.get(1..).unwrap_or(&value);
    let val = match sql_to_col(
        schema.columns[col as usize].ty,
        &SqlValue::Str(payload.to_vec()),
    ) {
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
        BatchOp::RowSetNx {
            db,
            table: std::sync::Arc::from(table.as_str()),
            pk,
            col,
            val,
        },
        shard_inboxes,
        num_shards,
    );
}
