// RESP dispatch 子模块：sql_hdel。
use super::super::*;
use super::sql_hget::{parse_resp_sql_pk, resp_sql_pk_bytes};

/// 尝试把 `HDEL table:pk field...` 适配为单 shard 原子 RowUnset。SQL 语义下
/// 只能清空可空、非主键列；表未开启 adapter 时完整回落原生 Hash。
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_dispatch_resp_sql_hdel(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    default_table: std::sync::Arc<str>,
    key: Vec<u8>,
    fields: Vec<Vec<u8>>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let Some((table, pk_literal)) = parse_resp_sql_pk(&key) else {
        return false;
    };
    let fallback = BatchOp::HDel {
        db: db.clone(),
        table: default_table,
        key,
        fields: fields.clone(),
    };
    let cached = conn
        .sql_cache
        .borrow()
        .schemas
        .get(&(db.to_string(), table.clone()))
        .cloned();
    if let Some(schema) = cached {
        resp_sql_hdel_with_schema(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            table,
            pk_literal,
            fields,
            fallback,
            schema,
            shard_inboxes,
            num_shards,
        );
    } else {
        conn.resp_sql_pending_hdel.insert(
            seq,
            PendingRespSqlHDel {
                db: db.clone(),
                table: table.clone(),
                pk_literal,
                fields,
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
pub(crate) fn resp_sql_hdel_with_schema(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    table: String,
    pk_literal: Vec<u8>,
    fields: Vec<Vec<u8>>,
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
    let mut cols = Vec::with_capacity(fields.len());
    for field in fields {
        let Ok(name) = std::str::from_utf8(&field) else {
            conn.resp_complete(
                seq,
                RespCodec::new().encode_error("SQL column name must be UTF-8"),
            );
            return;
        };
        let Some(ci) = schema.col_by_name(name) else {
            conn.resp_complete(seq, RespCodec::new().encode_error("unknown SQL column"));
            return;
        };
        let column = &schema.columns[ci as usize];
        if ci == schema.pk_col {
            conn.resp_complete(
                seq,
                RespCodec::new().encode_error("cannot HDEL SQL primary key"),
            );
            return;
        }
        if !column.nullable {
            conn.resp_complete(
                seq,
                RespCodec::new().encode_error("cannot HDEL NOT NULL SQL column"),
            );
            return;
        }
        // Redis HDEL 同一 field 重复出现时只计一次。
        if !cols.contains(&ci) {
            cols.push(ci);
        }
    }
    push_task(
        conn,
        conn_id,
        seq,
        worker_id,
        BatchOp::RowUnset {
            db,
            table: std::sync::Arc::from(table.as_str()),
            pk,
            cols,
        },
        shard_inboxes,
        num_shards,
    );
}
