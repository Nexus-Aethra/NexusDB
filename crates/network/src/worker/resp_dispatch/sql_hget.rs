// RESP dispatch 子模块：sql_hget。
use super::super::*;

/// 尝试把 `HGET table:pk field` 路由为 SQL 行点查。
///
/// 只有目标表 schema 显式开启 RESP adapter 时才接管；KV 表、未开启的 SQL 表、
/// 或不符合 `table:pk` 语法的请求均保持原生 Hash 路径。主键列由 schema 唯一决定，
/// 非主键检索留给后续 `HQUERY`，避免把多行查询伪装成单值 HGET。
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_dispatch_resp_sql_hget(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    default_table: std::sync::Arc<str>,
    key: Vec<u8>,
    field: Vec<u8>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let fallback = BatchOp::HGet {
        db: db.clone(),
        table: default_table,
        key: key.clone(),
        field: field.clone(),
    };
    try_dispatch_resp_sql_read(
        conn,
        conn_id,
        seq,
        worker_id,
        db,
        key,
        vec![field],
        RespSqlReadMode::Fields,
        fallback,
        shard_inboxes,
        num_shards,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn try_dispatch_resp_sql_read(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    key: Vec<u8>,
    fields: Vec<Vec<u8>>,
    mode: RespSqlReadMode,
    fallback: BatchOp,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let Some((table, pk_literal)) = parse_resp_sql_pk(&key) else {
        return false;
    };
    let cache_key = (db.to_string(), table.clone());
    let cached = conn.sql_cache.borrow().schemas.get(&cache_key).cloned();
    if let Some(schema) = cached {
        resp_sql_hget_with_schema(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            table,
            pk_literal,
            fields,
            mode,
            fallback,
            schema,
            shard_inboxes,
            num_shards,
        );
    } else {
        // 先取 schema；它不存在或 adapter 未开时在回包处精确回落原 Hash op。
        conn.resp_sql_pending_hget.insert(
            seq,
            PendingRespSqlHGet {
                db: db.clone(),
                table: table.clone(),
                pk_literal,
                fields,
                mode,
                fallback,
            },
        );
        let op = BatchOp::GetSchemaOp {
            db,
            table: std::sync::Arc::from(table.as_str()),
        };
        // 必须走 RESP 的 defer/flush 路径；直推 inbox 会绕过单连接 pipeline
        // 批次边界，导致首个 schema probe 没有及时投递。
        push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
    }
    true
}

pub(super) fn parse_resp_sql_pk(key: &[u8]) -> Option<(String, Vec<u8>)> {
    let first = split_table_key(key)?;
    let rest = &key[first + 1..];
    let table = std::str::from_utf8(&key[..first]).ok()?.to_string();
    (!rest.is_empty()).then_some((table, rest.to_vec()))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn resp_sql_hget_with_schema(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    table: String,
    pk_literal: Vec<u8>,
    fields: Vec<Vec<u8>>,
    mode: RespSqlReadMode,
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
        Ok(pk) => pk,
        Err(e) => {
            conn.resp_complete(seq, RespCodec::new().encode_error(&e));
            return;
        }
    };
    conn.resp_sql_hget.insert(
        seq,
        RespSqlHGetCtx {
            schema,
            fields,
            mode,
        },
    );
    let op = BatchOp::RowGet {
        db,
        table: std::sync::Arc::from(table.as_str()),
        pk,
    };
    push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
}

pub(super) fn resp_sql_pk_bytes(
    schema: &TableSchema,
    pk_literal: Vec<u8>,
) -> Result<Vec<u8>, String> {
    let ty = schema.columns[schema.pk_col as usize].ty;
    let value = sql_to_col(ty, &SqlValue::Str(pk_literal))?;
    sql_pk_bytes(ty, &value)
}
