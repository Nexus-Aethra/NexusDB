// RESP dispatch 子模块：sql_hset。
use super::super::*;
use super::sql_hget::{parse_resp_sql_pk, resp_sql_pk_bytes};

/// 尝试把 `HSET/HMSET table:pk field value ...` 适配为原子 RowUpdate。
/// P1 的缺失 row 返回明确错误，而不是生成绕过 NOT NULL/default/外键校验的半行。
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_dispatch_resp_sql_hset(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    default_table: std::sync::Arc<str>,
    key: Vec<u8>,
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    reply_ok: bool,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let Some((table, pk_literal)) = parse_resp_sql_pk(&key) else {
        return false;
    };
    let fallback = BatchOp::HSet {
        db: db.clone(),
        table: default_table,
        key,
        pairs: pairs.clone(),
    };
    let cache_key = (db.to_string(), table.clone());
    let cached = conn.sql_cache.borrow().schemas.get(&cache_key).cloned();
    if let Some(schema) = cached {
        resp_sql_hset_with_schema(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            table,
            pk_literal,
            pairs,
            reply_ok,
            fallback,
            schema,
            shard_inboxes,
            num_shards,
        );
    } else {
        conn.resp_sql_pending_hset.insert(
            seq,
            PendingRespSqlHSet {
                db: db.clone(),
                table: table.clone(),
                pk_literal,
                pairs,
                reply_ok,
                fallback,
            },
        );
        let op = BatchOp::GetSchemaOp {
            db,
            table: std::sync::Arc::from(table.as_str()),
        };
        push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
    }
    true
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn resp_sql_hset_with_schema(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: std::sync::Arc<str>,
    table: String,
    pk_literal: Vec<u8>,
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    reply_ok: bool,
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
    let mut sets = Vec::with_capacity(pairs.len());
    let mut insert_cols = vec![schema.columns[schema.pk_col as usize].name.clone()];
    let mut insert_vals = vec![SqlValue::Str(pk_literal.clone())];
    for (field, raw) in pairs {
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
        if ci == schema.pk_col {
            conn.resp_complete(
                seq,
                RespCodec::new().encode_error("cannot update SQL primary key through HSET"),
            );
            return;
        }
        // RESP parser 为普通 HSET 预置 TAG_RAW；适配层只把 payload 作 SQL 文本转换。
        let payload = raw.get(1..).unwrap_or(&raw);
        let value = match sql_to_col(
            schema.columns[ci as usize].ty,
            &SqlValue::Str(payload.to_vec()),
        ) {
            Ok(v) => v,
            Err(e) => {
                conn.resp_complete(seq, RespCodec::new().encode_error(&e));
                return;
            }
        };
        // 同一 field 重复出现时遵循 HSET 的最后值生效语义，且回包只计一次。
        if let Some((_, prior)) = sets.iter_mut().find(|(prior_ci, _)| *prior_ci == ci) {
            *prior = storage::row::SetVal::Val(value);
        } else {
            insert_cols.push(name.to_string());
            insert_vals.push(SqlValue::Str(payload.to_vec()));
            sets.push((ci, storage::row::SetVal::Val(value)));
        }
    }
    conn.resp_sql_hset.insert(seq, RespSqlHSetCtx { reply_ok });
    let insert_values = match sql_build_row(&schema, &insert_cols, &insert_vals) {
        Ok(values) => values,
        Err(e) => {
            conn.resp_complete(seq, RespCodec::new().encode_error(&e));
            return;
        }
    };
    // HSET patch/upsert may change indexed columns or create a new row;
    // invalidate process-level route bloom to avoid stale-value pruning.
    super::invalidate_route_blooms(conn, &db, &table);
    let op = BatchOp::RowPatchUpsert {
        db,
        table: std::sync::Arc::from(table.as_str()),
        pk,
        sets,
        insert_values,
    };
    push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
}
