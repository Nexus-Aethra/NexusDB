// RESP shard 回包处理子模块：pending_schema.
use super::super::*;
use super::sql_reply::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn handle(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    result: &BatchResult,
    worker_id: u32,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let codec = RespCodec::new();
    // RESP→SQL 行适配的 schema miss 续跑。未建 schema / 非 SQL 表必须原样
    // 回落到 Hash op，而不是把普通 `table:key:subkey` 误判成错误。
    if let Some(pending) = conn.resp_sql_pending_hget.remove(&seq) {
        match result {
            BatchResult::GetValue(Some(bytes)) => match TableSchema::decode(bytes) {
                Ok(schema) => {
                    let schema = std::sync::Arc::new(schema);
                    conn.sql_cache.borrow_mut().schemas.insert(
                        (pending.db.to_string(), pending.table.clone()),
                        schema.clone(),
                    );
                    resp_sql_hget_with_schema(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        pending.db,
                        pending.table,
                        pending.pk_literal,
                        pending.fields,
                        pending.mode,
                        pending.fallback,
                        schema,
                        shard_inboxes,
                        num_shards,
                    );
                    // 当前处在 reply 回调而非 socket read 尾部；若续跑产生了
                    // RowGet/fallback，需立即冲刷 RESP 的延迟投递队列。
                    conn.flush_resp_tasks(shard_inboxes);
                }
                Err(e) => {
                    conn.resp_complete(seq, codec.encode_error(&format!("bad SQL schema: {e}")))
                }
            },
            // 无 schema = 原生 KV 表；保留既有 Hash 语义。
            BatchResult::GetValue(None) => {
                push_task(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    pending.fallback,
                    shard_inboxes,
                    num_shards,
                );
                conn.flush_resp_tasks(shard_inboxes);
            }
            BatchResult::Error(e) => conn.resp_complete(seq, codec.encode_error(e)),
            _ => conn.resp_complete(seq, codec.encode_error("unexpected schema reply")),
        }
        return true;
    }
    if let Some(pending) = conn.resp_sql_pending_hset.remove(&seq) {
        match result {
            BatchResult::GetValue(Some(bytes)) => match TableSchema::decode(bytes) {
                Ok(schema) => {
                    let schema = std::sync::Arc::new(schema);
                    conn.sql_cache.borrow_mut().schemas.insert(
                        (pending.db.to_string(), pending.table.clone()),
                        schema.clone(),
                    );
                    resp_sql_hset_with_schema(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        pending.db,
                        pending.table,
                        pending.pk_literal,
                        pending.pairs,
                        pending.reply_ok,
                        pending.fallback,
                        schema,
                        shard_inboxes,
                        num_shards,
                    );
                    conn.flush_resp_tasks(shard_inboxes);
                }
                Err(e) => {
                    conn.resp_complete(seq, codec.encode_error(&format!("bad SQL schema: {e}")))
                }
            },
            BatchResult::GetValue(None) => {
                push_task(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    pending.fallback,
                    shard_inboxes,
                    num_shards,
                );
                conn.flush_resp_tasks(shard_inboxes);
            }
            BatchResult::Error(e) => conn.resp_complete(seq, codec.encode_error(e)),
            _ => conn.resp_complete(seq, codec.encode_error("unexpected schema reply")),
        }
        return true;
    }
    if let Some(pending) = conn.resp_sql_pending_hdel.remove(&seq) {
        match result {
            BatchResult::GetValue(Some(bytes)) => match TableSchema::decode(bytes) {
                Ok(schema) => {
                    let schema = std::sync::Arc::new(schema);
                    conn.sql_cache.borrow_mut().schemas.insert(
                        (pending.db.to_string(), pending.table.clone()),
                        schema.clone(),
                    );
                    resp_sql_hdel_with_schema(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        pending.db,
                        pending.table,
                        pending.pk_literal,
                        pending.fields,
                        pending.fallback,
                        schema,
                        shard_inboxes,
                        num_shards,
                    );
                    conn.flush_resp_tasks(shard_inboxes);
                }
                Err(e) => {
                    conn.resp_complete(seq, codec.encode_error(&format!("bad SQL schema: {e}")))
                }
            },
            BatchResult::GetValue(None) => {
                push_task(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    pending.fallback,
                    shard_inboxes,
                    num_shards,
                );
                conn.flush_resp_tasks(shard_inboxes);
            }
            BatchResult::Error(e) => conn.resp_complete(seq, codec.encode_error(e)),
            _ => conn.resp_complete(seq, codec.encode_error("unexpected schema reply")),
        }
        return true;
    }
    if let Some(pending) = conn.resp_sql_pending_hsetnx.remove(&seq) {
        match result {
            BatchResult::GetValue(Some(bytes)) => match TableSchema::decode(bytes) {
                Ok(schema) => {
                    let schema = std::sync::Arc::new(schema);
                    conn.sql_cache.borrow_mut().schemas.insert(
                        (pending.db.to_string(), pending.table.clone()),
                        schema.clone(),
                    );
                    resp_sql_hsetnx_with_schema(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        pending.db,
                        pending.table,
                        pending.pk_literal,
                        pending.field,
                        pending.value,
                        pending.fallback,
                        schema,
                        shard_inboxes,
                        num_shards,
                    );
                    conn.flush_resp_tasks(shard_inboxes);
                }
                Err(e) => {
                    conn.resp_complete(seq, codec.encode_error(&format!("bad SQL schema: {e}")))
                }
            },
            BatchResult::GetValue(None) => {
                push_task(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    pending.fallback,
                    shard_inboxes,
                    num_shards,
                );
                conn.flush_resp_tasks(shard_inboxes);
            }
            BatchResult::Error(e) => conn.resp_complete(seq, codec.encode_error(e)),
            _ => conn.resp_complete(seq, codec.encode_error("unexpected schema reply")),
        }
        return true;
    }
    if let Some(pending) = conn.resp_sql_pending_delete.remove(&seq) {
        match result {
            BatchResult::GetValue(Some(bytes)) => match TableSchema::decode(bytes) {
                Ok(schema) => {
                    let schema = std::sync::Arc::new(schema);
                    conn.sql_cache.borrow_mut().schemas.insert(
                        (pending.db.to_string(), pending.table.clone()),
                        schema.clone(),
                    );
                    resp_sql_delete_with_schema(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        pending.db,
                        pending.table,
                        pending.pk_literal,
                        pending.fallback,
                        schema,
                        shard_inboxes,
                        num_shards,
                    );
                    conn.flush_resp_tasks(shard_inboxes);
                }
                Err(e) => {
                    conn.resp_complete(seq, codec.encode_error(&format!("bad SQL schema: {e}")))
                }
            },
            BatchResult::GetValue(None) => {
                push_task(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    pending.fallback,
                    shard_inboxes,
                    num_shards,
                );
                conn.flush_resp_tasks(shard_inboxes);
            }
            BatchResult::Error(e) => conn.resp_complete(seq, codec.encode_error(e)),
            _ => conn.resp_complete(seq, codec.encode_error("unexpected schema reply")),
        }
        return true;
    }
    if let Some(pending) = conn.resp_sql_pending_incr.remove(&seq) {
        match result {
            BatchResult::GetValue(Some(bytes)) => match TableSchema::decode(bytes) {
                Ok(schema) => {
                    let schema = std::sync::Arc::new(schema);
                    conn.sql_cache.borrow_mut().schemas.insert(
                        (pending.db.to_string(), pending.table.clone()),
                        schema.clone(),
                    );
                    resp_sql_incr_with_schema(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        pending.db,
                        pending.table,
                        pending.pk_literal,
                        pending.field,
                        pending.delta,
                        pending.fallback,
                        schema,
                        shard_inboxes,
                        num_shards,
                    );
                    conn.flush_resp_tasks(shard_inboxes);
                }
                Err(e) => {
                    conn.resp_complete(seq, codec.encode_error(&format!("bad SQL schema: {e}")))
                }
            },
            BatchResult::GetValue(None) => {
                push_task(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    pending.fallback,
                    shard_inboxes,
                    num_shards,
                );
                conn.flush_resp_tasks(shard_inboxes);
            }
            BatchResult::Error(e) => conn.resp_complete(seq, codec.encode_error(e)),
            _ => conn.resp_complete(seq, codec.encode_error("unexpected schema reply")),
        }
        return true;
    }
    // SQL RowGet 回包 → RESP HGET 的 field 投影。此处不走 SQL wire 渲染，
    // 避免额外结果集编码/解析，也保持 nil 与 Redis 一致。
    if let Some(ctx) = conn.resp_sql_hget.remove(&seq) {
        let bytes = match result {
            BatchResult::GetValue(Some(row)) => match storage::row::decode_row(&ctx.schema, row) {
                Ok(values) => {
                    resp_sql_project_reply(&codec, &ctx.schema, &values, &ctx.fields, ctx.mode)
                }
                Err(e) => codec.encode_error(&e.to_string()),
            },
            BatchResult::GetValue(None) => resp_sql_missing_reply(&codec, &ctx),
            BatchResult::Error(e) => codec.encode_error(e),
            _ => codec.encode_error("unexpected SQL row reply"),
        };
        conn.resp_complete(seq, bytes);
        return true;
    }
    if let Some(ctx) = conn.resp_sql_hset.remove(&seq) {
        let bytes = match result {
            BatchResult::Integer(added) => {
                if ctx.reply_ok {
                    codec.encode_ok()
                } else {
                    codec.encode_integer(*added)
                }
            }
            BatchResult::Error(e) => codec.encode_error(e),
            _ => codec.encode_error("unexpected SQL row patch reply"),
        };
        conn.resp_complete(seq, bytes);
        return true;
    }
    false
}
